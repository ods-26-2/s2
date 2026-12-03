"""Temporal state machine for ODS 6c. No Kafka or UI dependency.

Identities originate exclusively in I2. S1 transitions qualify spatial events;
S1 positions enrich identity and dwell. Rule state is isolated by owner and version.
All state is JSON serializable for transactional checkpoints.
"""
from collections import defaultdict, Counter
from math import hypot
import logging
import time
from .contracts import *

LOG=logging.getLogger('S2.motor')

def key(*parts): return dump(parts)
def wall_ms(): return int(time.time()*1000)
def point(t):
    if pair(t.get('point_px')): return t['point_px']
    b=t['bbox']; return [(b[0]+b[2])/2,b[3]]
def dist(a,b): return hypot(a[0]-b[0],a[1]-b[1])

class MotorGerenciamentoEstadoConcorrente:
    def __init__(self, *, ttl=5000, grace=15000, fusion_ms=100, fusion_m=2.0, state=None, catalog=None, registry=None, strict_zones=False):
        self.ttl=ttl; self.grace=grace; self.fusion_ms=fusion_ms; self.fusion_m=fusion_m
        self.state=state if state is not None else {'rules':{},'versions':{},'sessions':{},'counters':{}}
        self.registry=registry; self.strict_zones=strict_zones
        self.state.setdefault('rpc_replies',{}); self.state.setdefault('artifacts',{}); self.state.setdefault('artifact_pending',{}); self.state.setdefault('closures',{}); self.state.setdefault('closed_sessions',{})
        self.state.setdefault('catalog',validate_catalog(catalog) if catalog is not None else None)
        self.catalog=self.state['catalog']
        self.out=[]
    def count(self,name,n=1):
        c=self.state['counters']; c[name]=c.get(name,0)+n
    def session(self,sid):
        return self.state['sessions'].setdefault(sid,{'seq':-1,'watermark':-1,'tracks':{},'latest_frame':{},'seen_frames':{},'positions':{},'pending':{},'transition_last':{},'membership':{},'occupancy':{},'conditions':{},'last_started':{},'dwell':{},'anchor':{},'last_activity':wall_ms()})
    def emit(self,sid,schema,t,source,version,payload,cause=None,identity=None):
        s=self.session(sid); s['seq']+=1
        m={'message_type':'event','message_id':stable('message',schema,sid,s['seq'],identity or cause),'schema':schema,'schema_version':'1.0','producer':'S2','published_at':now(),'captured_at':iso(t),'session_id':sid,'sequence':s['seq'],'payload':payload}
        if source: m['source_id']=source
        if version: m['artifact_version']=version
        if cause: m['correlation_id']=cause
        self.out.append(validate_output(m)); self.count(schema+'_published_pending')
        return m
    def rules(self,types=None):
        for owner,a in sorted(self.state['rules'].items()):
            for r in a['rules']:
                if types is None or r['event_type'] in types: yield owner,a['artifact_version'],r
    def reply(self,m,p):
        reply={'message_type':'reply','message_id':stable('reply',m['message_id']),'schema':RULE_REPLY,'schema_version':'1.0','producer':'S2','published_at':now(),'correlation_id':m['message_id'],'payload':p}
        self.state['rpc_replies'][m['message_id']]={'request':dump(m),'reply':reply}
        self.out.append(validate_output(reply))
    def replay_reply(self,m):
        cached=self.state['rpc_replies'].get(m['message_id'])
        if cached is None: return False
        original=json.loads(cached['request'])
        # A5 rebuilds the envelope on retry, so published_at can change.
        if any(original.get(k)!=m.get(k) for k in ('producer','target','schema','payload')):
            LOG.error('RULES_MESSAGE_ID_COLLISION id=%s',m['message_id']); self.count('rpc_id_collision'); return True
        self.out.append(validate_output(cached['reply'])); self.count('rpc_replayed'); return True
    def check_zones(self,owner,rules):
        known={z for a in self.state['artifacts'].values() if a['kind']=='ZONES' and a['owner']==owner for z in a.get('zones',[])}
        unknown={r['zone_id'] for r in rules if r.get('zone_id') and r['zone_id'] not in known}
        if unknown:
            self.count('rules_unverified_zone',len(unknown)); LOG.warning('RULES_ZONE_UNVERIFIED owner=%s zones=%s',owner,sorted(unknown))
            if self.strict_zones: raise Invalid('Unknown or unverified zones: '+', '.join(sorted(unknown)),'UNKNOWN_ZONE')
    def announce(self,m,wall):
        d=m['payload']; kind=d['kind']; owner=d['owner']
        if kind not in ARTIFACT_KINDS or owner not in OWNERS or (kind=='PPE_CATALOG' and owner!='A5'): return
        ak=key(owner,d['artifact_id']); old=self.state['artifacts'].get(ak); pending=self.state['artifact_pending'].get(ak)
        if old and (millis(d['valid_from'])<old['valid_from_ms'] or d['artifact_version']==old['version']):
            if d['artifact_version']==old['version'] and d['hash_sha256']!=old['hash']: LOG.error('ARTIFACT_VERSION_HASH_CONFLICT %s',ak)
            return
        if pending and millis(d['valid_from'])<millis(pending['descriptor']['valid_from']): return
        self.state['artifact_pending'][ak]={'descriptor':d,'next':wall,'attempts':0}
    def retry_artifacts(self,wall):
        # Bounded work per call. Failed retrieval never replaces valid configuration.
        if self.registry is None: return
        due=[(k,p) for k,p in self.state['artifact_pending'].items() if p['next']<=wall and millis(p['descriptor']['valid_from'])<=wall]
        # Load zone metadata before catalog/rules if announced in the same batch.
        due.sort(key=lambda kv:(0 if kv[1]['descriptor']['kind']=='ZONES' else 1,kv[1]['next']))
        for ak,p in due[:2]:
            d=p['descriptor']; kind=d['kind']; owner=d['owner']; ver=d['artifact_version']
            try:
                data=self.registry.load(d)
                entry={'kind':kind,'owner':owner,'version':ver,'hash':d['hash_sha256'],'valid_from_ms':millis(d['valid_from'])}
                if kind=='ZONES':
                    require(isinstance(data.get('zones'),list),'Invalid ZONES array'); ids=[]
                    for z in data['zones']:
                        require(isinstance(z,dict) and text(z.get('zone_id')),'Invalid ZONES identity'); ids.append(z['zone_id'])
                    require(len(ids)==len(set(ids)),'Duplicate ZONES identity'); entry['zones']=ids
                elif kind=='PPE_CATALOG':
                    catalog=validate_catalog(data); self.state['catalog']=catalog; self.catalog=catalog
                else:
                    # RULES announced by the application and sent by RPC share one version.
                    require(data.get('artifact_version',ver)==ver,'RULES descriptor/content version mismatch')
                    artifact=validate_rules({**data,'artifact_version':ver}); current=self.state['rules'].get(owner)
                    if not current or current['artifact_version']==ver or (current.get('command_at') is None or millis(d['valid_from'])>=current['command_at']):
                        self.install(owner,artifact,millis(d['valid_from']))
                    else: LOG.info('ARTIFACT_RULES_STALE owner=%s version=%s',owner,ver)
                self.state['artifacts'][ak]=entry; del self.state['artifact_pending'][ak]; self.count('artifact_loaded'); LOG.info('ARTIFACT_LOADED kind=%s owner=%s version=%s',kind,owner,ver)
            except (OSError,ValueError,TypeError,KeyError,TimeoutError) as exc:
                p['attempts']+=1; p['next']=wall+min(60000,1000*2**min(p['attempts'],6)); self.count('artifact_retry'); LOG.warning('ARTIFACT_RETRY kind=%s owner=%s version=%s error=%s',kind,owner,ver,exc)
    def schedule_close(self,sid,wall,reason):
        if sid in self.state['closed_sessions']: return
        self.state['closures'].setdefault(sid,{'deadline':wall+self.grace,'reason':reason})
    def finish_sessions(self,wall,blocked=()):
        for sid,p in list(self.state['closures'].items()):
            if wall<p['deadline'] or sid in blocked: continue
            s=self.state['sessions'].get(sid)
            if s:
                for c in s['conditions'].values():
                    if c.get('event_id'): self.event(sid,c,'ENDED',max(c['last'],s['watermark']))
                self.count('transition_unresolved',len(s['pending'])); del self.state['sessions'][sid]
            self.state['closed_sessions'][sid]=p['reason']; del self.state['closures'][sid]; self.count('session_closed'); LOG.info('SESSION_CLOSED session=%s reason=%s',sid,p['reason'])
    def install(self,owner,p,at=None,*,startup=False):
        require(owner in OWNERS,'Unknown RULES owner'); a=validate_rules(p)
        old=self.state['rules'].get(owner); v=a['artifact_version']; vk=key(owner,v)
        prior=self.state['versions'].get(vk)
        require(prior is None or prior==a,'Artifact version already used with different content')
        if old and old['artifact_version']==v:
            require(old['rules']==a['rules'],'Artifact version is immutable')
            return [r['rule_id'] for r in a['rules']]
        self.check_zones(owner,a['rules'])
        # A previously replaced version must not be silently reactivated by a replay.
        require(prior is None,'RULES version was superseded; send a new version')
        if old and at is not None and old.get('command_at') is not None:
            require(at>=old['command_at'],'Stale RULES command')
        for sid,s in self.state['sessions'].items():
            for ck,c in list(s['conditions'].items()):
                if c['owner']==owner:
                    if c.get('event_id'): self.event(sid,c,'ENDED',max(c['last'],s['watermark']))
                    del s['conditions'][ck]
            for ak in list(s['anchor']):
                if ak.startswith('['+dump(owner)+','): del s['anchor'][ak]
        self.state['versions'][vk]=a
        self.state['rules'][owner]={**a,'command_at':at}
        LOG.info('RULES_ACTIVE owner=%s version=%s ids=%s startup=%s',owner,v,[r['rule_id'] for r in a['rules']],startup)
        self.count('rules_applied')
        return [r['rule_id'] for r in a['rules']]
    def command(self,m):
        if self.replay_reply(m): return
        try:
            ids=self.install(m['producer'],m['payload'],millis(m['published_at']))
            self.reply(m,{'status':'OK','applied_rule_ids':ids})
        except Invalid as e:
            self.count('rules_rejected'); LOG.warning('RULES_REJECTED owner=%s id=%s error=%s',m['producer'],m['message_id'],e)
            self.reply(m,{'status':'ERROR','error':{'code':e.code,'message':str(e)}})
    @staticmethod
    def match(r,cls,zone): return (not r.get('class') or r['class']==cls) and (not r.get('zone_id') or r['zone_id']==zone)
    def event(self,sid,c,phase,t):
        ctx=c['ctx']; r=c['rule']; t=max(t,c['first']); sources=sorted(set(ctx['source_ids']))
        status='UNCERTAIN' if ctx.get('uncertain') or ctx['confidence']<r['uncertain_below'] else 'CONFIRMED'
        p={'event_id':c['event_id'],'event_type':r['event_type'],'rule_id':r['rule_id'],'status':status,'phase':phase,'confidence':round(ctx['confidence'],4),'started_at':iso(c['first']),'duration_ms':t-c['first'],'source_ids':sources}
        for k in ('entity_id','class','zone_id','equipment_item','details'):
            if ctx.get(k) is not None: p[k]=ctx[k]
        self.emit(sid,EVENT,t,sources[0] if sources else None,c['version'],p,ctx.get('cause'),c['event_id'])
        self.count('event_'+phase.lower()); c['emitted']=t; c['emitted_status']=status
    def condition(self,sid,owner,version,r,identity,active,t,ctx,*,persistent=None):
        s=self.session(sid); ck=key(owner,r['rule_id'],*identity); c=s['conditions'].get(ck)
        if c and t<c['last']:
            self.count('stale_condition_observation'); return
        if not active or ctx['confidence']<r['min_confidence']:
            if c:
                if c.get('event_id'): self.event(sid,c,'ENDED',t)
                del s['conditions'][ck]
            return
        if c is None:
            c={'owner':owner,'version':version,'rule':r,'identity':list(identity),'first':t,'last':t,'ctx':ctx,'event_id':None,'emitted':None,'persistent':persistent or 'observation'}
            s['conditions'][ck]=c
        else:
            c['last']=t; c['ctx']=ctx
        self.progress(sid,c,t)
    def progress(self,sid,c,t):
        if t<c['last']: return
        r=c['rule']; ctx=c['ctx']; status='UNCERTAIN' if ctx.get('uncertain') or ctx['confidence']<r['uncertain_below'] else 'CONFIRMED'
        if t-c['first']<r['min_duration_ms']: return
        if not c['event_id']:
            dk=key(c['owner'],c['version'],r['rule_id'],*c['identity']); previous=self.session(sid)['last_started'].get(dk)
            if previous is not None and t-previous<r['debounce_ms']: return
            self.session(sid)['last_started'][dk]=t
            c['event_id']=stable('incident',sid,c['owner'],c['version'],r['rule_id'],c['identity'],c['first'],ctx.get('cause'))
            self.event(sid,c,'STARTED',t)
        elif c['persistent']!='crossing' and (status!=c.get('emitted_status') or t-c['emitted']>=max(1,r['debounce_ms'])):
            self.event(sid,c,'UPDATED',t)
    def crossing(self,sid,owner,version,r,identity,t,ctx):
        # A crossing is one occurrence. Positive duration is handled by a
        # separately maintained confirmed condition (enter/exit/occupancy).
        self.condition(sid,owner,version,r,identity,True,t,ctx,persistent='crossing')
        ck=key(owner,r['rule_id'],*identity); c=self.session(sid)['conditions'].get(ck)
        if c:
            if c['event_id']: self.event(sid,c,'ENDED',t)
            del self.session(sid)['conditions'][ck]
    def context(self,m,**kw):
        return {'source_ids':[m['source_id']],'cause':m['message_id'],'confidence':1.0,**kw}
    def transition(self,m,*,retry=False,arrival=None):
        sid=m['session_id']; s=self.session(sid); p=m['payload']; t=millis(m['captured_at']); tk=key(m['source_id'],p['track_id']); tr=s['tracks'].get(tk)
        if not tr or tr['class']!=p['class']:
            if not retry:
                s['pending'][m['message_id']]={'message':m,'arrival':arrival or wall_ms()}; self.count('transition_buffered')
            return False
        zid=p['zone_id']; e=tr['entity_id']; mk=key(m['source_id'],p['track_id'],zid)
        if t<s['transition_last'].get(mk,-1):
            LOG.warning('TRANSITION_STALE session=%s track=%s zone=%s id=%s',sid,p['track_id'],zid,m['message_id']); self.count('transition_stale'); return True
        s['transition_last'][mk]=t
        entered=p['transition']=='ENTER'; s['membership'][mk]={'entered':entered,'time':t,'entity_id':e,'zone_id':zid,'track_key':tk}
        ctx=self.context(m,entity_id=e,**{'class':p['class'],'zone_id':zid})
        # The authoritative crossing is S1, never a synthetic transition from position.
        for owner,v,r in self.rules({'ZONE_ENTER','ZONE_EXIT'}):
            if not self.match(r,p['class'],zid): continue
            if r['event_type']=='ZONE_ENTER':
                self.condition(sid,owner,v,r,(m['source_id'],e,zid),entered,t,ctx,persistent='membership')
            elif entered:
                self.condition(sid,owner,v,r,(m['source_id'],e,zid),False,t,ctx,persistent='membership')
            elif r['min_duration_ms']==0:
                self.crossing(sid,owner,v,r,(m['source_id'],e,zid),t,ctx)
            else:
                self.condition(sid,owner,v,r,(m['source_id'],e,zid),True,t,ctx,persistent='membership')
        dk=key(e,zid)
        if entered: s['dwell'][dk]=min(t,s['dwell'].get(dk,t))
        else:
            if not any(x['entered'] and x['entity_id']==e and x['zone_id']==zid for x in s['membership'].values()):
                s['dwell'].pop(dk,None)
                for owner,v,r in self.rules({'DWELL_EXCEEDED'}):
                    if self.match(r,p['class'],zid): self.condition(sid,owner,v,r,(e,zid),False,t,ctx)
        self.count('transition_processed'); return True
    def occupancy(self,m):
        sid=m['session_id']; s=self.session(sid); p=m['payload']; t=millis(m['captured_at']); zid=p['zone_id']; src=m['source_id']; ok=key(src,zid)
        old=s['occupancy'].get(ok)
        if old and t<old['time']:
            self.count('occupancy_stale'); LOG.warning('OCCUPANCY_STALE session=%s zone=%s',sid,zid); return
        s['occupancy'][ok]={'time':t,'payload':p,'message':m}; self.count('occupancy_processed')
        for owner,v,r in self.rules({'OCCUPANCY_ABOVE','OCCUPANCY_BELOW'}):
            if r.get('zone_id') and zid!=r['zone_id']: continue
            cls=r.get('class'); count=p['count_by_class'].get(cls,0) if cls else p['count']; threshold=r['threshold']; above=r['event_type']=='OCCUPANCY_ABOVE'
            active=count>threshold if above else count<threshold
            ck=key(owner,r['rule_id'],src,zid)
            if old is None: continue # contract: crossing, not invented initial transition
            prev=old['payload']['count_by_class'].get(cls,0) if cls else old['payload']['count']; was=prev>threshold if above else prev<threshold
            ctx=self.context(m,**{'class':cls,'zone_id':zid,'details':{'count':count,'previous_count':prev,'track_ids':p['track_ids']}})
            if not active or not was or ck in s['conditions']:
                self.condition(sid,owner,v,r,(src,zid),active,t,ctx,persistent='occupancy')
    def positions_for(self,messages):
        """Multiple S1 deployments can publish distinct zone sets for one frame."""
        out={}
        for m in sorted(messages,key=lambda a:(a['artifact_version'],a['sequence'])):
            for p in m['payload']['positions']:
                tid=p['track_id']; old=out.get(tid)
                if old is None: out[tid]={**p,'zone_ids':list(p['zone_ids'])}
                else:
                    old['zone_ids']=sorted(set(old['zone_ids'])|set(p['zone_ids']))
                    if 'position_m' in p:
                        if 'position_m' not in old: old.update(position_m=p['position_m'],space_id=p['space_id'])
                        elif old['space_id']!=p['space_id'] or dist(old['position_m'],p['position_m'])>0.05:
                            old.pop('position_m',None); old.pop('space_id',None); self.count('calibration_conflict')
        return out
    def observations(self,sid,group,t):
        s=self.session(sid); obs=[]; causes=[]; touched=[]
        for frame in group:
            i2=frame['i2']; src=i2['source_id']; fi=i2['payload']['frame_index']; ft=millis(i2['captured_at']); causes.append(i2['message_id'])
            # Closed state is only advanced by actual I2; late S1 alone never closes a frame.
            seen=s['seen_frames'].setdefault(src,{})
            if str(fi) in seen:
                self.count('duplicate_i2_frame'); LOG.warning('I2_DUPLICATE_FRAME session=%s source=%s frame=%s',sid,src,fi); continue
            late=fi<s['latest_frame'].get(src,-1)
            if late:
                self.count('i2_late_processed'); LOG.warning('I2_LATE_FRAME processed without rewinding live state session=%s source=%s frame=%s',sid,src,fi)
            seen[str(fi)]=ft
            s['latest_frame'][src]=max(fi,s['latest_frame'].get(src,-1)); touched.append(src); self.count('i2_frames_processed')
            positions=self.positions_for(frame['positions']); ppe={}
            for a in frame['ppe']:
                p=a['payload']; ppe[p['detection_id']]=[{**i,'uncertain':bool(p.get('uncertain')) or i.get('compliance')=='UNCERTAIN'} for i in p['items']]
            if not frame['positions']: self.count('i2_without_s1')
            for tr in i2['payload']['tracks']:
                tk=key(src,tr['track_id']); old=s['tracks'].get(tk)
                if tr['state']=='LOST':
                    if old and not late and ft>=old['last']: old['lost']=True; old['last']=ft
                    self.count('track_lost'); continue
                pos=positions.get(tr['track_id'],{}); valid_position=bool(pos) and pos.get('class')==tr['class']
                if not valid_position: pos={}
                ppe_items=ppe.get(tr.get('detection_id'),[]) if not tr['predicted'] else []
                current={'source':src,'track_id':tr['track_id'],'track_key':tk,'class':tr['class'],'confidence':float(tr['confidence']),'point_px':pos.get('point_px',point(tr)),'zone_ids':pos.get('zone_ids',[]),'spatial_known':valid_position,'ppe':ppe_items,'time':ft,'cause':i2['message_id'],'entity_id':old['entity_id'] if old and old['class']==tr['class'] else None,'late':late,'frame':fi,'detection_id':tr.get('detection_id')}
                if old and not valid_position and 0<=ft-old['last']<=self.ttl:
                    current['zone_ids']=old.get('zone_ids',[])
                if 'position_m' in pos: current.update(position_m=pos['position_m'],space_id=pos['space_id'])
                obs.append(current)
        return obs,causes,touched
    def compatible(self,a,b):
        return a['source']!=b['source'] and a['class']==b['class'] and 'position_m' in a and 'position_m' in b and a['space_id']==b['space_id'] and abs(a['time']-b['time'])<=self.fusion_ms and dist(a['position_m'],b['position_m'])<=self.fusion_m
    def clusters(self,obs):
        # Greedy complete-link grouping, nearest compatible cluster. No fusion
        # across uncalibrated cameras, or of two tracks from the same camera.
        groups=[]
        for a in sorted(obs,key=lambda x:(x['source'],x['track_id'])):
            choices=[(max(dist(a['position_m'],b['position_m']) for b in g),i) for i,g in enumerate(groups) if all(self.compatible(a,b) for b in g)]
            if choices: groups[min(choices)[1]].append(a)
            else: groups.append([a])
        return groups
    def frame_group(self,sid,group,t):
        s=self.session(sid); obs,causes,touched=self.observations(sid,group,t)
        if not touched: return
        entities=[]; evidence={}; used=set(); visible={x['track_key'] for x in obs}
        for g in self.clusters(obs):
            known=sorted({x['entity_id'] for x in g if x['entity_id'] and x['entity_id'] not in used})
            if not known and not any(x['late'] for x in g):
                # Conservative re-identification: only a disappeared/lost local
                # track of the same class, within TTL and spatial tolerance.
                # An active track in this same frame is never merged with a new one.
                candidates={}
                for x in g:
                    for k,old in s['tracks'].items():
                        if not old['lost'] or k in visible or old['entity_id'] in used or old['source']!=x['source'] or old['class']!=x['class'] or not 0<=x['time']-old['last']<=self.ttl: continue
                        if 'position_m' in x and 'position_m' in old and x['space_id']==old['space_id']:
                            d=dist(x['position_m'],old['position_m']); limit=self.fusion_m
                        else:
                            d=dist(x['point_px'],old['point_px']); limit=80.0
                        if d<=limit: candidates[old['entity_id']]=min(d/max(limit,1e-9),candidates.get(old['entity_id'],float('inf')))
                ranked=sorted((d,eid) for eid,d in candidates.items())
                if ranked and (len(ranked)==1 or ranked[1][0]-ranked[0][0]>0.20):
                    known=[ranked[0][1]]; self.count('identity_reidentified')
            e=known[0] if known else stable('entity',sid,g[0]['source'],g[0]['track_id'],g[0]['time'])
            if e in used: e=stable('entity-split',sid,g[0]['source'],g[0]['track_id'],g[0]['time'])
            used.add(e)
            for x in g:
                hist=s.setdefault('frame_history',{}); hk=key(x['source'],x['frame']); h=hist.setdefault(hk,{'time':x['time'],'tracks':{}}); h['tracks'][x['track_id']]={**x,'entity_id':e,'last':x['time'],'lost':False}
                old=s['tracks'].get(x['track_key'])
                if old and old['entity_id']!=e: self.count('identity_reassociated')
                if not old or (not x['late'] and x['time']>=old['last']):
                    previous_ppe={i['equipment_item']:i for i in (old or {}).get('ppe_cache',[]) if 0<=x['time']-i['seen_at']<=self.ttl}
                    previous_ppe.update({i['equipment_item']:{**i,'seen_at':x['time']} for i in x['ppe']})
                    s['tracks'][x['track_key']]={**x,'entity_id':e,'last':x['time'],'lost':False,'ppe_cache':list(previous_ppe.values())}
            # Keep only I9 observations matched to the exact I2 detection_id;
            # entity payload may carry last observed item during a short TTL.
            sources=sorted({x['source'] for x in g}); zones=sorted({z for x in g for z in x['zone_ids']}); ppe={}
            for x in g:
                for i in (x['ppe'] if x['late'] else s['tracks'].get(x['track_key'],{}).get('ppe_cache',x['ppe'])):
                    item=i['equipment_item']; prev=ppe.get(item)
                    if prev is None or i['confidence']>prev['confidence']: ppe[item]=i
            ent={'entity_id':e,'class':g[0]['class'],'source_ids':sources,'zone_ids':zones,'track_refs':[{'source_id':x['source'],'track_id':x['track_id']} for x in g]}
            if all('position_m' in x for x in g) and len({x['space_id'] for x in g})==1:
                ent.update(position_m=[sum(x['position_m'][j] for x in g)/len(g) for j in (0,1)],space_id=g[0]['space_id'])
            elif len(sources)==1: ent['point_px']=g[0]['point_px']
            # B1 entity PPE enum has only CORRECT, INCORRECT, ABSENT.
            # An indeterminate item must not be converted into a violation.
            valid_ppe=[{k:i[k] for k in ('equipment_item','compliance','confidence')} for i in ppe.values() if i['compliance'] in ('CORRECT','INCORRECT','ABSENT')]
            if valid_ppe: ent['ppe']=valid_ppe
            entities.append(ent); evidence[e]=g
        # Recover S1 crossings after I2 identity creation, preserving event time.
        for mid,p in sorted(list(s['pending'].items()),key=lambda kv:millis(kv[1]['message']['captured_at'])):
            if self.transition(p['message'],retry=True): del s['pending'][mid]; self.count('transition_recovered')
        self.emit(sid,ENTITY,t,sorted(touched)[0],'s2-fusion-2.0',{'entities':entities},causes[0] if causes else None)
        for ent in entities:
            if not any(x['late'] for x in evidence[ent['entity_id']]): self.evaluate_entity(sid,ent,evidence[ent['entity_id']],t)
    def evaluate_entity(self,sid,ent,g,t,*,only_ppe=False):
        s=self.session(sid); e=ent['entity_id']; cls=ent['class']; zones=ent['zone_ids']; conf=min(x['confidence'] for x in g); spatial=all(x['spatial_known'] for x in g)
        ctx={'entity_id':e,'class':cls,'source_ids':ent['source_ids'],'confidence':conf,'cause':g[0]['cause']}
        # Use observed S1 membership; a missing position is not an exit.
        if not only_ppe:
            for zone in zones: s['dwell'].setdefault(key(e,zone),t)
        if spatial and not only_ppe:
            for dk in list(s['dwell']):
                ident,z=__import__('json').loads(dk)
                if ident==e and z not in zones: del s['dwell'][dk]
        for owner,v,r in self.rules({'DWELL_EXCEEDED','PPE_NON_COMPLIANT','OBJECT_STATIONARY','CROSS_CAMERA_MATCH'}):
            if r.get('class') and r['class']!=cls: continue
            typ=r['event_type']; zr=r.get('zone_id')
            if only_ppe and typ!='PPE_NON_COMPLIANT': continue
            if typ=='DWELL_EXCEEDED':
                if not spatial: continue
                active_z={c['ctx'].get('zone_id') for c in s['conditions'].values() if c['owner']==owner and c['rule']['rule_id']==r['rule_id'] and c['ctx'].get('entity_id')==e}
                for z in ([zr] if zr else sorted(set(zones)|active_z)):
                    dur=max(0,t-s['dwell'].get(key(e,z),t)); active=z in zones and dur>=r['threshold']*1000
                    self.condition(sid,owner,v,r,(e,z),active,t,{**ctx,'zone_id':z,'details':{'dwell_s':dur//1000}})
            elif typ=='PPE_NON_COMPLIANT':
                # Evaluate only actual I9 observations; absent I9 is not ABSENT PPE.
                observed={}
                for x in g:
                    for z in (x['zone_ids'] or [None]):
                        for item in x['ppe']:
                            k=(z,item['equipment_item']); old=observed.get(k)
                            if old is None or item['confidence']>old['confidence']: observed[k]=item
                for (z,item),p in observed.items():
                    if zr and z!=zr: continue
                    if r.get('equipment_item') and item!=r['equipment_item']: continue
                    if not r.get('equipment_item') and (self.catalog is None or item not in self.catalog.get(z,[])): continue
                    evidence_key=key(owner,v,r['rule_id'],e,z,item); history=s.setdefault('ppe_evidence',{}); previous=history.get(evidence_key,-1)
                    if t<=previous:
                        self.count('ppe_stale_evidence'); continue
                    history[evidence_key]=t
                    if previous>=0 and t-previous>self.ttl:
                        self.condition(sid,owner,v,r,(e,z,item),False,previous+self.ttl,ctx)
                    c={**ctx,'zone_id':z,'equipment_item':item,'confidence':float(p['confidence']),'uncertain':p['uncertain'],'details':{'compliance':p['compliance'],'min_duration_ms':r['min_duration_ms']}}
                    self.condition(sid,owner,v,r,(e,z,item),p['compliance'] in ('ABSENT','INCORRECT'),t,c)
                if spatial and not only_ppe:
                    for c in list(s['conditions'].values()):
                        if c['owner']==owner and c['rule']['rule_id']==r['rule_id'] and c['ctx'].get('entity_id')==e and c['ctx'].get('zone_id') is not None and c['ctx']['zone_id'] not in zones:
                            self.condition(sid,owner,v,r,tuple(c['identity']),False,t,c['ctx'])
            elif typ=='OBJECT_STATIONARY':
                pos=ent.get('position_m') or ent.get('point_px'); unit=ent.get('space_id') if 'position_m' in ent else 'px:'+ent['source_ids'][0]; ak=key(owner,r['rule_id'],e)
                if (zr and zr not in zones) or pos is None:
                    s['anchor'].pop(ak,None); self.condition(sid,owner,v,r,(e,),False,t,ctx); continue
                base=s['anchor'].get(ak); d=dist(base['point'],pos) if base and base['unit']==unit else 0
                if base is None or base['unit']!=unit or d>r['threshold']:
                    self.condition(sid,owner,v,r,(e,),False,t,ctx); s['anchor'][ak]={'unit':unit,'point':pos}; d=0
                    if base is not None: continue
                self.condition(sid,owner,v,r,(e,),True,t,{**ctx,'zone_id':zr,'details':{'displacement':round(d,3),'unit':'m' if 'position_m' in ent else 'px'}})
            elif typ=='CROSS_CAMERA_MATCH':
                active=len(ent['source_ids'])>=2 and (not zr or zr in zones)
                if active: self.condition(sid,owner,v,r,(e,),True,t,{**ctx,'zone_id':zr,'details':{'source_ids':ent['source_ids']}})
                else:
                    fresh={x['source'] for x in s['tracks'].values() if x['entity_id']==e and not x['lost'] and 0<=t-x['last']<=self.ttl}
                    if len(fresh)<2: self.condition(sid,owner,v,r,(e,),False,t,ctx)
    def tick(self,sid,t,*,wall=None):
        s=self.session(sid); s['watermark']=max(s['watermark'],t); s['last_activity']=wall or wall_ms(); t=s['watermark']
        for ck,c in list(s['conditions'].items()):
            e=c['ctx'].get('entity_id'); active_tracks=[tr for tr in s['tracks'].values() if tr['entity_id']==e and not tr['lost'] and t-tr['last']<=self.ttl] if e else []
            if c['persistent']=='occupancy':
                # S1 sends occupancy only when count changes; later session
                # frames establish duration until a new occupancy sample.
                if t>c['last'] and not c.get('event_id'): self.progress(sid,c,t)
            elif c['persistent']=='membership':
                src=c['identity'][0]
                if not any(x['source']==src for x in active_tracks):
                    if t-c['last']>self.ttl:
                        if c['event_id']: self.event(sid,c,'ENDED',t)
                        del s['conditions'][ck]
                elif t>c['last'] and not c['event_id']: self.progress(sid,c,t)
            elif t-c['last']>self.ttl:
                if c['event_id']: self.event(sid,c,'ENDED',t)
                del s['conditions'][ck]
        current_wall=wall or wall_ms()
        for mid,p in list(s['pending'].items()):
            if current_wall-p['arrival']>=self.grace:
                self.count('transition_unresolved'); LOG.warning('TRANSITION_UNRESOLVED session=%s track=%s id=%s',sid,p['message']['payload']['track_id'],mid); del s['pending'][mid]
        # Keep lost identity tombstones long enough for delayed EXIT; bounded by
        # capture-time TTL plus grace. Preserve session sequence across restart.
        for tk,tr in list(s['tracks'].items()):
            if t-tr['last']>self.grace+self.ttl:
                del s['tracks'][tk]
                for mk,m in list(s['membership'].items()):
                    if m['track_key']==tk: del s['membership'][mk]; s['transition_last'].pop(mk,None)
        for frames in s['seen_frames'].values():
            if len(frames)>20000:
                for fi in sorted(frames,key=lambda v:frames[v])[:len(frames)-20000]: del frames[fi]
        for hk,h in list(s.get('frame_history',{}).items()):
            if t-h['time']>self.grace+self.ttl: del s['frame_history'][hk]
        for ek,et in list(s.get('ppe_evidence',{}).items()):
            if t-et>self.grace+self.ttl: del s['ppe_evidence'][ek]
        live_ids={x['entity_id'] for x in s['tracks'].values()}
        for dk in list(s['dwell']):
            if __import__('json').loads(dk)[0] not in live_ids: del s['dwell'][dk]
        for ak in list(s['anchor']):
            if __import__('json').loads(ak)[-1] not in live_ids: del s['anchor'][ak]
    def late_auxiliary(self,sid,source,frame,rows):
        s=self.session(sid); history=s.get('frame_history',{}).get(key(source,frame))
        if history is None:
            self.count('aux_without_i2',len(rows)); LOG.warning('AUX_WITHOUT_I2_OR_EXPIRED session=%s source=%s frame=%s',sid,source,frame); return
        positions=self.positions_for([m for m in rows if m['schema']==S1]); ppe={}
        for m in rows:
            if m['schema']==I9:
                p=m['payload']; ppe[p['detection_id']]=[{**i,'uncertain':bool(p.get('uncertain')) or i['compliance']=='UNCERTAIN'} for i in p['items']]
        for tr in history['tracks'].values():
            pos=positions.get(tr['track_id']); items=ppe.get(tr.get('detection_id')); changed=False
            if pos and pos['class']==tr['class']:
                tr['point_px']=pos['point_px']; tr['zone_ids']=sorted(set(tr['zone_ids'])|set(pos['zone_ids'])) if tr['spatial_known'] else pos['zone_ids']; tr['spatial_known']=True
                if 'position_m' in pos: tr.update(position_m=pos['position_m'],space_id=pos['space_id'])
                changed=True
            if items is not None: tr['ppe']=items; changed=True
            if not changed: continue
            current=s['tracks'].get(tr['track_key']); latest=current is not None and current['frame']==frame and not current['lost']
            if latest and pos:
                for field in ('point_px','zone_ids','spatial_known','position_m','space_id'):
                    if field in tr: current[field]=tr[field]
            if current is not None and items is not None:
                cache={i['equipment_item']:i for i in current.get('ppe_cache',[])}
                for i in items:
                    prev=cache.get(i['equipment_item']); observed=tr['last']
                    if (prev is None or observed>=prev['seen_at']) and 0<=current['last']-observed<=self.ttl: cache[i['equipment_item']]={**i,'seen_at':observed}
                current['ppe_cache']=list(cache.values())
            e={'entity_id':tr['entity_id'],'class':tr['class'],'source_ids':[source],'zone_ids':tr['zone_ids'],'point_px':tr['point_px']}
            if 'position_m' in tr: e.update(position_m=tr['position_m'],space_id=tr['space_id'])
            # Historical PPE uses exact frame context; never rewind live spatial or identity state.
            self.evaluate_entity(sid,e,[tr],tr['last'],only_ppe=not latest or any(x['entity_id']==tr['entity_id'] and x['source']!=source and not x['lost'] and abs(x['last']-tr['last'])<=self.fusion_ms for x in s['tracks'].values()))
            if not latest and current is not None and current.get('spatial_known') and current['last']>tr['last']:
                for c in list(s['conditions'].values()):
                    if c.get('event_id') and c['rule']['event_type']=='PPE_NON_COMPLIANT' and c['ctx'].get('entity_id')==tr['entity_id'] and c['ctx'].get('zone_id') is not None and c['ctx']['zone_id'] not in current['zone_ids']:
                        self.condition(sid,c['owner'],c['version'],c['rule'],tuple(c['identity']),False,current['last'],c['ctx'])
            self.count('late_auxiliary_applied')
    def process(self,messages,*,wall=None,pending_sessions=()):
        """Process a validated, deduplicated microbatch; emit in capture order.

        The caller persists inputs, state and outputs in one SQLite transaction.
        No per-frame deepcopy or network call. Missing I2 never marks a frame closed.
        """
        self.out=[]; by_session=defaultdict(list); current=wall if wall is not None else wall_ms()
        for m in messages:
            if m['schema']==ARTIFACT: self.announce(m,current)
        self.retry_artifacts(current)
        for m in messages:
            if m['schema']==RULE_CMD: self.command(m)
            elif m['schema']==SESSION and not m.get('session_id'):
                self.count('session_start_without_id'); LOG.warning('P6_SESSION_START_WITHOUT_ID: metadata only; no identity inferred')
                if m['payload'].get('previous_session_id'): self.schedule_close(m['payload']['previous_session_id'],current,'SESSION_REPLACED')
            elif m['schema']!=ARTIFACT:
                if m['session_id'] in self.state['closed_sessions']:
                    self.count('closed_session_late'); continue
                by_session[m['session_id']].append(m)
        for sid,rows in by_session.items():
            frames={}; timeline=[]; s=self.session(sid)
            for m in rows:
                schema=m['schema']; t=millis(m.get('captured_at',m['published_at']))
                if schema in FRAME_SCHEMAS:
                    fk=(m['source_id'],m['payload']['frame_index']); frame=frames.setdefault(fk,{'i2':None,'positions':[],'ppe':[]})
                    if schema==I2:
                        if frame['i2'] is None: frame['i2']=m
                        else: self.count('duplicate_i2_frame')
                    elif schema==S1: frame['positions'].append(m)
                    else: frame['ppe'].append(m)
                else: timeline.append((t,-1 if schema==SESSION else 1,m))
            ready=[]
            for fk,f in frames.items():
                if f['i2'] is None:
                    # Adapter holds unmatched observations for grace; if they
                    # arrive late, never discard a future I2 as "closed".
                    aux=f['positions']+f['ppe']; timeline.append((min(millis(m['captured_at']) for m in aux),2,(fk[0],fk[1],aux))); continue
                ready.append((millis(f['i2']['captured_at']),fk[0],f))
            ready.sort(key=lambda x:(x[0],x[1],x[2]['i2']['payload']['frame_index']))
            while ready:
                t,src,f=ready.pop(0); group=[f]; sources={src}; keep=[]
                for j,(ft,fs,ff) in enumerate(ready):
                    if ft-t>self.fusion_ms:
                        keep.extend(ready[j:]); break
                    if fs not in sources: group.append(ff); sources.add(fs)
                    else: keep.append((ft,fs,ff))
                ready=keep; timeline.append((t,0,group))
            for t,kind,item in sorted(timeline,key=lambda x:(x[0],x[1])):
                if kind==0: self.frame_group(sid,item,t)
                elif kind==2: self.late_auxiliary(sid,*item)
                elif kind==-1:
                    self.count('session_started')
                    previous=item['payload'].get('previous_session_id')
                    if previous: self.schedule_close(previous,current,'SESSION_REPLACED')
                elif item['schema']==REPLAY:
                    if item['payload']['state']=='STOPPED': self.schedule_close(sid,current,'REPLAY_STOPPED')
                    # PAUSED is not a terminal state; keep conditions intact.
                elif item['schema']==TRANS: self.transition(item,arrival=wall)
                elif item['schema']==OCC: self.occupancy(item)
                if kind==0 or (kind==1 and item['schema'] in (TRANS,OCC)): self.tick(sid,t,wall=wall)
        # Expire unresolved transitions even when the source stops sending.
        current=wall or wall_ms()
        for sid,s in self.state['sessions'].items():
            for mid,p in list(s['pending'].items()):
                if current-p['arrival']>=self.grace:
                    self.count('transition_unresolved'); LOG.warning('TRANSITION_UNRESOLVED session=%s id=%s',sid,mid); del s['pending'][mid]
        self.finish_sessions(current,pending_sessions)
        return self.out
    def validar_mensagem_entrada(self,m): return validate(m)
    def processar_mensagens(self,messages): return self.process([validate(m) for m in messages])
    fusao_e_deduplicacao=processar_mensagens

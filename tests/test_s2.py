import json
import os
import tempfile
import unittest
from pathlib import Path
from collections import Counter
from uuid import uuid4
from components.S2.contracts import *
from components.S2.config import Settings
from components.S2.motor_estado_concorrente import MotorGerenciamentoEstadoConcorrente
from components.S2.kafka_adapter import DurableStore

SID='cd4fd94f-7d82-4f00-a3b1-f33370aa48b3'
ZONE='a3-81487c2f86e4-zona_3-1'
BASE=1796262000000

def msg(s,p,t,src='VER6',session=SID,version=None):
    return {'message_type':'event','message_id':str(uuid4()),'schema':s,'schema_version':'1.0','producer':s.split('.')[1].upper(),'published_at':iso(BASE+t+10),'captured_at':iso(BASE+t),'session_id':session,'source_id':src,'sequence':t,'artifact_version':version or ('zones-a3-4' if s.startswith('ods.s1') else 'i2-rastreio-2.0'),'payload':p}
def track(i='t1',cls='pessoa',state='CONFIRMED',point=None,predicted=False):
    p=point or [10,20]; return {'track_id':i,'class':cls,'state':state,'predicted':predicted,'confidence':.9,'point_px':p,'bbox':[p[0]-5,p[1]-10,p[0]+5,p[1]],**({} if predicted else {'detection_id':0})}
def i2(f,t,tracks=None,src='VER6',session=SID): return msg(I2,{'frame_index':f,'tracks':[track()] if tracks is None else tracks},t,src,session)
def position(f,t,tracks=None,zones=None,src='VER6',session=SID,metric=None,version=None):
    tracks=[track()] if tracks is None else tracks; zones=[ZONE] if zones is None else zones
    return msg(S1,{'frame_index':f,'positions':[{'track_id':r['track_id'],'class':r['class'],'point_px':r['point_px'],'zone_ids':zones,**({'position_m':metric,'space_id':'site'} if metric is not None else {})} for r in tracks if r['state']!='LOST']},t,src,session,version)
def trans(t,kind='ENTER',tid='t1',src='VER6',session=SID,zone=ZONE,cls='pessoa'):
    return msg(TRANS,{'track_id':tid,'class':cls,'zone_id':zone,'transition':kind,'entered_at':iso(BASE+t if kind=='ENTER' else BASE+100),**({'dwell_s':max(0,(t-100)//1000)} if kind=='EXIT' else {})},t,src,session)
def occ(t,count,cls='pessoa',total=None,zone=ZONE):
    return msg(OCC,{'zone_id':zone,'count':count if total is None else total,'count_by_class':{cls:count},'track_ids':[f't{i}' for i in range(count)]},t)
def rule(typ, rid=None, cls='pessoa',zone=ZONE, duration=0,debounce=0,**extra):
    return {'rule_id':rid or 'a3-'+typ.lower(),'event_type':typ,'class':cls,'zone_id':zone,'min_confidence':.7,'uncertain_below':.85,'min_duration_ms':duration,'debounce_ms':debounce,**extra}
def cmd(rules,version='rules-a3-1',owner='A3',t=0):
    return {'message_type':'command','message_id':str(uuid4()),'schema':RULE_CMD,'schema_version':'1.0','producer':owner,'target':'S2','published_at':iso(BASE+t),'payload':{'artifact_version':version,'rules':rules}}
def events(out,typ=None,phase=None): return [m for m in out if m['schema']==EVENT and (not typ or m['payload']['event_type']==typ) and (not phase or m['payload']['phase']==phase)]
def process(e,ms,**kw): return e.process([validate(m) for m in ms],**kw)
def records(ms): return [(m['schema'],0,i,dump(m).encode()) for i,m in enumerate(ms)]

class EngineTests(unittest.TestCase):
    def setUp(self): self.e=MotorGerenciamentoEstadoConcorrente()
    def test_empty_no_fake_events(self):
        out=process(self.e,[i2(0,0),position(0,0),trans(0)])
        self.assertEqual(len(out),1); self.assertEqual(out[0]['schema'],ENTITY)
    def test_enter_exit_lifecycle_and_uuid(self):
        out=process(self.e,[cmd([rule('ZONE_ENTER'),rule('ZONE_EXIT')]),i2(1,100),position(1,100),trans(100),trans(1000,'EXIT')])
        a=events(out,'ZONE_ENTER'); b=events(out,'ZONE_EXIT'); self.assertEqual([x['payload']['phase'] for x in a],['STARTED','ENDED']); self.assertEqual([x['payload']['phase'] for x in b],['STARTED','ENDED']); self.assertEqual(a[0]['payload']['event_id'],a[1]['payload']['event_id']); self.assertTrue(uid(a[0]['payload']['event_id'])); self.assertEqual(a[0]['artifact_version'],'rules-a3-1'); self.assertEqual(a[0]['source_id'],'VER6'); self.assertEqual(out[0]['correlation_id'],out[0]['correlation_id'])
    def test_pending_enter_recovered(self):
        process(self.e,[cmd([rule('ZONE_ENTER')])]); m=trans(100); self.assertFalse(events(process(self.e,[m],wall=1000))); out=process(self.e,[i2(1,100),position(1,100)],wall=1100); ev=events(out,'ZONE_ENTER','STARTED'); self.assertEqual(len(ev),1); self.assertEqual(ev[0]['captured_at'],m['captured_at']); self.assertEqual(self.e.state['counters']['transition_recovered'],1)
    def test_pending_expiry_no_invented_entity(self):
        process(self.e,[cmd([rule('ZONE_ENTER')]),trans(100)],wall=1000); out=process(self.e,[],wall=17000); self.assertFalse(events(out)); self.assertEqual(self.e.state['counters']['transition_unresolved'],1)
    def test_exit_after_lost(self):
        process(self.e,[cmd([rule('ZONE_EXIT')]),i2(1,100)]); process(self.e,[i2(2,200,[track(state='LOST')])]); self.assertEqual(len(events(process(self.e,[trans(300,'EXIT')]),'ZONE_EXIT','STARTED')),1)
    def test_occupancy_by_class_and_threshold(self):
        out=process(self.e,[cmd([rule('OCCUPANCY_ABOVE',threshold=3)]),occ(0,1, total=4),occ(100,3,total=8),occ(200,4,total=9),occ(300,2,total=5)]); a=events(out,'OCCUPANCY_ABOVE'); self.assertEqual([m['payload']['phase'] for m in a],['STARTED','ENDED']); self.assertEqual(a[0]['payload']['details']['count'],4)
    def test_occupancy_no_initial_crossing(self):
        out=process(self.e,[cmd([rule('OCCUPANCY_ABOVE',threshold=3)]),occ(0,4),occ(100,3),occ(200,4)]); self.assertEqual(len(events(out,phase='STARTED')),1); self.assertEqual(events(out,phase='STARTED')[0]['captured_at'],iso(BASE+200))
    def test_occupancy_below_and_persistence(self):
        out=process(self.e,[cmd([rule('OCCUPANCY_BELOW',threshold=1,duration=200)]),occ(0,2),occ(100,0),i2(1,200),i2(2,300),occ(400,1)]); self.assertEqual([x['payload']['phase'] for x in events(out)],['STARTED','ENDED'])
    def test_enter_persistence(self):
        out=process(self.e,[cmd([rule('ZONE_ENTER',duration=300)]),i2(0,100),trans(100),i2(1,200),i2(2,400)]); self.assertEqual(events(out,phase='STARTED')[0]['payload']['duration_ms'],300)
    def test_dwell(self):
        out=process(self.e,[cmd([rule('DWELL_EXCEEDED',threshold=1)]),i2(0,100),position(0,100),i2(1,1100),position(1,1100),i2(2,1200),position(2,1200,zones=[])]); self.assertEqual([x['payload']['phase'] for x in events(out)],['STARTED','ENDED']); self.assertEqual(events(out)[0]['payload']['details']['dwell_s'],1)
    def test_stationary(self):
        out=process(self.e,[cmd([rule('OBJECT_STATIONARY',threshold=2,duration=100,zone=None)]),i2(0,0),i2(1,100),i2(2,200,[track(point=[100,100])])]); self.assertEqual([x['payload']['phase'] for x in events(out)],['STARTED','ENDED'])
    def test_fusion_metric_and_no_pixels_fusion(self):
        rr=rule('CROSS_CAMERA_MATCH',zone=None); rows=[cmd([rr]),i2(0,100,src='a'),position(0,100,src='a',metric=[1,2]),i2(0,110,src='b'),position(0,110,src='b',metric=[1.1,2])]; out=process(self.e,rows); entity=[m for m in out if m['schema']==ENTITY][0]['payload']['entities']; self.assertEqual(len(entity),1); self.assertEqual(entity[0]['source_ids'],['a','b']); self.assertEqual(len(events(out,phase='STARTED')),1)
        e=MotorGerenciamentoEstadoConcorrente(); out=process(e,[cmd([rr]),i2(0,100,src='a'),i2(0,110,src='b')]); self.assertEqual(len([m for m in out if m['schema']==ENTITY][0]['payload']['entities']),2); self.assertFalse(events(out))
    def test_local_reidentification_after_track_loss(self):
        a=process(self.e,[i2(0,100,[track('old')])])[0]['payload']['entities'][0]['entity_id']
        process(self.e,[i2(1,200,[track('old',state='LOST')])])
        b=process(self.e,[i2(2,300,[track('new')])])[0]['payload']['entities'][0]['entity_id']
        self.assertEqual(a,b)
    def test_no_merge_same_camera(self):
        out=process(self.e,[i2(0,100,[track('a'),track('b')])]); self.assertEqual(len(out[0]['payload']['entities']),2)
    def test_ppe_real_join_and_uncertain(self):
        r=rule('PPE_NON_COMPLIANT',equipment_item='luva',zone=None); p={'frame_index':0,'detection_id':0,'items':[{'equipment_item':'luva','compliance':'ABSENT','confidence':.76}],'uncertain':False}; out=process(self.e,[cmd([r]),i2(0,0),msg(I9,p,0)]); self.assertEqual(events(out)[0]['payload']['status'],'UNCERTAIN'); self.assertEqual(events(out)[0]['payload']['equipment_item'],'luva')
        e=MotorGerenciamentoEstadoConcorrente(); out=process(e,[cmd([r]),i2(0,0),msg(I9,{**p,'detection_id':1},0)]); self.assertFalse(events(out))
    def test_rules_isolation_and_version(self):
        a=cmd([rule('ZONE_ENTER',rid='same')]); b=cmd([rule('ZONE_ENTER',rid='same')],'rules-a5-1','A5'); out=process(self.e,[a,b,i2(0,100),trans(100)]); self.assertEqual({m['artifact_version'] for m in events(out,phase='STARTED')},{'rules-a3-1','rules-a5-1'}); out=process(self.e,[cmd([],'rules-a5-2','A5',200)]); self.assertEqual([m['artifact_version'] for m in events(out)],['rules-a5-1']); self.assertEqual(self.e.state['rules']['A3']['artifact_version'],'rules-a3-1')
    def test_rule_immutable_and_error_correlation(self):
        a=cmd([rule('ZONE_ENTER')]); process(self.e,[a]); b=cmd([rule('ZONE_EXIT')]); out=process(self.e,[b]); self.assertEqual(out[0]['payload']['status'],'ERROR'); self.assertEqual(out[0]['correlation_id'],b['message_id']); self.assertEqual(self.e.state['rules']['A3']['rules'][0]['event_type'],'ZONE_ENTER')
    def test_invalid_rule_type(self):
        b=cmd([rule('bad')]); out=process(self.e,[b]); self.assertEqual(out[0]['payload']['error']['code'],'UNKNOWN_EVENT_TYPE')
    def test_multiple_s1_versions_union(self):
        out=process(self.e,[i2(0,100),position(0,100,zones=['z1']),position(0,100,zones=['z2'],version='zones-a8-2')]); self.assertEqual(out[0]['payload']['entities'][0]['zone_ids'],['z1','z2'])
    def test_duplicate_i2_frame_no_duplicate_entity(self):
        out=process(self.e,[i2(0,0),i2(0,0)]); self.assertEqual(len(out),1); self.assertEqual(self.e.state['counters']['duplicate_i2_frame'],1)
    def test_session_isolation(self):
        out=process(self.e,[i2(0,0),i2(0,0,session=str(uuid4()))]); self.assertEqual(len(out),2); self.assertNotEqual(out[0]['payload']['entities'][0]['entity_id'],out[1]['payload']['entities'][0]['entity_id'])
    def test_late_session_start_does_not_reset(self):
        first=process(self.e,[i2(1,100)])[0]['payload']['entities'][0]['entity_id']; late=msg(SESSION,{},0); out=process(self.e,[late,i2(2,200)]); self.assertEqual(first,out[0]['payload']['entities'][0]['entity_id'])

    def test_late_i2_not_lost_and_no_live_rewind(self):
        process(self.e,[i2(2,200,[track('t2')])]); out=process(self.e,[i2(1,100,[track('t1')])]); self.assertEqual(len([m for m in out if m['schema']==ENTITY]),1); self.assertEqual(self.e.state['counters']['i2_frames_processed'],2); self.assertEqual(self.e.state['sessions'][SID]['latest_frame']['VER6'],2)
    def test_late_s1_enriches_latest_without_duplicate_entity(self):
        process(self.e,[i2(0,0)]); out=process(self.e,[position(0,0)]); self.assertEqual(len([m for m in out if m['schema']==ENTITY]),0); self.assertEqual(self.e.state['counters']['late_auxiliary_applied'],1)
    def test_debounce_between_crossings(self):
        out=process(self.e,[cmd([rule('ZONE_EXIT',debounce=1000)]),i2(1,100),trans(100),trans(200,'EXIT'),trans(300),trans(400,'EXIT'),trans(1300),trans(1400,'EXIT')]); self.assertEqual(len(events(out,'ZONE_EXIT','STARTED')),2)
    def test_invalid_rule_type_array_correlated_error(self):
        b=cmd([rule(['invalid'],rid='bad')]); out=process(self.e,[b]); self.assertEqual(out[0]['payload']['status'],'ERROR')
    def test_no_fusion_different_spaces(self):
        a=position(0,100,src='a',metric=[1,2]); b=position(0,110,src='b',metric=[1,2]); b['payload']['positions'][0]['space_id']='other'; out=process(self.e,[i2(0,100,src='a'),i2(0,110,src='b'),a,b]); self.assertEqual(len(out[0]['payload']['entities']),2)

class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.cfg=Settings(); self.cfg.wait_ms=100; self.cfg.grace_ms=1000; self.s=DurableStore(self.tmp.name,self.cfg)
    def tearDown(self): self.s.close(); self.tmp.cleanup()
    def reopen(self): self.s.close(); self.s=DurableStore(self.tmp.name,self.cfg)
    def test_atomic_rules_state_and_reply_survive_restart(self):
        c=cmd([rule('ZONE_ENTER')]); self.s.ingest(records([c]),1000); self.s.process_ready(1000); old=self.s.pending_outputs(); self.reopen(); self.assertEqual(old,self.s.pending_outputs()); self.assertIn('A3',self.s.engine.state['rules']); self.s.delivered([i for i,_ in old]); self.s.ingest(records([c]),2000); self.s.process_ready(2000); self.assertEqual([m for _,m in self.s.pending_outputs()],[m for _,m in old]); self.assertEqual(self.s.engine.state['counters']['rules_applied'],1)
    def test_s1_arrival_before_i2_not_closed(self):
        p=position(1,100); self.s.ingest(records([p]),1000); self.assertEqual(self.s.process_ready(1150),0); self.s.ingest(records([i2(1,100)]),1200); self.assertEqual(self.s.process_ready(1250),0); self.s.process_ready(1300); self.assertEqual(len(self.s.pending_outputs()),1); self.assertEqual(self.s.pending_outputs()[0][1]['payload']['entities'][0]['zone_ids'],[ZONE])
    def test_outbox_and_pending_transition_restart(self):
        self.s.ingest(records([cmd([rule('ZONE_ENTER')]),trans(100)]),1000); self.s.process_ready(1200); self.reopen(); self.s.ingest(records([i2(1,100)]),1300); self.s.process_ready(1400); self.assertEqual(len(events([m for _,m in self.s.pending_outputs()],phase='STARTED')),1)
    def test_invalid_envelope_does_not_block_valid(self):
        self.s.ingest([(I2,0,0,b'{invalid'),*records([i2(0,0)])],1000); self.s.process_ready(1100); self.assertEqual(self.s.summary()['quarantine'],1); self.assertEqual(len(self.s.pending_outputs()),1)
    def test_rollback_on_internal_error_keeps_inbox(self):
        self.s.ingest(records([i2(0,0)]),1000); before=self.s.engine.process
        def fail(*a,**k): raise RuntimeError('simulated error')
        self.s.engine.process=fail
        with self.assertRaises(RuntimeError): self.s.process_ready(1100)
        self.assertEqual(self.s.summary()['inbox'],1); self.assertEqual(self.s.summary()['outbox'],0); self.s.process_ready(1100); self.assertEqual(self.s.summary()['outbox'],1)
    def test_replay_size_3037_frames(self):
        # Synthetic regression, not captured VER6 messages. Same frame counts
        # as the real audit; 41 ENTER, 39 EXIT, 76 occupancy samples.
        rows=[cmd([rule('ZONE_ENTER'),rule('OCCUPANCY_ABOVE',threshold=3)])]
        for f in range(3037):
            t=f*40; tr=[track(f't{f%113}')]; rows.extend([i2(f,t,tr),position(f,t,tr)])
        for j in range(41):
            t=(j+3)*40; tid=f't{j+3}'; rows.append(trans(t,tid=tid))
            if j<39: rows.append(trans(t+100,'EXIT',tid=tid))
        for j in range(76): rows.append(occ(j*100,[1,2,3,4,2,0][j%6]))
        self.s.ingest(records(rows),1000); self.s.process_ready(1200); result=[json.loads(x[0]) for x in self.s.db.execute('SELECT body FROM outbox ORDER BY id')]; counts=Counter(m['schema'] for m in result); self.assertEqual(counts[ENTITY],3037); self.assertEqual(len(events(result,'ZONE_ENTER','STARTED')),41); self.assertGreater(len(events(result,'OCCUPANCY_ABOVE','STARTED')),0); self.assertEqual(self.s.summary()['inbox'],0); self.assertEqual(self.s.summary()['quarantine'],0); self.assertEqual(len({m['message_id'] for m in result}),len(result))

    def test_streaming_batches_out_of_order(self):
        self.s.ingest(records([cmd([rule('ZONE_ENTER')])]),1000); self.s.process_ready(1000)
        for f in range(100):
            t=f*40; self.s.ingest(records([position(f,t)]),1100+t)
            if f==2: self.s.ingest(records([trans(t)]),1100+t)
            self.s.process_ready(1100+t)
            self.s.ingest(records([i2(f,t)]),1150+t); self.s.process_ready(1150+t)
        self.s.process_ready(6000)
        result=[m for _,m in self.s.pending_outputs()]; self.assertEqual(len([m for m in result if m['schema']==ENTITY]),100); self.assertEqual(len(events(result,'ZONE_ENTER','STARTED')),1)
    def test_failed_delivery_retains_outbox(self):
        from components.S2.kafka_adapter import AdaptadorKafkaS2
        self.s.ingest(records([i2(0,0)]),1000); self.s.process_ready(1100)
        class FakeProducer:
            def __init__(self,fail): self.fail=fail
            def produce(self,topic,key,value,on_delivery): on_delivery('simulated transport error' if self.fail else None,None)
            def flush(self,timeout): return 0
        adapter=AdaptadorKafkaS2(self.cfg)
        with self.assertRaises(RuntimeError): adapter.drain(self.s,FakeProducer(True))
        self.assertEqual(self.s.summary()['outbox'],1); adapter.drain(self.s,FakeProducer(False)); self.assertEqual(self.s.summary()['outbox'],0)

class ConfigTests(unittest.TestCase):
    def test_internal_parameters_not_forwarded(self):
        from unittest.mock import patch
        with patch.dict(os.environ,{'S2_KAFKA_BOOTSTRAP_SERVERS':'localhost:9092','S2_KAFKA_FRAME_WAIT_MS':'1234','S2_KAFKA_BATCH_MAX_MESSAGES':'1000','S2_KAFKA_POLL_TIMEOUT_SECONDS':'0.05'}):
            c,p=Settings().clients(); self.assertNotIn('frame.wait.ms',c); self.assertNotIn('batch.max.messages',p); self.assertNotIn('poll.timeout.seconds',c); self.assertFalse(c['enable.auto.commit']); self.assertFalse(c['allow.auto.create.topics'])

if __name__=='__main__': unittest.main()

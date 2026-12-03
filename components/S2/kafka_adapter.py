"""Single active S2 process; durable SQLite inbox + state + outbox.

Kafka offsets are committed in batches only after all consumed records are
locally durable. The outbox is deleted only after broker delivery succeeds.
The state volume is essential: at-least-once delivery, not distributed
exactly-once. A crash after delivery can replay the same message IDs.
"""
import json
import logging
import os
import sqlite3
import time
import signal
from collections import defaultdict
from pathlib import Path
from .contracts import *
from .motor_estado_concorrente import MotorGerenciamentoEstadoConcorrente, wall_ms
from .config import Settings
from .artifacts import Registry

LOG=logging.getLogger('S2.kafka')

class DurableStore:
    def __init__(self,directory,settings,catalog=None):
        directory=Path(directory); directory.mkdir(parents=True,exist_ok=True)
        self.cfg=settings; self.catalog=catalog; self.registry=Registry(settings.registry_urls,settings.registry_dir); self.db=sqlite3.connect(directory/'s2.sqlite3',timeout=30)
        self.db.execute('PRAGMA journal_mode=WAL'); self.db.execute('PRAGMA synchronous=FULL'); self.db.execute('PRAGMA busy_timeout=30000')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS inbox(id INTEGER PRIMARY KEY AUTOINCREMENT, mid TEXT UNIQUE NOT NULL, arrival INTEGER NOT NULL, schema TEXT NOT NULL, session TEXT, source TEXT, frame INTEGER, body TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS inbox_arrival ON inbox(arrival);
        CREATE TABLE IF NOT EXISTS seen(mid TEXT PRIMARY KEY, processed INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS checkpoint(id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS quarantine(id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, topic TEXT, partition INTEGER, offset INTEGER, reason TEXT, body TEXT);
        CREATE TABLE IF NOT EXISTS stats(name TEXT PRIMARY KEY, value INTEGER NOT NULL);
        '''); self.db.commit()
        self.engine=self.load_engine()
    def load_engine(self):
        row=self.db.execute('SELECT body FROM checkpoint WHERE id=1').fetchone()
        return MotorGerenciamentoEstadoConcorrente(ttl=self.cfg.ttl,grace=self.cfg.grace_ms,fusion_ms=self.cfg.fusion_ms,fusion_m=self.cfg.fusion_m,state=json.loads(row[0]) if row else None,catalog=self.catalog,registry=self.registry,strict_zones=self.cfg.strict_zones)
    def stat(self,k,n=1):
        self.db.execute('INSERT INTO stats VALUES(?,?) ON CONFLICT(name) DO UPDATE SET value=value+excluded.value',(k,n))
    def save_engine(self,outputs):
        self.db.execute('INSERT INTO checkpoint VALUES(1,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body',(dump(self.engine.state),))
        self.db.executemany('INSERT INTO outbox(body) VALUES(?)',[(dump(validate_output(m)),) for m in outputs])
    def bootstrap(self,rules):
        if not rules: return
        try:
            with self.db:
                self.engine.out=[]
                for owner,p in rules.items():
                    # Persistent current configuration wins over initial file.
                    if owner not in self.engine.state['rules']: self.engine.install(owner,p,startup=True)
                self.save_engine(self.engine.out)
        except Exception:
            self.engine=self.load_engine(); raise
    def ingest(self,records,arrival=None):
        at=arrival if arrival is not None else wall_ms()
        with self.db:
            for topic,partition,offset,raw in records:
                self.stat('received:'+topic)
                try:
                    m=validate(json.loads(raw),topic)
                    body=dump(m)
                except (ValueError,TypeError,KeyError,AttributeError,UnicodeError,OverflowError) as e:
                    rawtext=raw.decode('utf-8',errors='replace') if isinstance(raw,bytes) else str(raw)
                    self.db.execute('INSERT INTO quarantine(at,topic,partition,offset,reason,body) VALUES(?,?,?,?,?,?)',(at,topic,partition,offset,str(e),rawtext[:1048576])); self.stat('invalid:'+topic)
                    LOG.warning('QUARANTINE topic=%s partition=%s offset=%s reason=%s',topic,partition,offset,e); continue
                mid=m['message_id']; s=m['schema']; p=m['payload']
                if self.db.execute('SELECT 1 FROM seen WHERE mid=?',(mid,)).fetchone():
                    if s==RULE_CMD:
                        self.engine.out=[]
                        if self.engine.replay_reply(m): self.save_engine(self.engine.out)
                        else:
                            # Upgrade from an older checkpoint without the RPC cache.
                            self.db.execute('DELETE FROM seen WHERE mid=?',(mid,))
                            self.db.execute('INSERT OR IGNORE INTO inbox(mid,arrival,schema,session,source,frame,body) VALUES(?,?,?,?,?,?,?)',(mid,at,s,None,None,None,body))
                    self.stat('duplicates:'+topic); continue
                inserted=self.db.execute('INSERT OR IGNORE INTO inbox(mid,arrival,schema,session,source,frame,body) VALUES(?,?,?,?,?,?,?)',(mid,at,s,m.get('session_id'),m.get('source_id'),p.get('frame_index') if s in FRAME_SCHEMAS else None,body)).rowcount
                if not inserted: self.stat('duplicates:'+topic)
    def ready(self,at,force=False):
        # Scan durable pending metadata, never close a frame on S1 alone.
        # When I2 is present, wait from I2 arrival, not the earlier S1 arrival.
        groups=defaultdict(list); ids=[]
        for row in self.db.execute('SELECT id,arrival,schema,session,source,frame FROM inbox ORDER BY id'):
            ident,arrival,schema,sid,src,frame=row
            if schema in FRAME_SCHEMAS: groups[(sid,src,frame)].append(row)
            elif schema in (RULE_CMD,ARTIFACT) or force or arrival<=at-self.cfg.wait_ms: ids.append(ident)
        for rows in groups.values():
            base=[r[1] for r in rows if r[2]==I2]
            sid,src,fi=rows[0][3:6]; state=self.engine.state['sessions'].get(sid,{})
            already=str(fi) in state.get('seen_frames',{}).get(src,{})
            ready=force or (bool(base) and min(base)<=at-self.cfg.wait_ms) or (not base and (already or min(r[1] for r in rows)<=at-self.cfg.grace_ms))
            if ready: ids.extend(r[0] for r in rows)
        return sorted(ids)
    def process_ready(self,at=None,force=False):
        at=wall_ms() if at is None else at; ids=self.ready(at,force)
        # Pending transitions have a wall-clock expiry even with no input.
        expires=any(at-p['arrival']>=self.cfg.grace_ms for s in self.engine.state['sessions'].values() for p in s['pending'].values())
        control_due=any(p['deadline']<=at for p in self.engine.state['closures'].values()) or any(p['next']<=at and millis(p['descriptor']['valid_from'])<=at for p in self.engine.state['artifact_pending'].values())
        if not ids and not expires and not control_due: return 0
        rows=[]
        for i in range(0,len(ids),500):
            chunk=ids[i:i+500]; rows.extend(self.db.execute('SELECT id,mid,body FROM inbox WHERE id IN ('+','.join('?' for _ in chunk)+') ORDER BY id',chunk).fetchall())
        try:
            selected=set(ids)
            pending_sessions={sid for ident,sid in self.db.execute('SELECT id,session FROM inbox WHERE session IS NOT NULL') if ident not in selected}
            outputs=self.engine.process([json.loads(r[2]) for r in rows],wall=at,pending_sessions=pending_sessions)
            with self.db:
                self.save_engine(outputs)
                self.db.executemany('INSERT OR IGNORE INTO seen VALUES(?,?)',[(r[1],at) for r in rows])
                self.db.executemany('DELETE FROM inbox WHERE id=?',[(r[0],) for r in rows]); self.stat('processed',len(rows))
        except Exception:
            self.engine=self.load_engine(); LOG.exception('PROCESS_BATCH_FAILED pending inputs retained; no data deleted'); raise
        return len(rows)
    def pending_outputs(self,limit=2000): return [(i,json.loads(b)) for i,b in self.db.execute('SELECT id,body FROM outbox ORDER BY id LIMIT ?',(limit,))]
    def delivered(self,ids):
        with self.db:
            self.db.executemany('DELETE FROM outbox WHERE id=?',[(i,) for i in ids]); self.stat('delivered',len(ids))
    def summary(self):
        return {'transport':dict(self.db.execute('SELECT name,value FROM stats')),'engine':self.engine.state['counters'],'rules':{o:{'version':a['artifact_version'],'ids':[r['rule_id'] for r in a['rules']]} for o,a in self.engine.state['rules'].items()},'inbox':self.db.execute('SELECT count(*) FROM inbox').fetchone()[0],'outbox':self.db.execute('SELECT count(*) FROM outbox').fetchone()[0],'quarantine':self.db.execute('SELECT count(*) FROM quarantine').fetchone()[0],'sessions':len(self.engine.state['sessions']),'artifacts':self.engine.state['artifacts'],'artifact_pending':self.engine.state['artifact_pending'],'closed_sessions':len(self.engine.state['closed_sessions'])}
    def close(self): self.db.close()

class AdaptadorKafkaS2:
    def __init__(self,settings=None,catalog=None,rules=None):
        self.cfg=settings or Settings(); self.catalog=catalog; self.rules=rules; self.running=True
    def run(self):
        from confluent_kafka import Consumer, Producer, KafkaError, TopicPartition
        import fcntl
        cfg=self.cfg; cc,pc=cfg.clients(); cfg.state.mkdir(parents=True,exist_ok=True)
        lock=open(cfg.state/'instance.lock','a+')
        try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError: lock.close(); raise RuntimeError('Another S2 is using this state volume')
        store=None; consumer=None; producer=None
        try:
            store=DurableStore(cfg.state,cfg,self.catalog); store.bootstrap(self.rules)
            consumer=Consumer(cc); producer=Producer(pc)
            md=consumer.list_topics(timeout=10)
            missing=[t for t in (*cfg.topics,*cfg.outputs.values()) if t not in md.topics or md.topics[t].error is not None]
            if missing: raise RuntimeError('Required official Kafka topics missing or inaccessible: '+', '.join(missing))
            def on_assign(c,partitions): LOG.info('ASSIGN %s',partitions)
            def on_revoke(c,partitions): LOG.warning('REVOKE %s',partitions)
            consumer.subscribe(list(cfg.topics),on_assign=on_assign,on_revoke=on_revoke)
            LOG.info('S2_READY broker=%s group=%s reset=%s wait_ms=%s rules=%s',cfg.broker,cfg.group,cfg.reset,cfg.wait_ms,store.summary()['rules'])
            if not store.engine.state['rules']: LOG.warning('NO_OPERATIONAL_RULES: entities will be published; send official RULES from A3/A5/A8 before simulation')
            def stop(*_): self.running=False
            signal.signal(signal.SIGTERM,stop); signal.signal(signal.SIGINT,stop)
            last_stats=0; last_process=0; last_commit=0; pending_commits={}
            while self.running:
                rows=[]; offsets={}
                # Collect a bounded batch, preserving per-partition order.
                for msg in consumer.consume(num_messages=cfg.batch,timeout=cfg.poll):
                    if msg.error():
                        if msg.error().code()==KafkaError._PARTITION_EOF: continue
                        if msg.error().fatal(): raise RuntimeError(str(msg.error()))
                        LOG.warning('KAFKA_CONSUMER_ERROR %s',msg.error()); continue
                    tp=(msg.topic(),msg.partition()); rows.append((*tp,msg.offset(),msg.value())); offsets[tp]=msg.offset()+1
                if rows:
                    store.ingest(rows); pending_commits.update(offsets)
                if pending_commits and time.monotonic()-last_commit>=1.0:
                    # Commit only after the durable inbox/quarantine transaction.
                    # If the broker rejects the commit, re-consumption is deduped.
                    result=consumer.commit(offsets=[TopicPartition(t,p,o) for (t,p),o in pending_commits.items()],asynchronous=False)
                    if result and any(x.error for x in result): raise RuntimeError('Commit failed: '+str(result))
                    pending_commits.clear(); last_commit=time.monotonic()
                if time.monotonic()-last_process>=0.25:
                    store.process_ready(); last_process=time.monotonic()
                self.drain(store,producer)
                if time.monotonic()-last_stats>=5:
                    lag={}
                    for tp in consumer.assignment():
                        try:
                            _,high=consumer.get_watermark_offsets(tp,timeout=1,cached=True); pos=consumer.position([tp])[0].offset
                            if high>=0 and pos>=0: lag[f'{tp.topic}:{tp.partition}']=max(0,high-pos)
                        except Exception: pass
                    LOG.info('S2_STATS %s',dump({**store.summary(),'lag_estimate':lag})); last_stats=time.monotonic()
            LOG.info('S2 stopping; buffered records remain durable')
            if pending_commits:
                assigned={(tp.topic,tp.partition) for tp in consumer.assignment()}
                commit=[TopicPartition(t,p,o) for (t,p),o in pending_commits.items() if (t,p) in assigned]
                if commit: consumer.commit(offsets=commit,asynchronous=False)
            # Do not force incomplete frames closed at shutdown; next start restores them.
            self.drain(store,producer)
        finally:
            if consumer: consumer.close()
            if store: store.close()
            lock.close()
    def drain(self,store,producer):
        batch=store.pending_outputs()
        if not batch: return
        ok=[]; errors=[]
        for i,m in batch:
            topic=self.cfg.outputs[m['schema']]; k=m.get('session_id') or m.get('correlation_id') or m['message_id']
            def ack(error,msg,ident=i):
                if error is None: ok.append(ident)
                else: errors.append(str(error))
            while True:
                try:
                    producer.produce(topic,key=k.encode(),value=dump(m).encode(),on_delivery=ack); break
                except BufferError: producer.poll(0.1)
        pending=producer.flush(30)
        # Preserve whole-batch order on partial failure. Stable message IDs
        # allow downstream deduplication if previously delivered rows replay.
        if pending or errors or len(ok)!=len(batch): raise RuntimeError(f'OUTBOX_DELIVERY_FAILED pending={pending} errors={errors}; retained for restart')
        store.delivered(ok)
        LOG.debug('OUTBOX_DELIVERED %d',len(ok))
    executar=run

def executar_kafka(settings=None,catalog=None,rules=None): AdaptadorKafkaS2(settings,catalog,rules).run()

"""Separate Kafka properties from application settings."""
import os
from pathlib import Path
from .contracts import INPUT_TOPICS, OUTPUT_TOPICS, ARTIFACT, REPLAY

def env(k, default):
    return os.getenv('S2_KAFKA_'+k, os.getenv('KAFKA_'+k, str(default)))

class Settings:
    def __init__(self):
        self.broker=env('BOOTSTRAP_SERVERS','')
        self.group=env('GROUP_ID','ods-s2-consumer')
        self.reset=env('AUTO_OFFSET_RESET','latest')
        self.wait_ms=int(env('FRAME_WAIT_MS',1000))
        self.grace_ms=int(os.getenv('S2_PENDING_GRACE_MS','15000'))
        self.batch=int(env('BATCH_MAX_MESSAGES',500))
        self.poll=float(env('POLL_TIMEOUT_SECONDS',0.05))
        self.ttl=int(os.getenv('S2_ENTITY_TTL_MS','5000'))
        self.fusion_ms=int(os.getenv('S2_FUSION_MS','100'))
        self.fusion_m=float(os.getenv('S2_FUSION_DISTANCE_M','2'))
        self.registry_urls=tuple(x.strip() for x in os.getenv('S2_REGISTRY_URLS','').split(',') if x.strip())
        self.registry_dir=os.getenv('S2_REGISTRY_DIR') or None
        self.strict_zones=os.getenv('S2_STRICT_ZONES','0')=='1'
        self.state=Path(os.getenv('S2_STATE_DIR','data/state'))
        self.topics=tuple(x.strip() for x in env('INPUT_TOPICS',','.join(INPUT_TOPICS)).split(',') if x.strip())
        if set(self.topics)==set(INPUT_TOPICS)-{ARTIFACT,REPLAY}: self.topics=INPUT_TOPICS # upgrade prior official list
        self.outputs=dict(zip(OUTPUT_TOPICS,(env('TOPIC_S2_ENTITY',OUTPUT_TOPICS[0]),env('TOPIC_S2_EVENT',OUTPUT_TOPICS[1]),env('TOPIC_S2_RULES_REPLY',OUTPUT_TOPICS[2]))))
        if self.wait_ms<0 or self.grace_ms<=self.wait_ms or not 1<=self.batch<=10000 or self.poll<=0 or self.ttl<=0 or self.fusion_ms<0 or self.fusion_m<0: raise ValueError('Invalid S2 timing/batch settings')
        if self.reset not in ('latest','earliest','error'): raise ValueError('Invalid Kafka offset reset')
        if set(self.topics)!=set(INPUT_TOPICS) or any(k!=v for k,v in self.outputs.items()): raise ValueError('This production build requires official 6c topics; no experimental topics')
    def clients(self):
        if not self.broker: raise ValueError('Configure KAFKA_BOOTSTRAP_SERVERS explicitly')
        common={'bootstrap.servers':self.broker,'client.id':'ods-s2-6c','socket.timeout.ms':10000}
        # Only explicitly supported transport properties are forwarded.
        for key in ('security.protocol','sasl.mechanism','sasl.username','sasl.password','ssl.ca.location','ssl.certificate.location','ssl.key.location','ssl.key.password','ssl.endpoint.identification.algorithm'):
            value=env(key.upper().replace('.','_'),'')
            if value: common[key]=value
        consumer={**common,'group.id':self.group,'auto.offset.reset':self.reset,'enable.auto.commit':False,'enable.auto.offset.store':False,'allow.auto.create.topics':False,'max.poll.interval.ms':300000}
        producer={**common,'enable.idempotence':True,'acks':'all','linger.ms':5,'message.timeout.ms':30000,'allow.auto.create.topics':False}
        return consumer,producer

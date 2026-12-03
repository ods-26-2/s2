"""ODS 6c: public contracts; no private dependency on A3 or S1."""
from datetime import datetime, timezone
from uuid import UUID, uuid5, NAMESPACE_URL
from math import isfinite
import json
import re

RULE_CMD = 'ods.s2.rules.command'
RULE_REPLY = 'ods.s2.rules.reply'
ENTITY = 'ods.s2.entity'
EVENT = 'ods.s2.event'
I2 = 'ods.i2.tracks'
S1 = 'ods.s1.position'
I9 = 'ods.i9.ppe_compliance'
TRANS = 'ods.s1.zone_transition'
OCC = 'ods.s1.zone_occupancy'
SESSION = 'ods.session.started'
REPLAY = 'ods.p6.replay.state'
ARTIFACT = 'ods.artifact.published'
ARTIFACT_KINDS = {'PPE_CATALOG','RULES','ZONES'}
FRAME_SCHEMAS = {I2, S1, I9}
INPUT_TOPICS = (I2, S1, I9, TRANS, OCC, SESSION, RULE_CMD, REPLAY, ARTIFACT)
OUTPUT_TOPICS = (ENTITY, EVENT, RULE_REPLY)
OWNERS = {'A3', 'A5', 'A8'}
EVENT_TYPES = {'ZONE_ENTER','ZONE_EXIT','DWELL_EXCEEDED','OCCUPANCY_ABOVE','OCCUPANCY_BELOW','PPE_NON_COMPLIANT','OBJECT_STATIONARY','CROSS_CAMERA_MATCH'}
THRESHOLDS = {'DWELL_EXCEEDED','OCCUPANCY_ABOVE','OCCUPANCY_BELOW','OBJECT_STATIONARY'}

class Invalid(ValueError):
    def __init__(self, message, code='INVALID_RULE'):
        super().__init__(message)
        self.code = code

def require(condition, message):
    if not condition:
        raise Invalid(message)

def text(v):
    return isinstance(v, str) and bool(v.strip())

def integer(v):
    return type(v) is int and v >= 0

def number(v):
    return type(v) in (float, int) and isfinite(v)

def confidence(v):
    return number(v) and 0 <= v <= 1

def strings(v):
    return isinstance(v, list) and all(text(x) for x in v)

def pair(v):
    return isinstance(v, list) and len(v) == 2 and all(number(x) for x in v)

def uid(v):
    try:
        UUID(v)
        return True
    except (ValueError, TypeError, AttributeError):
        return False

def millis(v):
    require(text(v), 'Expected timezone-aware ISO timestamp')
    try:
        d = datetime.fromisoformat(v.replace('Z', '+00:00'))
        require(d.tzinfo is not None, 'Timestamp without timezone')
        return int(d.timestamp()*1000)
    except (ValueError, OverflowError, OSError) as e:
        raise Invalid(f'Invalid timestamp: {v!r}') from e

def iso(ms):
    return datetime.fromtimestamp(ms/1000, timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')

def now():
    return datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')

def dump(v):
    return json.dumps(v, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)

def stable(*parts):
    return str(uuid5(NAMESPACE_URL, 'ods-s2-6c:'+dump(parts)))

def validate_rules(p):
    require(isinstance(p,dict) and text(p.get('artifact_version')) and isinstance(p.get('rules'),list), 'RULES requires artifact_version and rules array')
    ids=set()
    for r in p['rules']:
        require(isinstance(r,dict), 'Rule must be object')
        rid=r.get('rule_id'); typ=r.get('event_type')
        require(text(rid) and rid not in ids,'Invalid or duplicate rule_id')
        ids.add(rid)
        if not isinstance(typ,str) or typ not in EVENT_TYPES:
            raise Invalid(f'Unknown event_type: {typ!r}', 'UNKNOWN_EVENT_TYPE')
        require(confidence(r.get('min_confidence')) and confidence(r.get('uncertain_below')) and r['min_confidence']<=r['uncertain_below'],f'Invalid confidence limits: {rid}')
        require(integer(r.get('min_duration_ms')) and integer(r.get('debounce_ms')),f'Invalid temporal limits: {rid}')
        if typ in THRESHOLDS or 'threshold' in r:
            require(number(r.get('threshold')) and r['threshold']>=0,f'Invalid threshold: {rid}')
        for field in ('class','zone_id','equipment_item'):
            require(field not in r or r[field] is None or text(r[field]),f'Invalid {field}: {rid}')
    return json.loads(dump({'artifact_version':p['artifact_version'],'rules':p['rules']}))

def validate_catalog(p):
    require(isinstance(p,dict) and isinstance(p.get('items'),list) and isinstance(p.get('required'),list),'Invalid PPE_CATALOG')
    items=set(); required={}
    for i in p['items']:
        require(isinstance(i,dict) and text(i.get('equipment_item')) and text(i.get('name')) and ('body_part' not in i or i['body_part'] in {'HEAD','EYES','EARS','HANDS','FEET','TORSO'}),'Invalid PPE item')
        require(i['equipment_item'] not in items,'Duplicate PPE item'); items.add(i['equipment_item'])
    for r in p['required']:
        require(isinstance(r,dict) and text(r.get('zone_id')) and strings(r.get('items')),'Invalid PPE requirement')
        require(r['zone_id'] not in required and len(r['items'])==len(set(r['items'])) and set(r['items']) <= items,'Unknown PPE item or duplicate zone')
        required[r['zone_id']]=r['items']
    return required

def validate(m, topic=None):
    require(isinstance(m,dict),'Envelope must be object')
    s=m.get('schema'); p=m.get('payload')
    require(s in INPUT_TOPICS and (topic is None or s==topic),'Unknown or mismatched schema/topic')
    require(isinstance(p,dict) and uid(m.get('message_id')) and text(m.get('producer')),'Invalid envelope fields')
    # The deployed P6 emits a minimal session-start announcement without a
    # session_id, sequence or publication timestamp. Accept it only as
    # metadata, never infer a session identity from it.
    if s==SESSION and m['producer']=='P6' and not m.get('session_id'):
        require(m.get('message_type')=='event' and p.get('mode') in ('LIVE','REPLAY') and strings(p.get('sources')),'Invalid minimal P6 session start')
        millis(p.get('started_at')); require('previous_session_id' not in p or uid(p['previous_session_id']),'Invalid previous_session_id'); return m
    require(isinstance(m.get('schema_version'),str) and re.fullmatch(r'1\.\d+',m['schema_version']),'Unsupported schema version')
    millis(m.get('published_at'))
    if s==RULE_CMD:
        require(m.get('message_type')=='command' and m.get('target')=='S2' and m['producer'] in OWNERS,'Invalid RULES command owner/target')
        # Payload semantics validated in the engine, which returns a correlated ERROR.
        return m
    if s==ARTIFACT:
        require(m.get('message_type')=='event','Invalid artifact announcement')
        for k in ('artifact_id','artifact_version','kind','owner','uri','hash_sha256','valid_from','schema_version'): require(text(p.get(k)),f'Invalid descriptor {k}')
        require(re.fullmatch(r'[a-fA-F0-9]{64}',p['hash_sha256']) and p['schema_version'].split('.')[0]=='1','Invalid descriptor hash/version')
        millis(p['valid_from'])
        require(m['producer']==p['owner'],'Artifact owner/producer mismatch')
        return m
    require(m.get('message_type')=='event' and uid(m.get('session_id')) and integer(m.get('sequence')),'Invalid event envelope')
    if s==SESSION:
        if 'captured_at' in m: millis(m['captured_at'])
        require('previous_session_id' not in p or (uid(p['previous_session_id']) and p['previous_session_id']!=m['session_id']),'Invalid previous_session_id')
        if 'started_at' in p: millis(p['started_at'])
        return m
    if s==REPLAY:
        require(m['producer']=='P6' and p.get('state') in ('PLAYING','PAUSED','STOPPED') and text(p.get('recording_id')) and integer(p.get('position_ms')) and integer(p.get('duration_ms')) and number(p.get('speed_factor')) and type(p.get('loop')) is bool,'Invalid replay state')
        millis(m.get('captured_at')); return m
    require(m['producer']==s.split('.')[1].upper() and text(m.get('source_id')) and text(m.get('artifact_version')),'Invalid source/producer/artifact')
    millis(m.get('captured_at'))
    if s in FRAME_SCHEMAS: require(integer(p.get('frame_index')),'Invalid frame_index')
    if s==I2:
        require(isinstance(p.get('tracks'),list),'tracks must be array')
        seen=set()
        for t in p['tracks']:
            require(isinstance(t,dict) and text(t.get('track_id')) and text(t.get('class')),'Invalid track identity')
            require(t['track_id'] not in seen,'Duplicate track_id'); seen.add(t['track_id'])
            require(t.get('state') in ('CONFIRMED','LOST') and type(t.get('predicted')) is bool and confidence(t.get('confidence')),'Invalid track state/confidence')
            if t['state']=='LOST': continue
            require(pair(t.get('point_px')) or (isinstance(t.get('bbox'),list) and len(t['bbox'])==4 and all(number(v) for v in t['bbox']) and t['bbox'][0]<=t['bbox'][2] and t['bbox'][1]<=t['bbox'][3]),'Track needs valid point_px or bbox')
            require(t.get('detection_id') is None or (not t['predicted'] and integer(t['detection_id'])),'Invalid detection_id')
    elif s==S1:
        require(isinstance(p.get('positions'),list),'positions must be array'); seen=set()
        for t in p['positions']:
            require(isinstance(t,dict) and text(t.get('track_id')) and text(t.get('class')) and pair(t.get('point_px')) and strings(t.get('zone_ids')),'Invalid position')
            require(t['track_id'] not in seen,'Duplicate position track_id'); seen.add(t['track_id'])
            require(('position_m' not in t and 'space_id' not in t) or (pair(t.get('position_m')) and text(t.get('space_id'))),'Invalid calibration fields')
    elif s==I9:
        require(integer(p.get('detection_id')) and isinstance(p.get('items'),list) and ('uncertain' not in p or type(p['uncertain']) is bool),'Invalid I9 detection/items')
        for i in p['items']:
            require(isinstance(i,dict) and text(i.get('equipment_item')) and i.get('compliance') in ('CORRECT','INCORRECT','ABSENT','UNCERTAIN') and confidence(i.get('confidence')),'Invalid PPE observation')
    elif s==TRANS:
        require(all(text(p.get(k)) for k in ('track_id','class','zone_id')) and p.get('transition') in ('ENTER','EXIT'),'Invalid transition')
        t=millis(p.get('entered_at')); c=millis(m['captured_at'])
        require(t<=c and (p['transition']!='ENTER' or t==c),'Invalid entered_at')
        if p['transition']=='EXIT': require(integer(p.get('dwell_s')),'Invalid dwell_s')
    elif s==OCC:
        require(text(p.get('zone_id')) and integer(p.get('count')) and strings(p.get('track_ids')) and isinstance(p.get('count_by_class'),dict),'Invalid occupancy')
        require(all(text(k) and integer(v) for k,v in p['count_by_class'].items()),'Invalid count_by_class')
        require('max_occupancy' not in p or integer(p['max_occupancy']),'Invalid max_occupancy')
    return m

def validate_output(m):
    """Independent egress guard for the official S2 contracts, before durable outbox."""
    require(isinstance(m,dict) and m.get('schema') in OUTPUT_TOPICS and m.get('producer')=='S2' and m.get('schema_version')=='1.0' and uid(m.get('message_id')),'Invalid output envelope')
    millis(m.get('published_at')); p=m.get('payload'); require(isinstance(p,dict),'Invalid output payload')
    s=m['schema']
    if s==RULE_REPLY:
        require(m.get('message_type')=='reply' and uid(m.get('correlation_id')),'Invalid reply envelope')
        require(p.get('status') in ('OK','ERROR'),'Invalid reply status')
        if p['status']=='OK': require(strings(p.get('applied_rule_ids')),'Invalid applied_rule_ids')
        else: require(isinstance(p.get('error'),dict) and p['error'].get('code') in ('INVALID_RULE','UNKNOWN_EVENT_TYPE','UNKNOWN_ZONE') and text(p['error'].get('message')),'Invalid reply error')
        return m
    require(m.get('message_type')=='event' and uid(m.get('session_id')) and integer(m.get('sequence')) and text(m.get('source_id')) and text(m.get('artifact_version')),'Invalid output event envelope')
    t=millis(m.get('captured_at'))
    require('correlation_id' not in m or uid(m['correlation_id']),'Invalid output correlation_id')
    if s==ENTITY:
        require(isinstance(p.get('entities'),list),'Invalid entity list'); ids=set()
        for e in p['entities']:
            require(isinstance(e,dict) and text(e.get('entity_id')) and e['entity_id'] not in ids and text(e.get('class')) and strings(e.get('source_ids')) and bool(e['source_ids']) and strings(e.get('zone_ids')),'Invalid entity'); ids.add(e['entity_id'])
            require(isinstance(e.get('track_refs'),list) and bool(e['track_refs']) and all(isinstance(r,dict) and r.get('source_id') in e['source_ids'] and text(r.get('track_id')) for r in e['track_refs']),'Invalid track references')
            require(('position_m' not in e and 'space_id' not in e) or (pair(e.get('position_m')) and text(e.get('space_id'))),'Invalid metric position')
            require('point_px' not in e or pair(e['point_px']),'Invalid pixel position')
            require('ppe' not in e or (isinstance(e['ppe'],list) and all(isinstance(i,dict) and text(i.get('equipment_item')) and i.get('compliance') in ('CORRECT','INCORRECT','ABSENT') and confidence(i.get('confidence')) for i in e['ppe'])),'Invalid entity PPE')
    else:
        require(uid(p.get('event_id')) and p.get('event_type') in EVENT_TYPES and text(p.get('rule_id')) and p.get('status') in ('CONFIRMED','UNCERTAIN') and p.get('phase') in ('STARTED','UPDATED','ENDED') and confidence(p.get('confidence')) and integer(p.get('duration_ms')) and strings(p.get('source_ids')) and bool(p['source_ids']),'Invalid qualified event')
        require(millis(p.get('started_at'))<=t,'Event start after capture')
        for k in ('entity_id','class','zone_id','equipment_item'): require(k not in p or text(p[k]),f'Invalid event {k}')
        require('details' not in p or isinstance(p['details'],dict),'Invalid details')
    return m

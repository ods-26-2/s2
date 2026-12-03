"""Regression tests for cross-component behavior; no production network."""
from test_s2 import (SID, ZONE, BASE, msg, track, i2, position, trans, occ, rule, cmd, events, process, records, MotorGerenciamentoEstadoConcorrente, DurableStore, Settings, tempfile, unittest, uuid4)
from components.S2.contracts import *
from components.S2.artifacts import Registry
import hashlib
from pathlib import Path
from unittest.mock import patch


def artifact(kind, owner, body, version='1', at=BASE, aid=None):
    aid=aid or kind.lower()+'-'+owner.lower(); raw=dump(body).encode()
    return {'message_type':'event','message_id':str(uuid4()),'schema':ARTIFACT,'schema_version':'1.0','producer':owner,'published_at':iso(at),'payload':{'artifact_id':aid,'artifact_version':aid+'-'+version,'kind':kind,'owner':owner,'uri':f'registry://{owner.lower()}/{aid}/{version}','hash_sha256':hashlib.sha256(raw).hexdigest(),'valid_from':iso(at),'schema_version':'1.0'}},raw

def write_artifact(root, m, raw):
    f=Path(root)/m['payload']['uri'].removeprefix('registry://'); f.parent.mkdir(parents=True,exist_ok=True); f.write_bytes(raw)

def ppe(f,t,compliance='ABSENT',src='VER6',detection=0):
    return msg(I9,{'frame_index':f,'detection_id':detection,'items':[{'equipment_item':'luva','compliance':compliance,'confidence':.9}],'uncertain':False,'catalog_version':'ppe-a5-1','calibrated':False,'bbox':[1,1,5,5]},t,src)

def replay(state,t=500,session=SID):
    return msg(REPLAY,{'recording_id':'rec','state':state,'position_ms':t,'duration_ms':1000,'speed_factor':1.,'loop':False},t,session=session)

class CompatibilityTests(unittest.TestCase):
    def test_a5_catalog_without_body_part(self):
        cat={'items':[{'equipment_item':'luva','name':'Luvas','class_aliases':['luva']}],'required':[{'zone_id':ZONE,'items':['luva']}]}
        with tempfile.TemporaryDirectory() as d:
            a,raw=artifact('PPE_CATALOG','A5',cat); write_artifact(d,a,raw)
            e=MotorGerenciamentoEstadoConcorrente(registry=Registry(directory=d))
            out=process(e,[a,cmd([rule('PPE_NON_COMPLIANT',cls=None)],'rules-a5-1','A5'),i2(0,100),position(0,100),ppe(0,100)],wall=BASE+1000)
            self.assertEqual(len(events(out,phase='STARTED')),1); self.assertEqual(e.state['catalog'][ZONE],['luva'])
    def test_registry_sha_retry_and_persist(self):
        cat={'items':[{'equipment_item':'luva','name':'Luvas'}],'required':[{'zone_id':ZONE,'items':['luva']}]}
        with tempfile.TemporaryDirectory() as d:
            cfg=Settings(); cfg.registry_dir=d; a,raw=artifact('PPE_CATALOG','A5',cat); write_artifact(d,a,b'{}')
            s=DurableStore(Path(d)/'state',cfg); s.ingest(records([a]),BASE); s.process_ready(BASE); self.assertIsNone(s.engine.catalog); self.assertTrue(s.engine.state['artifact_pending']); s.close()
            write_artifact(d,a,raw); s=DurableStore(Path(d)/'state',cfg); s.process_ready(BASE+2001); self.assertEqual(s.engine.catalog[ZONE],['luva']); self.assertFalse(s.engine.state['artifact_pending']); s.close()
            s=DurableStore(Path(d)/'state',cfg); self.assertEqual(s.engine.catalog[ZONE],['luva']); s.close()
    def test_registry_reject_path_escape_and_unapproved_http(self):
        with tempfile.TemporaryDirectory() as d:
            r=Registry(directory=d)
            for uri in ('registry://a5/%2e%2e/secret','http://127.0.0.1/private','registry://../secret','registry://a5/dir%252f..'):
                with self.assertRaises(Invalid): r.load({'uri':uri,'hash_sha256':'0'*64})
    def test_rules_from_registry_then_rpc(self):
        with tempfile.TemporaryDirectory() as d:
            rules={'artifact_version':'rules-a5-1','rules':[rule('PPE_NON_COMPLIANT',equipment_item='luva',cls=None)]}
            a,raw=artifact('RULES','A5',rules,aid='rules-a5'); write_artifact(d,a,raw)
            e=MotorGerenciamentoEstadoConcorrente(registry=Registry(directory=d)); c=cmd(rules['rules'],'rules-a5-1','A5',t=100)
            out=process(e,[a,c],wall=BASE+1000); self.assertEqual(out[-1]['payload']['status'],'OK'); self.assertEqual(e.state['counters']['rules_applied'],1)
    def test_authoritative_zone_validation(self):
        with tempfile.TemporaryDirectory() as d:
            a,raw=artifact('ZONES','A3',{'zones':[{'zone_id':ZONE}]}); write_artifact(d,a,raw)
            e=MotorGerenciamentoEstadoConcorrente(registry=Registry(directory=d),strict_zones=True)
            out=process(e,[a,cmd([rule('ZONE_ENTER')])],wall=BASE+1000); self.assertEqual(out[-1]['payload']['status'],'OK')
            out=process(e,[cmd([rule('ZONE_ENTER',zone='nonexistent')],'rules-a3-2',t=200)],wall=BASE+2000); self.assertEqual(out[-1]['payload']['error']['code'],'UNKNOWN_ZONE'); self.assertEqual(e.state['rules']['A3']['artifact_version'],'rules-a3-1')
    def test_late_ppe_exact_frame_and_duration(self):
        e=MotorGerenciamentoEstadoConcorrente(); process(e,[cmd([rule('PPE_NON_COMPLIANT',zone=ZONE,equipment_item='luva',duration=100)],'rules-a5-1','A5'),i2(0,100),position(0,100),i2(1,200),position(1,200),i2(2,300),position(2,300,zones=[])])
        self.assertFalse(events(process(e,[ppe(0,100)])))
        out=process(e,[ppe(1,200)]); self.assertEqual(len(events(out,phase='STARTED')),1); self.assertEqual(events(out)[0]['captured_at'],iso(BASE+200)); self.assertEqual(e.state['sessions'][SID]['latest_frame']['VER6'],2)
        self.assertFalse(events(process(e,[ppe(0,100,'CORRECT')])))
    def test_late_ppe_wrong_detection_ignored(self):
        e=MotorGerenciamentoEstadoConcorrente(); process(e,[cmd([rule('PPE_NON_COMPLIANT',zone=None,equipment_item='luva')]),i2(0,100),i2(1,200)])
        self.assertFalse(events(process(e,[ppe(0,100,detection=7)])))
    def test_delayed_ppe_in_one_batch_sorted(self):
        e=MotorGerenciamentoEstadoConcorrente(); process(e,[cmd([rule('PPE_NON_COMPLIANT',zone=None,equipment_item='luva',duration=100)]),i2(0,100),i2(1,200),i2(2,300)])
        out=process(e,[ppe(1,200),ppe(0,100)]); self.assertEqual(len(events(out,phase='STARTED')),1)
    def test_session_close_only_explicit_previous(self):
        e=MotorGerenciamentoEstadoConcorrente(grace=1000); process(e,[cmd([rule('ZONE_ENTER')]),i2(0,100),trans(100)],wall=BASE+100)
        other=str(uuid4()); newer=msg(SESSION,{'previous_session_id':SID,'mode':'REPLAY','started_at':iso(BASE),'sources':['VER6'],'reason':'SEEK'},0,session=other)
        process(e,[newer,i2(0,0,session=other)],wall=BASE+200); out=process(e,[],wall=BASE+1200); self.assertEqual(len(events(out,phase='ENDED')),1); self.assertEqual(events(out)[0]['session_id'],SID); self.assertIn(other,e.state['sessions']); self.assertFalse(process(e,[i2(3,400)],wall=BASE+1300))
    def test_pause_does_not_close_stop_does(self):
        e=MotorGerenciamentoEstadoConcorrente(grace=1000); process(e,[cmd([rule('ZONE_ENTER')]),i2(0,100),trans(100)],wall=BASE+100)
        process(e,[replay('PAUSED')],wall=BASE+500); self.assertFalse(events(process(e,[],wall=BASE+2000))); self.assertIn(SID,e.state['sessions'])
        process(e,[replay('STOPPED',600)],wall=BASE+2100); out=process(e,[],wall=BASE+3100); self.assertEqual(len(events(out,phase='ENDED')),1)
    def test_cross_camera_lost_closes(self):
        e=MotorGerenciamentoEstadoConcorrente(); process(e,[cmd([rule('CROSS_CAMERA_MATCH',zone=None)]),i2(0,100,src='a'),position(0,100,src='a',metric=[1,2]),i2(0,110,src='b'),position(0,110,src='b',metric=[1.1,2])]); out=process(e,[i2(1,200,src='a'),position(1,200,src='a',metric=[1,2]),i2(1,210,[track(state='LOST')],src='b')]); self.assertEqual(len(events(out,phase='ENDED')),1)
    def test_rpc_repeat_rebuilt_envelope(self):
        e=MotorGerenciamentoEstadoConcorrente(); c=cmd([rule('ZONE_ENTER')]); first=process(e,[c])[0]; second=process(e,[{**c,'published_at':iso(BASE+500)}])[0]; self.assertEqual(first,second); self.assertEqual(e.state['counters']['rules_applied'],1)
    def test_output_guard(self):
        e=MotorGerenciamentoEstadoConcorrente(); m=process(e,[i2(0,100)])[0]; validate_output(m); m['payload']['entities'][0].pop('track_refs'); self.assertRaises(Invalid,validate_output,m)
    def test_replay_and_artifact_topics_are_official(self):
        self.assertIn(REPLAY,Settings().topics); self.assertIn(ARTIFACT,Settings().topics)

    def test_p6_real_minimal_session_envelope(self):
        e=MotorGerenciamentoEstadoConcorrente(); m={'schema':SESSION,'message_id':str(uuid4()),'message_type':'event','producer':'P6','payload':{'mode':'REPLAY','started_at':iso(BASE),'sources':['cam0'],'recording_id':'rec','reason':'START'}}
        self.assertFalse(process(e,[m])); self.assertFalse(e.state['sessions']); self.assertEqual(e.state['counters']['session_start_without_id'],1)
    def test_b1_entity_enum_does_not_export_uncertain_item(self):
        e=MotorGerenciamentoEstadoConcorrente(); out=process(e,[i2(0,100),ppe(0,100,'UNCERTAIN')]); self.assertNotIn('ppe',out[0]['payload']['entities'][0]); validate_output(out[0])

    def test_b1_json_schemas_all_output_profiles(self):
        from jsonschema import Draft202012Validator, FormatChecker
        validators={}
        for path in (Path(__file__).parent/'fixtures/b1').glob('*.schema.json'):
            schema=json.loads(path.read_text()); Draft202012Validator.check_schema(schema)
            validators[schema['properties']['schema']['const']]=Draft202012Validator(schema,format_checker=FormatChecker())
        rules=[rule('ZONE_ENTER'),rule('ZONE_EXIT'),rule('DWELL_EXCEEDED',threshold=.1),rule('OCCUPANCY_ABOVE',threshold=3),rule('OCCUPANCY_BELOW',threshold=1),rule('PPE_NON_COMPLIANT',equipment_item='luva'),rule('OBJECT_STATIONARY',threshold=1,duration=100),rule('CROSS_CAMERA_MATCH',zone=None)]
        e=MotorGerenciamentoEstadoConcorrente()
        rows=[cmd(rules),cmd([rule('invalid')],'rules-a5-1','A5'),occ(0,1),i2(0,100),position(0,100),ppe(0,100),trans(100),occ(110,4),i2(1,200),position(1,200),ppe(1,200,'CORRECT'),i2(2,400,src='a'),position(2,400,src='a',metric=[1,2]),i2(2,410,src='b'),position(2,410,src='b',metric=[1.1,2]),occ(500,0),trans(600,'EXIT')]
        output=process(e,rows)
        self.assertEqual(set(m['schema'] for m in output),set(validators))
        self.assertEqual({m['payload']['event_type'] for m in output if m['schema']==EVENT},EVENT_TYPES)
        self.assertEqual({m['payload']['status'] for m in output if m['schema']==RULE_REPLY},{'OK','ERROR'})
        for m in output: validators[m['schema']].validate(m)

    def test_session_close_waits_for_durable_inbox(self):
        with tempfile.TemporaryDirectory() as d:
            cfg=Settings(); cfg.wait_ms=100; cfg.grace_ms=1000; s=DurableStore(d,cfg)
            s.ingest(records([cmd([rule('ZONE_ENTER')]),i2(0,100),trans(100)]),BASE); s.process_ready(BASE+100)
            s.ingest(records([replay('STOPPED',500)]),BASE+200); s.process_ready(BASE+300)
            s.ingest(records([i2(1,450),position(1,450)]),BASE+1290); s.process_ready(BASE+1300)
            self.assertIn(SID,s.engine.state['sessions']); s.process_ready(BASE+1390)
            self.assertNotIn(SID,s.engine.state['sessions']); out=[m for _,m in s.pending_outputs()]
            self.assertEqual(len([m for m in out if m['schema']==ENTITY]),2); self.assertEqual(len(events(out,phase='ENDED')),1); s.close()

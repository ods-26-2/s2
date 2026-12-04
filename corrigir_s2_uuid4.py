#!/usr/bin/env python3
"""S2 2.1.0 UUIDv4 patch, based on develop 6c84681. No Kafka or Git writes."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
from uuid import UUID

BASE = '6c84681aa047ad75b1ea7c3b1c17e2a90f5367cd'
HASHES = {
    'components/S2/contracts.py': 'e49e3169808331cc0237cc5d899184b05a665f59',
    'components/S2/motor_estado_concorrente.py': '302c62b4cad3099cb76160658b7dd74114f570ad',
    'components/S2/kafka_adapter.py': '6d3451fabf483bc4004d6c0217383e6ff82bf18f',
    'tests/test_s2.py': '647cd946447d815575e3aa3fc32ce708f99f1ec5',
    'tests/test_compatibility.py': '5002266de07db3803015753ab8c74274f0aac84a',
    'Dockerfile': '81646a7cf6fabce2a4de0d63bb7272bb57f2723d',
}
CONTRACT = 'components/S2/contracts.py'
MOTOR = 'components/S2/motor_estado_concorrente.py'
TEST = 'tests/test_uuid4_contract.py'
CHANGES = {
    CONTRACT: [
        ('from uuid import UUID, uuid5, NAMESPACE_URL', 'from uuid import UUID, uuid4, uuid5, NAMESPACE_URL'),
        ('def millis(v):', '''def uid_v4(v):
    try:
        return isinstance(v, str) and UUID(v).version == 4 and str(UUID(v)) == v.lower()
    except (ValueError, TypeError, AttributeError):
        return False

def new_uuid():
    return str(uuid4())

def millis(v):'''),
        ('def validate_output(m):', 'def validate_output(m, *, new_message=False):'),
        ("    millis(m.get('published_at')); p=m.get('payload'); require(isinstance(p,dict),'Invalid output payload')\n    s=m['schema']", "    millis(m.get('published_at')); p=m.get('payload'); require(isinstance(p,dict),'Invalid output payload')\n    s=m['schema']\n    # Only newly generated IDs are strict; durable legacy replays retain identity.\n    if new_message:\n        require(uid_v4(m['message_id']), 'New message_id must be UUID v4')\n        if s==EVENT and p.get('phase')=='STARTED':\n            require(uid_v4(p.get('event_id')), 'New event_id must be UUID v4')"),
    ],
    MOTOR: [
        ("stable('message',schema,sid,s['seq'],identity or cause)", 'new_uuid()'),
        ("stable('reply',m['message_id'])", 'new_uuid()'),
        ("stable('incident',sid,c['owner'],c['version'],r['rule_id'],c['identity'],c['first'],ctx.get('cause'))", 'new_uuid()'),
        ("stable('entity',sid,g[0]['source'],g[0]['track_id'],g[0]['time'])", 'new_uuid()'),
        ("stable('entity-split',sid,g[0]['source'],g[0]['track_id'],g[0]['time'])", 'new_uuid()'),
        ('self.out.append(validate_output(m)); self.count', 'self.out.append(validate_output(m, new_message=True)); self.count'),
        ('self.out.append(validate_output(reply))', 'self.out.append(validate_output(reply, new_message=True))'),
    ],
}
TEST_SOURCE = '''"""UUID v4 regression; no Kafka connections or publications."""
import json
import re
import unittest
from tempfile import TemporaryDirectory
from uuid import UUID, uuid5, NAMESPACE_URL
from test_s2 import (MotorGerenciamentoEstadoConcorrente, DurableStore, Settings,
                     cmd, rule, i2, position, trans, occ, process, records, events, SID)
from components.S2.contracts import EVENT, ENTITY, RULE_REPLY, validate_output, Invalid, uid_v4

# Same UUID shape checked by S3 envelope.py at d56496a.
S3_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", re.I)

class UUID4Tests(unittest.TestCase):
    def assert_v4(self, value):
        self.assertEqual(UUID(value).version, 4)
        self.assertIsNotNone(S3_UUID.fullmatch(value))

    def test_all_new_outputs_and_entity_identity(self):
        e = MotorGerenciamentoEstadoConcorrente()
        c = cmd([rule('ZONE_ENTER')])
        out = process(e, [c, i2(0,100), position(0,100), trans(100), i2(1,200), trans(300,'EXIT')])
        self.assertEqual({m['schema'] for m in out}, {EVENT, ENTITY, RULE_REPLY})
        self.assertEqual(len({m['message_id'] for m in out}), len(out))
        for m in out:
            self.assert_v4(m['message_id'])
            if m['schema'] == EVENT: self.assert_v4(m['payload']['event_id'])
        ids = [m['payload']['entities'][0]['entity_id'] for m in out if m['schema']==ENTITY]
        self.assertTrue(ids); self.assertEqual(len(set(ids)),1); self.assert_v4(ids[0])
        self.assertEqual(out[0]['correlation_id'], c['message_id'])

    def test_event_lifecycle_across_checkpoint_and_outbox_replay(self):
        with TemporaryDirectory() as d:
            cfg=Settings(); cfg.wait_ms=100
            s=DurableStore(d,cfg)
            try:
                c=cmd([rule('OCCUPANCY_ABOVE',threshold=1)])
                s.ingest(records([c,occ(100,1),occ(200,2)]),1000); s.process_ready(1200)
                before=s.pending_outputs(); self.assertEqual([m['payload']['phase'] for m in events([m for _,m in before])], ['STARTED'])
                s.close(); s=DurableStore(d,cfg)
                self.assertEqual(s.pending_outputs(),before)
                s.ingest(records([occ(300,3),occ(400,0)]),1300); s.process_ready(1500)
                ev=events([m for _,m in s.pending_outputs()])
                self.assertEqual([m['payload']['phase'] for m in ev], ['STARTED','UPDATED','ENDED'])
                self.assertEqual(len({m['payload']['event_id'] for m in ev}),1)
                self.assertEqual(len({m['message_id'] for m in ev}),3)
                for m in ev: self.assert_v4(m['message_id']); self.assert_v4(m['payload']['event_id'])
                s.delivered([i for i,_ in s.pending_outputs()]); s.ingest(records([c]),2000)
                self.assertEqual(s.pending_outputs()[0][1],before[0][1])
            finally: s.close()

    def test_new_guard_preserves_legacy_replay(self):
        e=MotorGerenciamentoEstadoConcorrente(); c=cmd([rule('ZONE_ENTER')]); reply=process(e,[c])[0]
        legacy=str(uuid5(NAMESPACE_URL,'old-message')); reply['message_id']=legacy
        self.assertFalse(uid_v4(legacy))
        self.assertEqual(validate_output(reply)['message_id'],legacy)
        with self.assertRaises(Invalid): validate_output(reply,new_message=True)
        # An old cached response must keep its original message ID on retry.
        cached=e.state['rpc_replies'][c['message_id']]['reply']; cached['message_id']=legacy
        self.assertEqual(process(e,[c])[0]['message_id'],legacy)
        # New request for the same immutable rules gets a fresh v4 response.
        new=cmd([rule('ZONE_ENTER')]); self.assert_v4(process(e,[new])[0]['message_id'])

    def test_legacy_open_event_preserves_id_on_close(self):
        e=MotorGerenciamentoEstadoConcorrente(); process(e,[cmd([rule('OCCUPANCY_ABOVE',threshold=1)]),occ(100,1),occ(200,2)])
        condition=next(c for c in e.state['sessions'][SID]['conditions'].values() if c['event_id'])
        legacy=str(uuid5(NAMESPACE_URL,'old-incident')); condition['event_id']=legacy
        out=events(process(e,[occ(300,0)])); self.assertEqual(out[0]['payload']['phase'],'ENDED')
        self.assertEqual(out[0]['payload']['event_id'],legacy); self.assert_v4(out[0]['message_id'])
'''


def blob_hash(data):
    return hashlib.sha1(f'blob {len(data)}\0'.encode() + data).hexdigest()


def patch_bytes(data, path):
    text = data.decode('utf-8')
    for old, new in CHANGES[path]:
        if text.count(old) != 1:
            raise ValueError(f'Unexpected source at {path}: {old!r}')
        text = text.replace(old, new, 1)
    compile(text, path, 'exec')
    return text.encode('utf-8')


def check_state(db_path):
    if not db_path.is_file():
        raise ValueError(f'Database not found: {db_path}. Confirm the real state volume.')
    def version(s):
        try: return UUID(s).version
        except (ValueError, TypeError, AttributeError): return None
    with sqlite3.connect(db_path.resolve().as_uri()+'?mode=ro', uri=True) as db:
        row = db.execute('SELECT body FROM checkpoint WHERE id=1').fetchone()
        st = json.loads(row[0]) if row else {}
        inbox = db.execute('SELECT count(*) FROM inbox').fetchone()[0]
        outbox = db.execute('SELECT count(*) FROM outbox').fetchone()[0]
        legacy_events = sum(version(c['event_id']) != 4 for s in st.get('sessions',{}).values() for c in s.get('conditions',{}).values() if c.get('event_id'))
        legacy_replies = sum(version(c.get('reply',{}).get('message_id')) != 4 for c in st.get('rpc_replies',{}).values())
    print(json.dumps({'inbox':inbox,'outbox':outbox,'legacy_open_events':legacy_events,'legacy_cached_replies':legacy_replies},indent=2))
    if inbox or outbox or legacy_events:
        raise ValueError('Pending messages or legacy open events. Coordinate with S2 developer before deployment; do not delete or remap them.')
    print('State inspection passed (cached old replies are intentionally preserved).')


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('root', nargs='?', default='.')
    ap.add_argument('--check-state', metavar='SQLITE_PATH')
    ap.add_argument('--check-only', action='store_true')
    args = ap.parse_args()
    root = Path(args.root).resolve()
    if args.check_state:
        check_state(Path(args.check_state)); return
    original = {}; patched = {}
    for path, expected in HASHES.items():
        f = root/path
        if not f.is_file() or f.is_symlink(): raise ValueError(f'Missing or symlinked source: {f}')
        data = f.read_bytes()
        if blob_hash(data) != expected:
            raise ValueError(f'Source differs from develop {BASE}: {path}. No changes applied.')
        if path in CHANGES:
            original[path] = data; patched[path] = patch_bytes(data,path)
    target = root/TEST
    if target.exists() or target.is_symlink(): raise ValueError(f'Test already exists: {target}. No changes applied.')
    compile(TEST_SOURCE,TEST,'exec'); patched[TEST] = TEST_SOURCE.encode()
    print(f'Verified source files against develop {BASE}.')
    if args.check_only: print('Check only; no modifications.'); return
    backup = Path(tempfile.mkdtemp(prefix='s2_uuid4_backup_', dir=root.parent))
    for path,data in original.items():
        dest=backup/path; dest.parent.mkdir(parents=True,exist_ok=True); dest.write_bytes(data)
    written=[]
    try:
        for path,data in patched.items():
            dest=root/path
            if path in original and dest.read_bytes()!=original[path]: raise ValueError(f'Concurrent source modification: {path}')
            if path==TEST and dest.exists(): raise ValueError(f'Concurrent test creation: {path}')
            written.append(path); dest.write_bytes(data)
    except Exception:
        for path in written:
            if path in original: shutil.copyfile(backup/path,root/path)
            else: (root/path).unlink(missing_ok=True)
        raise
    print('Patched: '+', '.join(patched))
    print('Code backup: '+str(backup))
    print('No Kafka, Git, Docker, .env, or SQLite changes. Run the offline build/tests before deployment.')

if __name__ == '__main__':
    try: main()
    except (OSError, ValueError, sqlite3.Error) as exc: raise SystemExit(f'ERROR: {exc}')

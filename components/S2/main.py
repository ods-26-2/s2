"""ODS S2 replacement: offline or explicitly authorized production Kafka."""
import argparse
import json
import logging
from pathlib import Path
from .config import Settings
from .contracts import OWNERS,validate,validate_rules
from .motor_estado_concorrente import MotorGerenciamentoEstadoConcorrente


def read(p): return json.loads(Path(p).read_text(encoding='utf-8'))

def initial_rules(path,owner):
    if path is None: return {}
    data=read(path)
    if isinstance(data,dict) and 'rules' in data:
        if not owner: raise ValueError('Explicit --rules-owner required for a single RULES artifact')
        return {owner:validate_rules(data)}
    if not isinstance(data,dict) or not set(data)<=OWNERS: raise ValueError('Expected mapping owner -> RULES artifact')
    return {o:validate_rules(a) for o,a in data.items()}

class CamadaS2:
    def __init__(self,artefato_regras=None,artefato_ppe_catalog=None,owner='A3'):
        self.motor_estado=MotorGerenciamentoEstadoConcorrente(catalog=artefato_ppe_catalog)
        if artefato_regras is not None: self.motor_estado.install(owner,artefato_regras,startup=True)
    def validar_mensagem_entrada(self,m): return validate(m)
    def processar_mensagens(self,ms): return self.motor_estado.processar_mensagens(ms)
    processar_eventos=processar_mensagens

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kafka',action='store_true'); parser.add_argument('--input','-i',type=Path); parser.add_argument('--output','-o',type=Path,default=Path('data/output_s2/saida_s2.json'))
    parser.add_argument('--rules','-r',type=Path); parser.add_argument('--rules-owner',choices=sorted(OWNERS)); parser.add_argument('--ppe-catalog',type=Path); parser.add_argument('--status',action='store_true')
    args=parser.parse_args(); logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(name)s %(message)s')
    cfg=Settings(); catalog=read(args.ppe_catalog) if args.ppe_catalog else read('data/ppe_catalog.json') if Path('data/ppe_catalog.json').is_file() else None
    rulefile=args.rules or (Path('data/rules_by_app.json') if Path('data/rules_by_app.json').is_file() else None)
    if rulefile is None and Path('data/regras_s2.json').is_file():
        if args.rules_owner: rulefile=Path('data/regras_s2.json')
        elif args.kafka: raise ValueError('Legacy data/regras_s2.json exists: explicitly migrate to rules_by_app.json or use --rules-owner')
    rules=initial_rules(rulefile,args.rules_owner)
    if args.status:
        import sqlite3
        db=sqlite3.connect(f'file:{cfg.state.absolute()}/s2.sqlite3?mode=ro',uri=True)
        row=db.execute('SELECT body FROM checkpoint WHERE id=1').fetchone(); state=json.loads(row[0]) if row else {}
        print(json.dumps({'rules':state.get('rules',{}),'counters':state.get('counters',{}),'artifacts':state.get('artifacts',{}),'artifact_pending':state.get('artifact_pending',{}),'closed_sessions':len(state.get('closed_sessions',{})),'pending_session_closures':state.get('closures',{}),'inbox':db.execute('SELECT count(*) FROM inbox').fetchone()[0],'outbox':db.execute('SELECT count(*) FROM outbox').fetchone()[0],'quarantine':db.execute('SELECT count(*) FROM quarantine').fetchone()[0]},ensure_ascii=False,indent=2)); db.close(); return 0
    if args.kafka:
        import os
        if os.getenv('S2_ENABLE_PRODUCTION')!='1': raise RuntimeError('Production disabled: set S2_ENABLE_PRODUCTION=1 only after the old S2 is stopped')
        from .kafka_adapter import executar_kafka
        executar_kafka(cfg,catalog,rules); return 0
    if not args.input: parser.error('Offline mode requires --input; no implicit live or demo mode')
    engine=MotorGerenciamentoEstadoConcorrente(catalog=catalog,ttl=cfg.ttl,grace=cfg.grace_ms,fusion_ms=cfg.fusion_ms,fusion_m=cfg.fusion_m)
    for owner,artifact in rules.items(): engine.install(owner,artifact,startup=True)
    data=read(args.input); messages=data if isinstance(data,list) else data.get('messages')
    if not isinstance(messages,list): raise ValueError('Input must be an array of 6c envelopes or {messages:[...]}')
    # Offline batch uses real event time; no Kafka import or network access.
    output=engine.processar_mensagens(messages); args.output.parent.mkdir(parents=True,exist_ok=True); args.output.write_text(json.dumps(output,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'input':len(messages),'output':len(output),'counters':engine.state['counters']},ensure_ascii=False)); return 0

if __name__=='__main__': raise SystemExit(main())

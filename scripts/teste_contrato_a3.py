#!/usr/bin/env python3
"""Offline smoke test against the actual unmodified A3 checkout (path argument).
No Kafka client is opened. Uses A3's RULES builder and A3's decision evaluator.
"""
import sys
from pathlib import Path
import tempfile
import os
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tests'))
from test_s2 import *

def main():
    if len(sys.argv)!=2: raise SystemExit('Usage: python scripts/teste_contrato_a3.py /path/to/safety_app')
    path=Path(sys.argv[1]).resolve()
    if not (path/'services'/'qualification_rules.py').is_file(): raise SystemExit('Expected A3 safety_app directory')
    sys.path.insert(0,str(path))
    from services.qualification_rules import generated_zone_rules, build_s2_rules_command
    from services.decision_matrix import evaluate_event
    from services.risk_policy import default_policy, validate_policy
    from services.kafka_engine import A3KafkaEngine
    with tempfile.TemporaryDirectory() as d:
        for risk,cap,expected in [('PROHIBITED',0,'ZONE_ENTER'),('ATTENTION',3,'OCCUPANCY_ABOVE')]:
            config={'risk_level':risk,'max_people':cap,'dwell_seconds':0,'person_class':'pessoa'}
            zones=[{'zone_id':ZONE,'monitoring':config}]
            rows=generated_zone_rules(zones); command=build_s2_rules_command(rows,'rules-a3-1')
            engine=MotorGerenciamentoEstadoConcorrente(); output=process(engine,[command,i2(0,100),position(0,100),trans(100),occ(100,1),i2(1,200),position(1,200),occ(200,4)])
            replies=[m for m in output if m['schema']==RULE_REPLY]; assert replies[0]['correlation_id']==command['message_id']; assert replies[0]['payload']['status']=='OK'; assert set(replies[0]['payload']['applied_rule_ids'])=={r['rule_id'] for r in rows}
            policy=default_policy(); policy['zones'][ZONE]={'risk_level':risk,'monitoring':config}; policy=validate_policy(policy)
            a3=A3KafkaEngine(brokers='',publish_alerts=False,history_path=Path(d)/f'{risk}.json',policy_provider=lambda:policy)
            passed=False
            for m in output:
                decision=a3.process_message(m)
                if m['schema']==EVENT and m['payload']['event_type']==expected and m['payload']['phase']=='STARTED':
                    assert decision and decision.grade>0 and decision.action=='ALERT',decision
                    print(f'PASS actual A3: risk={risk} event={expected} grade={decision.grade} action={decision.action}')
                    passed=True
            assert passed
    print('A3_CONTRACT_PASS: real A3 command builder and real A3 operational consumer, network disabled')
if __name__=='__main__': main()

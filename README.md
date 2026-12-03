# S2 — substituição integral para ODS 6c

**Candidato de implantação:** 2026-12-02/03 · versão S2 2.1.0 (revisão de compatibilidade). Não é uma revisão publicada no Git. Código independente do A3, S1, I2, S3, S4 e S5. Esta implementação é nova; não constitui certificação da segurança operacional da instalação.

## 1. Evidências e objetivo

Auditoria fornecida pelo operador: sessão `cd4fd94f-7d82-4f00-a3b1-f33370aa48b3`, fonte `VER6`, 2026-12-03 01:40–02:10 UTC (02/12 22:40–23:10 BRT). Foram consultadas todas as partições no intervalo reportado: 3.037 mensagens I2, 3.037 S1.position, 80 transições (41 ENTER, 39 EXIT), 76 ocupações (0–4), 424 S2.entity, 0 S2.event; 41 rastros de entrada encontrados no I2, 16 nas entidades S2. Nenhum comando/resposta RULES no intervalo. O diagnóstico não comprova se a discrepância se deveu a lag, descarte, falha ou configuração de regras; essas são hipóteses. Não temos os logs internos da antiga VM.

A arquitetura 6c atribui a S2 a consolidação de identidades e qualificação de eventos; a classificação de risco e as decisões de negócio continuam no A3. Não se geram eventos sem regras operacionais. Não se inicia a Jetson, não se gera alertas diretamente, não se publica vídeo, não se alteram ZONES ou código de terceiros.

## 2. Conteúdo e mudanças

| Arquivo | Função |
| --- | --- |
| `components/S2/contracts.py` | Validação de envelopes 6c, RULES, PPE_CATALOG e tipos de evento. |
| `components/S2/motor_estado_concorrente.py` | Estado temporal por sessão, associação I2/S1/I9, oito tipos de evento, isolamento RULES por A3/A5/A8, persistência e debounce. |
| `components/S2/kafka_adapter.py` | Consumidor em lotes, inbox/checkpoint/outbox duráveis SQLite, quarentena, retentativa por reinicialização e logs. |
| `components/S2/config.py` | Configurações internas separadas das propriedades librdkafka; tópicos oficiais fixos. |
| `components/S2/main.py` | CLI offline, status local e modo Kafka protegido. |
| `Dockerfile`, `docker-compose.yml`, `.env.example` | Construção e implantação de uma instância. O build executa os testes. |
| `tests/test_s2.py` | Testes offline automatizados; nenhum broker necessário. |
| `scripts/teste_contrato_a3.py` | Integração offline com a versão real do A3 fornecida pelo operador. |
| `TESTES_OFFLINE.txt`, `TESTE_A3_REAL_OFFLINE.txt` | Saídas reais dos testes executados na geração deste pacote. |

As entradas oficiais são `ods.i2.tracks`, `ods.s1.position`, `ods.s1.zone_transition`, `ods.s1.zone_occupancy`, `ods.i9.ppe_compliance`, `ods.session.started`, `ods.s2.rules.command`, `ods.p6.replay.state` e `ods.artifact.published`. As saídas permanecem `ods.s2.entity`, `ods.s2.event` e `ods.s2.rules.reply`. Os envelopes continuam com schema_version 1.0, producer S2, IDs UUID, sessão, timestamp de captura, sequência, versão do artefato, e correlação quando aplicável. Não há tópico de teste, comando experimental ou criação de tópico. Não existe dependência do código do A3 em execução.

### Regras e estado

- Os comandos RULES são identificados pelo `producer` autorizado (A3, A5, A8). Cada conjunto é independente, incluindo a versão, condições e debounce; uma substituição encerra as condições da aplicação anterior, sem remover as outras. O reply usa o `message_id` do comando como `correlation_id`.
- A mesma versão com conteúdo diferente é rejeitada. Uma versão já substituída não é reativada por replay. O comando deve incluir os campos obrigatórios do manual, inclusive `min_duration_ms` e `debounce_ms`. A versão de regras aparece em `ods.s2.event`; a versão `s2-fusion-2.0` em `ods.s2.entity` é apenas a versão de fusão.
- RULES são persistidas no checkpoint SQLite e recuperadas no reinício. Não há fallback para regras de demonstração. Um S2 sem RULES ainda publica entidades e registra `NO_OPERATIONAL_RULES`. Instale as regras reais antes da simulação. A existência de uma matriz salva no A3 não instala RULES no S2.
- Um conjunto inicial pode ser colocado em `data/rules_by_app.json`, no formato `{ "A3": {"artifact_version":"...", "rules":[...]}, "A5": {...}, "A8": {...} }`, usando apenas artefatos reais aprovados. Não inclua valores inventados. O arquivo `data/regras_s2.json` da versão antiga exige `--rules-owner` explícito ou migração para esse formato, pois não é seguro adivinhar o proprietário. O estado persistido atual prevalece sobre o arquivo de inicialização.
- S2 recebe descritores ZONES para verificação de referências de RULES, mas não realiza o processamento geométrico do S1. Por padrão, zona ainda não verificada gera `RULES_ZONE_UNVERIFIED` sem impedir regra legítima (o registro pode estar inacessível ou ainda não anunciado). Com `S2_STRICT_ZONES=1`, rejeita referências não presentes nos descritores carregados com `UNKNOWN_ZONE`. Ative apenas após assegurar que o registro de todas as zonas por aplicação está disponível; não adivinhe zonas pelo prefixo. A correspondência de `class` e `zone_id` continua exata.

### Processamento, ordenação e entregas

- Agrupamento por `(session_id, source_id, frame_index)`; 1.000 ms de espera a partir de I2 e 15.000 ms de tolerância para observações órfãs. Uma mensagem S1 isolada não fecha o quadro I2. Um I2 atrasado é processado sem retroceder o estado vivo. O S2 não inventa identidades a partir de S1.
- Transições sem identidade conhecida aguardam até 15 s. Quando I2 chega, preservam a hora original. Eventos não recuperáveis são registrados como `TRANSITION_UNRESOLVED`, sem fabricar eventos. Tombstones de rastros perdidos auxiliam EXIT atrasado. Posições tardias enriquecem o quadro correspondente, sem publicar entidade duplicada. Histórico de I2/S1 por quadro é mantido por TTL + tolerância para associar I9 atrasado sem retroceder o estado vivo; evidências anteriores à última avaliação da mesma regra/entidade/item são contabilizadas e não alteram decisões já publicadas. A janela de 1 s é valor inicial, não medida real da rede.
- Ocupação acima/abaixo utiliza `count_by_class` quando a regra indica classe e `count` total quando não indica. `OCCUPANCY_ABOVE` é estritamente `count > threshold`; primeira amostra estabelece a linha de base. Entrada/saída usam transições reais de S1, não geometria bruta. Permanência usa a duração na zona. O debounce não filtra quadros inteiros.
- Fusão entre câmeras exige posição em metros, mesmo `space_id`, classe, proximidade espacial e janela temporal; nunca funde fontes distintas por pixels. Reidentificação local conservadora só utiliza rastros explicitamente LOST, classe e proximidade, dentro do TTL. I9 é associado a I2 por sessão, fonte, frame e detection_id. Ausência de I9 não equivale a EPI ausente. Catálogo PPE pode ser carregado do registro ou fixado em `data/ppe_catalog.json`. Regras de EPI sem item explícito exigem catálogo vigente, evitando inferir que qualquer item é obrigatório.
- O offset Kafka é confirmado **depois** de gravar a entrada de forma durável no inbox (ou quarentena); o processamento, checkpoint, deduplicação e outbox são gravados atomicamente em SQLite. As mensagens do outbox só são removidas depois de confirmação da entrega pelo broker. A persistência local é, portanto, parte da garantia de entrega. Não apagar `data/state`, não compartilhar o mesmo diretório entre instâncias e não copiar somente o arquivo SQLite enquanto o processo estiver escrevendo. A entrega é pelo menos uma vez; falha entre publicação e remoção do outbox pode repetir os mesmos IDs. Não há exactly-once distribuído.
- A configuração de Kafka é explícita; `S2_KAFKA_FRAME_WAIT_MS`, `S2_KAFKA_BATCH_MAX_MESSAGES` e afins não são enviados ao cliente como propriedades inválidas. Não há criação automática de tópicos. Comandos de instalação e de testes offline não enviam mensagens.


### Revisão de compatibilidade 2.1.0

- **RPC RULES idempotente:** resposta original de sucesso ou erro é guardada junto ao estado e reenviada quando o mesmo comando é recebido novamente. O efeito da regra não é repetido. Colisão de ID com conteúdo diferente é registrada e não aplica a alteração.
- **Registro de artefatos:** `ods.artifact.published` permite recuperar RULES, PPE_CATALOG e metadados ZONES de A3/A5/A8. Valida dono, versão, SHA-256 dos bytes originais, tamanho máximo de 1 MiB e conteúdo. Falha de leitura não substitui a configuração válida; descritores pendentes e tentativas são persistidos. Anúncio do A5 e comando RULES da mesma versão são idempotentes. Modelos e ROUTING não são consumidos pelo S2.
- **P6:** trata `ods.p6.replay.state` STOPPED, PAUSED e PLAYING. `previous_session_id` encerra somente a sessão indicada; não interrompe sessões independentes. O P6 consultado na main envia `ods.session.started` sem session_id/sequence/timestamps de envelope: aceita-se esse anúncio mínimo apenas como metadado (sem inventar UUID nem apagar sessão ativa).
- **B1:** validação de saída antes do outbox, mais suíte independente JSON Schema para as três saídas oficiais. `UNCERTAIN` é status do evento qualificado, não valor permitido no item PPE de `ods.s2.entity`; observações indeterminadas não são transformadas em ausência de EPI.
- **I9:** catálogo publicado pelo A5 aceita a variante real sem `body_part` e com `class_aliases`. Associação histórica utiliza exatamente sessão/fonte/quadro/detection_id; não corrige retroativamente eventos já publicados quando evidência chega fora da ordem causal. Fusão multicâmera fecha condição quando perde efetivamente a segunda fonte.

#### Configuração do registro

Em `.env`, `S2_REGISTRY_URLS` deve conter uma lista separada por vírgulas dos prefixos HTTP(S) reais autorizados, terminados em `/` (por exemplo, o prefixo `/registro/` do A5, e os prefixos do registro ZONES das demais aplicações). Não use endereços fictícios nem allowlist genérica. A recuperação recusa redirecionamentos, proxies, caminhos relativos e hashes divergentes. Se a URI oficial for `registry://<namespace>/<path>`, configure `S2_REGISTRY_DIR=/app/data/registry` e monte os arquivos correspondentes sob `data/registry/<namespace>/<path>` na VM. Não é necessário mudar nenhum tópico Kafka. Sem registro autorizado, as RULES por comando continuam funcionais, mas a recuperação automática fica pendente; o catálogo local real é alternativa. O servidor A5 só disponibiliza a versão vigente, então a recuperação depende de reanúncio dos artefatos atuais. Não há busca automática histórica no broker.

`S2_STRICT_ZONES=0` é deliberado para evitar bloquear A3 quando as zonas já estão no S1, mas o anúncio foi anterior ao novo consumidor. Ative validação estrita apenas quando as referências estiverem completas e verificadas. Consulte `ARTIFACT_LOADED`, `ARTIFACT_RETRY`, `RULES_ACTIVE`, `RULES_ZONE_UNVERIFIED`, `SESSION_CLOSED` e `--status`. A busca de artefatos é limitada a duas tentativas por ciclo, com timeout de três segundos por acesso e backoff de até 60 s; a latência real ainda exige medição.

## 3. Validação local, sem Kafka compartilhado

A partir deste diretório:

```bash
python -m unittest discover -s tests -v
```

Os testes usam a biblioteca padrão e `jsonschema` (validação dos schemas B1); não exigem Kafka nem Docker. Instale `python -m pip install -r requirements.txt` no ambiente de testes, se necessário. Resultado na geração: 54 testes OK (Python 3.13.5). O Dockerfile repete os mesmos testes no build Python 3.12. O cenário de carga é sintético, baseado nos totais da auditoria, não são as 6.230 mensagens reais de VER6.

Para repetir o teste de integração com o A3 real, no ambiente Conda do A3, use o caminho da pasta `safety_app`:

```bash
python scripts/teste_contrato_a3.py /caminho/para/A3_homologacao/safety_app
```

O script chama `generated_zone_rules`, `build_s2_rules_command` e `A3KafkaEngine.process_message` do A3 sem iniciar consumidor Kafka. Sem alertas reais. Foram validados: capacidade zero, entrada → grau 3 ALERT; capacidade três, ocupação quatro → grau 2 ALERT. A palavra ALERT representa a decisão local, não uma publicação no S3.

O modo offline do S2 aceita uma lista de envelopes ou `{ "messages": [...] }`:

```bash
python -m components.S2.main --input data/entrada.json --rules data/rules_by_app.json --output data/saida.json
```

Não há execução implícita de demonstrações. `--kafka` exige autorização explícita em configuração.

## 4. Implantação — uma única instância S2 oficial

**Não execute o S2 novo simultaneamente com o antigo, local ou na nuvem.** Uma instância com o mesmo grupo divide as partições; grupos distintos escrevendo nos tópicos oficiais podem duplicar eventos. O lock local impede dois processos com a mesma base, mas não consegue impedir outra VM. O procedimento de substituição é responsabilidade da equipe autorizada.

1. Extraia o ZIP em um diretório novo da VM do S2. Não sobrescreva o diretório antigo nem altere o Git. Interrompa a simulação Jetson durante o corte, combine a pausa com as demais aplicações e mantenha os arquivos/volumes antigos para rollback.
2. No diretório novo, `cp .env.example .env`. Confira broker, grupo real implantado e autenticação da VM antiga. O valor de exemplo do grupo é `ods-s2-consumer`; **não é confirmação do valor implantado**. Copie somente configurações pertinentes, não credenciais para o Git. Se a VM antiga usava RULES/PPE_CATALOG fixados, migre os artefatos efetivos. Edite `S2_ENABLE_PRODUCTION=1` somente após desligar a instância antiga. É possível preparar a imagem antes do corte:

```bash
docker compose -p ods-s2-substituicao build
```

3. Na pasta do S2 antigo, pare-o: `docker compose stop s2`. Verifique `docker ps` e confirme que não há nenhuma outra instância S2 ativa, em qualquer VM. Para evitar colisão de nome do container antigo, renomeie-o somente depois de confirmar que está parado:

```bash
docker rename ods-s2 ods-s2-backup
```

Use outro nome de backup se esse nome já existir. Preserve a imagem e os volumes. O nome oficial do novo container é `ods-s2`.

4. Na pasta nova, confira o `.env` e inicie uma vez:

```bash
docker compose -p ods-s2-substituicao up -d
docker compose -p ods-s2-substituicao logs --tail=100 s2
```

Procure `S2_READY`, atribuição `ASSIGN`, `RULES_ACTIVE` (quando houver regras) e `S2_STATS`. O preflight recusa tópicos ausentes/inacessíveis; não cria tópicos. A configuração `auto.offset.reset=latest` só vale para partições sem offset confirmado. O grupo existente continua dos offsets confirmados; **não há reset automático dos offsets já existentes**. Se existir backlog, aguarde drenagem e coordene alertas/capturas de sessões antigas com as equipes S3/S4. Se o objetivo for descartar backlog, essa é decisão operacional explícita da equipe; não faça reset indiscriminado de offsets compartilhados.

5. Antes da nova sessão VER6, na página RULES / ROUTING do A3, confirme a versão real, registre e envie `ods.s2.rules.command`. Exija `OK` com todos os `applied_rule_ids` esperados e verifique a versão no `S2_STATS`. A5/A8 precisam também instalar seus conjuntos aprovados se compartilham este S2. Se a base nova não recebeu os conjuntos antigos, não há como reconstruí-los de um resumo de auditoria. Reanuncie os artefatos vigentes de A5 (catálogo e zonas) para que a nova instância os recupere.

6. Confira estado local com:

```bash
docker compose -p ods-s2-substituicao exec s2 python -m components.S2.main --status
```

7. Execute **uma simulação real controlada**, utilizando as zonas já instaladas `zones-a3-4` (ou versão vigente confirmada) e `source_id=VER6`. Confira I2/S1, S2.entity, eventos S2 STARTED/ENDED, decisão A3, e os logs/counters. Para A3, classe `pessoa` e `zone_id=a3-81487c2f86e4-zona_3-1` foram observados na sessão auditada; não são hardcoded no S2. S3/S4 podem agir sobre eventos oficiais, portanto não teste comandos fictícios em produção. Use regras reais aprovadas. A ocupação de 4 pessoas acima de threshold 3 deve produzir evento apenas se a regra estiver ativa e ocorrer o cruzamento.

### Rollback

Se houver erro que impeça a integração, interrompa a simulação e pare o novo serviço, **sem apagar sua pasta de dados**. Preserve logs e a base SQLite; ela pode conter entradas já confirmadas no Kafka e saídas pendentes. `docker compose -p ods-s2-substituicao stop s2` é a parada apropriada. Não execute as duas versões em paralelo. Confirme que inbox/outbox foram drenados antes de trocar a versão. Se houver pendências, não faça rollback cego: o grupo pode ter avançado os offsets para entradas que só existem na base nova. Coordene a recuperação dessas pendências/offsets antes da troca. Após parada segura e renomeação/remoção do container novo, restaure o nome do container antigo, retome o serviço antigo e reinstale as RULES aprovadas caso necessário. Não apague volumes antigos ou novos e não use `down -v`.

## 5. Diagnóstico

`S2_STATS` a cada cinco segundos apresenta entradas por tópico, mensagens inválidas/duplicadas, quadros I2 processados, frames sem S1, transições recuperadas/não resolvidas, saídas pendentes e entregues, regras ativas e estimativa de lag de leitura. Lag de leitura não é atraso fim-a-fim: o inbox/outbox e sua tendência também importam. Quarentena contém tópico/partição/offset e motivo. Traceback em erro interno mantém a entrada pendente, não confirma processamento inexistente. Erros permanentes não são ocultados.

## 6. Limites e riscos de implantação

- A bateria offline incluiu 54 testes próprios e dois cenários com código real do A3. Não foi possível executar a suíte integral da implementação anterior, o Docker, o cliente confluent-kafka nem o broker/Jetson reais no ambiente de geração. Não houve conexão com a infraestrutura de produção. Os resultados não são prova de homologação operacional. Esta versão não é binariamente/API-interna compatível com o motor antigo; preserva contratos externos Kafka e CLI principal.
- Os cenários A5/A8 de EPI/fusão foram testados com fixtures, não com as respectivas aplicações reais. A5 foi revisado em seu código real (catálogo sem body_part, RPC idempotente, registro HTTP com SHA-256); A8 na main consultada documentava o consumidor de placas I7, não foi encontrado consumidor S2 completo. S4 não pôde ser consultado no Git (404); os contratos 6c/B1 orientam a compatibilidade. S3 e S5 foram revisados estaticamente, não executados como serviços reais. Fusão/reidentificação é conservadora, com heurísticas; não promete identidade perfeita. Observações muito atrasadas, conflitos de calibração ou mudanças de identidade podem produzir diferenças frente ao motor antigo. Monitorar latência e validar com dados reais antes de declarar atendimento integral.
- O novo mecanismo usa uma instância ativa e disco durável. `data/state` e `seen`/quarentena crescem com os dados; monitore espaço. Não há replicação de estado entre VMs nem política automática de expurgo de IDs. A equipe deve definir retenção e manutenção de longo prazo. Encerramentos explícitos de sessão (STOPPED de P6 ou previous_session_id) aguardam a tolerância e o inbox durável; PAUSED não encerra. Sem sinal explícito de fim, não é seguro inferir que uma sessão LIVE deixou de existir apenas pelo silêncio do broker.
- Os 424 eventos de entidade históricos e zero eventos qualificados não identificam uma única causa com certeza. A versão aborda as fragilidades verificadas em código, sem garantir corrigir condições externas (ACL, broker, S1, I2, latência, regra ausente, VM). O estado de RULES, latência e backlog da implantação anterior não foram fornecidos.

Nenhum arquivo de A3, S1, I2, B6 ou de outros componentes foi modificado. Nenhum repositório Git foi alterado. Nenhuma mensagem ou comando Kafka foi publicado na elaboração deste pacote.

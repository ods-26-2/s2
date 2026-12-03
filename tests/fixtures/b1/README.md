Transcrição dos três JSON Schemas da main de `ods-26-2/b1`, consultados via GitHub na revisão de 02/12/2026 BRT. Apenas formatação compactada; usados como referências externas de testes, não substituem nem modificam B1.

- `schemas/S2/entityEvent.schema.json`
- `schemas/S2/qualifiedEvent.schema.json`
- `schemas/S2/rulesReply.schema.json`

A validação própria do S2 verifica também os campos de envelope completo da arquitetura 6c que esses schemas não exigem. A biblioteca jsonschema é usada na suíte de testes independente, não no caminho crítico de produção.

## O que muda e por quê

## Como foi verificado

- [ ] `make lint` e `make test`
- [ ] `make tf-validate` e `make tf-test` (se mexeu em `infra/`)
- [ ] `make dag-test` (se mexeu em `dags/`)
- [ ] `make demo` com os números de referência (se mexeu em `jobs/` ou `src/`)

## Impacto

- [ ] Muda o resultado da amostra? Se sim, `scripts/aws/sample_reference.json` foi atualizado e o motivo está acima
- [ ] Cria ou altera recurso, permissão ou custo na AWS? Qual
- [ ] Documentos atualizados (`README.md`, `docs/`), se o comportamento mudou

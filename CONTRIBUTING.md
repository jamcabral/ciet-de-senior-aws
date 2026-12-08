# Como contribuir

O caminho de qualquer mudança, do computador de quem desenvolve até produção.

## 1. Desenvolver e testar na própria máquina

Tudo roda em Docker, com as versões do AWS Glue 6.1. Não é preciso conta AWS.

```
make build        # uma vez
make lint         # checagem estática
make test         # testes unitários e de ponta a ponta
make demo         # os três dias da amostra, se os arquivos do desafio estiverem na máquina
make tf-validate  # Terraform, sem conta
make tf-test      # testes de plano do Terraform, sem conta
make dag-test     # DAG na imagem do Airflow
```

Regras do código:

- Regra de negócio fica em função pura em `src/saldo_contrato/` (DataFrame entra, DataFrame sai), com teste. Os scripts em `jobs/` só montam sessão, parâmetros, leitura e escrita.
- Regra de qualidade nova entra no arquivo DQDL da camada (`src/saldo_contrato/rules/`), com teste; o Terraform registra o mesmo arquivo no AWS Glue Data Quality.
- Tabela ou coluna nova entra no dicionário de dados (`src/saldo_contrato/data_dictionary.py`); há teste que recusa coluna sem descrição.
- Recurso novo na AWS entra pelo Terraform, com teste de plano em `infra/*/tests/`. Nada é criado à mão na conta.
- Mudou o resultado da amostra de propósito? Atualize `scripts/aws/sample_reference.json` no mesmo pull request, dizendo por quê.

## 2. Pull request

- Uma mudança por pull request, a partir de uma branch própria.
- O CI roda lint, testes, Terraform (formatação, validação e testes de plano), a DAG e a análise de segurança (segredos e configuração insegura). Sem CI verde e sem revisão de outra pessoa, não entra na `hml` nem na `main`.
- Toda mudança entra primeiro na branch `hml`. A `main` só recebe o que já está em `hml`.

## 3. Homologação

O merge na branch `hml` implanta em homologação, um commit de cada vez. A esteira entrega código e infraestrutura; ela não executa o pipeline de dados. Quem quer ver a mudança rodando com dados dispara o job alterado em homologação, à mão (`docs/runbook.md`).

Só o que mudou é enviado: o Terraform altera apenas a diferença. Mudar um script troca esse arquivo e atualiza só esse job.

## 4. Produção

O merge de `hml` na `main`, feito por quem é responsável pelo ambiente, implanta em produção. Antes de tocar a conta, a esteira confere que o conteúdo da `main` é idêntico ao da `hml` e que o deploy desse commit em homologação terminou com sucesso. O plano fica no log da execução e é exatamente o que é aplicado.

## Segurança

- Nenhuma chave de acesso no repositório nem no GitHub: a esteira entra nas contas por OIDC.
- Nenhum dado real no repositório. Os arquivos do desafio são confidenciais e ficam fora do controle de versão.
- Permissão nova em role: a menor possível, com o motivo no comentário.

Operação do dia a dia: `docs/runbook.md`. Arquitetura e decisões: `docs/architecture.md`.

# CI/CD: GitHub Actions e Terraform

## Responsabilidade neste projeto

O GitHub Actions testa o código e implanta a infraestrutura. Há uma branch por ambiente: o merge na branch `hml` implanta em homologação; o merge na `main` implanta em produção. O merge é o ato de promover.

A esteira entrega código e infraestrutura. **Não executa o pipeline de dados**: rodar os jobs com dados é ação de quem opera o ambiente. A correção do código é provada no CI, que roda os testes com Spark e Iceberg nas versões do Glue, sem conta AWS.

Toda a infraestrutura é Terraform. **O AWS CloudFormation não é usado**: não há template, pilha, CDK nem SAM no repositório. O que existe em cada conta foi criado por um dos três módulos Terraform abaixo, com duas exceções: a organização e as contas em si, que não estão em código neste repositório, e a tabela de sistema `job_runs` do Glue, ligada por um comando manual, uma vez por conta ([glue-jobs.md](glue-jobs.md)).

## O que está configurado

### Terraform

| Módulo | Onde está | Quem aplica | O que cria |
|---|---|---|---|
| Pipeline | `infra/pipeline/*.tf`, `orchestration.asl.json`, valores em `envs/hml/terraform.tfvars` e `envs/prd/terraform.tfvars` | A esteira | Buckets, chave, databases, jobs, regras de qualidade, roles, máquina de estados, logs, alarmes, painel, regras de evento, tópico, Lake Formation e, com `habilitar_redshift`, o Redshift Serverless de consumo com os esquemas externos |
| Base da conta | `infra/bootstrap/*.tf` | Quem administra a conta, à mão, uma vez por conta | Bucket do estado, provedor OIDC, role de deploy com cinco políticas gerenciadas, limite de permissões, configuração do Lake Formation, orçamento |
| Freio de gasto | `infra/cost-guardrail/*.tf` | Quem administra a conta de gerenciamento, à mão | SCP, orçamentos com ação e role. Não aplicado |

| Item | Onde está | Detalhe |
|---|---|---|
| Versões | `versions.tf` de cada módulo | Terraform 1.11 ou mais novo; provedor `hashicorp/aws ~> 5.80`; no pipeline, também `hashicorp/archive ~> 2.6` |
| Estado remoto | `infra/pipeline/versions.tf` (backend `s3` vazio), `infra/bootstrap/state.tf` | Um bucket por conta, chave `saldo-contrato/<ambiente>/terraform.tfstate`, bloqueio pelo próprio S3 (`use_lockfile`), sem DynamoDB. O estado da base fica em outra chave (`base/<ambiente>/...`), fora do alcance da role de deploy. O do freio é local |
| Etiquetas padrão | `provider "aws"` de cada módulo | `projeto`, `dominio`, `classificacao`, `ambiente`, `gerenciado = terraform` |
| Código dos jobs | `infra/pipeline/jobs.tf` | Scripts e zip do pacote vão ao bucket de artefatos com o hash do conteúdo no nome: mudar um script troca esse arquivo e atualiza só esse job |
| Testes de plano | `infra/pipeline/tests/*.tftest.hcl`, `infra/bootstrap/tests/`, `infra/cost-guardrail/tests/` | `terraform test` com provedor simulado, sem conta: diferenças entre hml e prd (ciclo de vida dos buckets, travas do Redshift de consumo, definição da máquina de estados), validações, governança, segurança e monitoramento, permissões da role de deploy e limite de permissões |
| Interruptores | Variáveis do pipeline | `habilitar_lake_formation`, `tabelas_criadas`, `habilitar_redshift`, `habilitar_macie`, `habilitar_trilha_dados`, `habilitar_guardduty`, `registrar_eventos_spark`, `execucao_diaria` |

### Workflows

| Workflow | Onde está | Quando roda | O que faz |
|---|---|---|---|
| CI | `.github/workflows/ci.yml` | Em todo pull request e, chamado pela esteira, em todo push em `hml` e `main` | Quatro jobs, nenhum toca a AWS |
| Deploy | `.github/workflows/deploy.yml` | Push em `hml` ou `main`; disparo manual (repete a esteira da branch escolhida) | CI, depois plano e `apply` no ambiente da branch |

O que o CI roda:

| Job | Passos |
|---|---|
| `codigo` | `make build` (a mesma imagem usada localmente), `make lint` (ruff), `make test` (pytest com Spark 4.1.3 e Iceberg 1.11.0; a suíte tem 333 testes). Os testes que usam o arquivo real do desafio são pulados |
| `infraestrutura` | `terraform fmt -check -recursive`, `make tf-validate`, `make tf-test` |
| `orquestracao` | `make dag-test`: importação da DAG, ordem das tarefas e parâmetros, na imagem do Airflow |
| `seguranca` | `make segredos` (gitleaks no histórico inteiro; qualquer achado reprova) e `make checkov` (Checkov sobre `infra/`, com 14 verificações em lista de exceção em `.checkov.yaml`, cada uma com o motivo). Na máquina, `make seguranca` roda os dois e `make verificar` roda tudo o que o CI roda |

A esteira de deploy:

1. **CI** dentro da própria esteira. Sem CI verde, nenhum job de deploy começa.
2. **Homologação** (só na branch `hml`): entra na conta por OIDC, `terraform init` com o estado da conta, `plan` com `envs/hml/terraform.tfvars`, `apply` do plano calculado. Um deploy de cada vez.
3. **Produção** (só na `main`): antes de tocar a conta, confere que o conteúdo da `main` é idêntico ao da branch `hml` e que a esteira de `hml` desse commit terminou com sucesso, com o job de homologação concluído. Depois, `plan` (fica no log) e `apply` exatamente desse plano.

Detalhes que importam:

- **Interruptor:** os jobs de deploy só rodam com a variável de repositório `DEPLOY_ATIVO = true`. Sem ela, só o CI roda.
- **Variáveis por ambiente no GitHub** (`hml` e `prd`): `AWS_ROLE_ARN`, `TF_STATE_BUCKET`, `EMAIL_ALERTA`.
- **Permissões do workflow:** `id-token: write` (OIDC), `contents: read`, `actions: read` (a esteira de produção consulta o resultado da de homologação). A role e a confiança estão em [iam-oidc-kms.md](iam-oidc-kms.md).
- **`apply -parallelism=1`:** o Lake Formation recusa inclusões simultâneas ([lake-formation.md](lake-formation.md)).
- **Só o que mudou é enviado.** Sem diferença, o `apply` não faz nada.
- **SQL no deploy.** Com `habilitar_redshift`, o `apply` também executa SQL no Redshift de consumo, pela Data API, com a identidade da role de deploy: cria os esquemas externos `gold` e `controle` e libera o uso deles. O SQL só roda de novo quando o texto dele ou o workgroup muda ([consumo-redshift-athena.md](consumo-redshift-athena.md)).
- **Por que branch por ambiente e não aprovação na esteira:** a aprovação nativa do GitHub por revisores no ambiente não existe em repositório privado fora do plano Enterprise. Com uma branch por ambiente, quem aprova é quem faz o merge.

## Como ver e operar

Antes de cada push, na máquina (tudo em Docker, sem conta):

```bash
make verificar     # tudo o que o CI roda, na mesma ordem: lint, testes, Terraform, DAG, gitleaks e Checkov
```

Os mesmos passos, um a um:

```bash
make lint && make test
make tf-fmt && make tf-validate && make tf-test     # tf-fmt corrige a formatação; o CI só confere
make dag-test
make seguranca                                      # make segredos (gitleaks) e make checkov
```

Acompanhar e repetir a esteira:

```bash
gh run list --workflow deploy.yml --limit 10
gh run view <id da execução> --log
gh workflow run deploy.yml --ref hml      # repete a esteira da branch
```

Ligar ou desligar a esteira:

```bash
gh variable set DEPLOY_ATIVO --body true
gh variable delete DEPLOY_ATIVO
```

Ver o que o Terraform mudaria num ambiente, sem mudar nada (com o perfil da conta):

```bash
cd infra/pipeline
TF="docker run --rm -it -v $PWD/../..:/w -w /w/infra/pipeline -v $HOME/.aws:/root/.aws:ro -e AWS_PROFILE=<perfil> hashicorp/terraform:1.11"
$TF init -backend-config="bucket=saldo-contrato-<ambiente>-tfstate-<conta>" \
  -backend-config="key=saldo-contrato/<ambiente>/terraform.tfstate" \
  -backend-config="region=sa-east-1" -backend-config="use_lockfile=true"
$TF plan -var-file=envs/<ambiente>/terraform.tfvars
```

O volume monta a raiz do repositório porque o módulo lê `jobs/` e `src/` para empacotar o código.

Problemas conhecidos (detalhe em [`../runbook.md`](../runbook.md)):

- **Produção recusou a `main`:** ou o conteúdo difere do da `hml` (levar a mudança para `hml` primeiro), ou o deploy de `hml` desse commit ainda não terminou (esperar e repetir).
- **A `hml` andou depois do merge na `main`:** a conferência compara com a ponta da `hml`; promover a `hml` atual.
- **Merges em sequência em `hml`:** um commit é implantado de cada vez e só um fica em espera; o cancelado vai junto no seguinte.
- **Mudança na base** (`infra/bootstrap`) não chega pela esteira: é reaplicada à mão em cada conta.

O caminho de uma mudança, do computador até produção, está em [`../../CONTRIBUTING.md`](../../CONTRIBUTING.md).

## Situação

| Item | Situação |
|---|---|
| CI | Roda em pull request e dentro da esteira. Suíte com 333 testes; gitleaks e Checkov pelos alvos `make segredos` e `make checkov`, com as exceções em `.checkov.yaml` |
| `make verificar` | Roda na máquina tudo o que o CI roda: lint, testes, formatação, validação e testes de plano do Terraform, DAG, gitleaks e Checkov |
| Esteira ligada | `DEPLOY_ATIVO = true` |
| Deploy em homologação | Executado pela esteira, por OIDC. O que está implantado é a ponta da branch `hml`, que inclui o Redshift de consumo, os esquemas externos criados no deploy e o ciclo de vida novo do landing |
| Deploy em produção | Executado pela esteira em 2026-12-08: 104 recursos. Nenhum job de dados rodou lá |
| Conferência de produção contra homologação | Exercitada: barrou uma promoção feita antes de o deploy de homologação terminar |
| Produção em relação a homologação | **Atrás.** Produção está num commit anterior: sem o Redshift de consumo, sem as roles `consumo-job` e `estatisticas`, sem a regra de evento de qualidade reprovada no job, sem o conjunto de regras de alerta e com a regra antiga do landing (Deep Archive aos 5 anos) |
| Base das contas | Aplicada à mão nas duas. A quinta política da role de deploy (`...-deploy-consumo`) e as correções recentes do limite de permissões (linhagem e estatísticas de coluna) só estão aplicadas em homologação. Como `envs/prd/terraform.tfvars` liga o Redshift, a base de produção tem de ser reaplicada antes da próxima promoção para a `main`: sem a quinta política, a role de deploy não tem permissão para criá-lo. A divisão em um bucket por camada também muda a base das duas contas (a lista de buckets da role de deploy e do limite de permissões): ela tem de ser reaplicada à mão antes do deploy desta versão, com o bucket antigo ainda na lista até a esteira apagá-lo |
| Freio de gasto | Só validado e testado em plano; não aplicado |
| Erros que os testes locais não pegaram | Um commit saiu com Terraform fora do formato (o CI confere a formatação); dois conjuntos de regras num mesmo pedido de avaliação e um analisador DQDL inválido só apareceram no serviço, na conta; um segundo limite de uso com desligamento no mesmo workgroup do Redshift foi recusado pelo serviço em homologação (o serviço aceita um) |
| Roteiro de destruição (`terraform destroy` do pipeline e da base) | Escrito no runbook; **não executado** |
| Proteção das branches `hml` e `main` no GitHub | Recomendada no guia da base. Não foi conferido se está configurada |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

AWS:

- **AWS CloudFormation, CDK e SAM:** não usados. Uma segunda ferramenta de infraestrutura dividiria o estado; tudo é Terraform.
- **AWS CodePipeline, CodeBuild e CodeDeploy:** a esteira é do GitHub Actions, onde está o código.
- **Tabela DynamoDB para o bloqueio do estado:** substituída pelo bloqueio do próprio S3 (`use_lockfile`).

GitHub Actions:

- **Revisores obrigatórios no ambiente:** indisponível no plano usado; trocado pela branch por ambiente.
- **Plano do Terraform comentado no pull request:** hoje o plano só aparece no log da esteira, depois do merge.
- **Execução do pipeline de dados na esteira:** deixada de fora de propósito; o custo cresceria com o volume e com o número de pipelines.
- **CODEOWNERS e ambientes de aprovação por domínio:** caminho quando houver mais times.
- **Detecção agendada de desvio (plano periódico):** avisaria de mudança feita à mão na conta.

Terraform:

- **Um estado por pipeline ou domínio e módulos compartilhados versionados:** hoje há um módulo e um estado por ambiente.
- **Política como código (OPA, Sentinel):** a análise estática é o Checkov.
- **Workers Graviton nos jobs:** o provedor usado ainda recusa esses tipos de worker.

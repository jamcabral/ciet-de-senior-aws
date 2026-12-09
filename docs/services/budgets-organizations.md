# AWS Budgets e AWS Organizations

## Responsabilidade neste projeto

O AWS Organizations separa os ambientes em contas: uma de homologação e uma de produção, numa unidade organizacional própria, mais a conta de gerenciamento, onde nada do pipeline roda. Uma conta por ambiente é o que a AWS recomenda para separar produção de não produção; aqui também simplifica os nomes (os databases `bronze`, `silver`, `gold` e `controle` não levam o ambiente).

O AWS Budgets avisa por e-mail quando o gasto de cada conta se aproxima do limite do mês. Avisa; não bloqueia.

Como a AWS não tem teto rígido de gasto, há ainda um freio escrito: quando o gasto real chega ao limite, o orçamento aplica na conta uma política de controle de serviço (SCP) que nega iniciar gasto novo. Esse módulo está escrito e **não foi aplicado**.

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Organização, unidade organizacional e as duas contas | Fora do Terraform deste repositório | Isolamento por ambiente. O login das pessoas é único, pelo IAM Identity Center, na região `sa-east-1` |
| Orçamento `saldo-contrato-<ambiente>-mensal` | `infra/bootstrap/budget.tf`, variáveis `orcamento_mensal_usd` e `email_orcamento` | Orçamento de custo, mensal, em dólares. E-mail quando o gasto real passa de 80% do limite e quando a previsão do mês passa de 100% |
| Trava de conta (`allowed_account_ids`) | `infra/bootstrap/versions.tf`, `infra/cost-guardrail/versions.tf` | O Terraform recusa aplicar com o perfil de outra conta |
| SCP `saldo-contrato-freio-de-gasto` | `infra/cost-guardrail/spend_brake.tf` | Nega as ações que iniciam gasto. Nasce sem estar anexada a nada |
| Orçamento `saldo-contrato-<ambiente>-freio`, um por conta | `infra/cost-guardrail/spend_brake.tf` | Mede só o gasto daquela conta (filtro `LinkedAccount`) |
| Ação de orçamento, uma por conta | `infra/cost-guardrail/spend_brake.tf` | Aos 100% do gasto real, anexa a SCP à conta, sem esperar aprovação, e avisa por e-mail |
| Role `saldo-contrato-freio-de-gasto` | `infra/cost-guardrail/spend_brake.tf` | Assumida pelo AWS Budgets para anexar e retirar só esta política, só nestas contas |

Os valores (conta, e-mail, limite) são informados na hora da aplicação e não ficam em arquivo versionado. O limite usado na base das duas contas foi US$ 10 por mês.

O que a SCP do freio nega: execuções de job e de qualidade do Glue, sessões interativas, execuções do Step Functions, consultas do Athena, criação de chave KMS, ligar Macie, GuardDuty e trilha, e a criação dos serviços caros mais comuns (EC2, RDS, Redshift e Redshift Serverless, MWAA, EMR, SageMaker, Bedrock, EKS, ECS, OpenSearch, Kinesis). Ler, listar, parar e apagar continuam permitidos: dá para investigar e destruir o ambiente com o freio aplicado.

Limites conhecidos do freio:

- **Atua com atraso.** O orçamento é atualizado até três vezes por dia, com 8 a 12 horas entre atualizações.
- **Impede gasto novo; não apaga o que existe.** Armazenamento, chave e logs continuam cobrando, e um job em execução termina no próprio limite de tempo.
- **Vale para todos na conta,** inclusive administradores e a esteira. Não vale para as roles vinculadas a serviço.
- **Sai sozinho no mês seguinte.** Antes disso, só à mão.
- **No máximo duas contas.** O preço do AWS Budgets inclui dois orçamentos com ação por mês; o módulo recusa mais que isso.
- **Não corta as consultas do Redshift de consumo.** A SCP nega criar workgroup e cluster; consultar um workgroup que já existe não está na lista. Quem limita essas consultas é o próprio workgroup (tempo máximo por consulta e limite mensal de uso).

O que gera custo neste projeto: execuções de job do Glue e avaliações do Glue Data Quality (só enquanto rodam), consultas no Redshift Serverless de consumo, onde ele existe (só enquanto rodam; parado, não cobra computação), o que está guardado no S3, a chave KMS e os logs. Não há nada ligado 24 horas.

O Redshift de consumo tem travas de custo próprias, no Terraform do pipeline e fora do AWS Budgets: 4 RPUs fixos, 750 segundos por consulta e um limite mensal de 8 RPU-hora (US$ 4,78) que desliga as consultas. Ver [consumo-redshift-athena.md](consumo-redshift-athena.md).

## Como ver e operar

Orçamento da conta e quanto já foi gasto:

```bash
aws budgets describe-budgets --account-id <conta> \
  --query 'Budgets[].[BudgetName,BudgetLimit.Amount,CalculatedSpend.ActualSpend.Amount]' --output table --profile <perfil>
```

Gasto por serviço num período:

```bash
aws ce get-cost-and-usage --time-period Start=AAAA-MM-DD,End=AAAA-MM-DD --granularity DAILY \
  --metrics UnblendedCost --group-by Type=DIMENSION,Key=SERVICE --profile <perfil>
```

A fatura atrasa até 24 horas. Para o custo de uma execução na hora, use os DPU-segundos de cada job ([glue-jobs.md](glue-jobs.md)) e a tarifa da região.

Aplicar o freio (na conta de gerenciamento, à mão, uma vez). Pré-requisito: o tipo de política "Service control policies" habilitado na organização.

```bash
cd infra/cost-guardrail
TF="docker run --rm -it -v $PWD:/w -w /w -v $HOME/.aws:/root/.aws:ro -e AWS_PROFILE=<perfil da conta de gerenciamento> hashicorp/terraform:1.11"
$TF init
$TF plan -out freio.tfplan \
  -var conta_gerenciamento_id=<conta de gerenciamento> \
  -var 'contas={hml="<conta de hml>",prd="<conta de prd>"}' \
  -var orcamento_mensal_usd=<valor> -var email=<e-mail>
$TF apply freio.tfplan
```

O estado desse módulo fica local e não é versionado.

Retirar o freio antes do mês seguinte, depois de resolver a causa: console de Billing and Cost Management > Budgets > o orçamento da conta > a ação > reverter. Ou desanexar a política em AWS Organizations > Policies.

Encerrar tudo de uma vez: na conta de gerenciamento, AWS Organizations > AWS accounts > a conta > Close. A conta fica 90 dias suspensa e depois é encerrada.

Parar o gasto sem apagar nada: desligar a esteira (variável `DEPLOY_ATIVO`) e parar execuções em andamento no Glue. Roteiro completo em [`../runbook.md`](../runbook.md), seção "Apagar o ambiente e parar de gastar".

## Situação

| Item | Situação |
|---|---|
| Organização com conta de gerenciamento e as contas de homologação e de produção | Existem. Nada do pipeline roda na conta de gerenciamento |
| Orçamento mensal de cada conta | Aplicado à mão nas duas contas, com a base |
| E-mail de orçamento | Não há registro de nenhum disparo; o gasto medido ficou bem abaixo do limite |
| Gasto medido em homologação (Glue) | Cerca de US$ 1 no dia das primeiras medições, em 2026-12-08 (26 execuções, 2,64 DPU-hora). Teste de 32 milhões de linhas: 10.201 DPU-segundos na primeira execução (2,83 DPU-hora, US$ 0,89 em FLEX) e 5.047 DPU-segundos na repetição, depois da correção de desempenho (US$ 0,44 em FLEX) |
| Gasto medido em homologação (Redshift de consumo) | 960 RPU-segundos até 2026-12-09, 03h UTC: US$ 0,16. Até essa hora, bem abaixo do limite mensal de 8 RPU-hora (28.800 RPU-segundos) |
| Fatura | Em 2026-12-08 ainda mostrava zero, pelo atraso. O total do mês na fatura não foi conferido nesta revisão |
| Produção | Custo só do que está guardado e da chave; nenhum job rodou e não há Redshift |
| Freio de gasto (`infra/cost-guardrail`) | **Escrito e não aplicado.** Validado só por `terraform validate` e por teste de plano, sem conta. A anexação da SCP pelo orçamento nunca foi exercitada |
| Roteiro para apagar a base e encerrar a conta | Escrito; não executado |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Organização em Terraform** (contas, unidades organizacionais): a organização não está em código neste repositório; só o freio está.
- **SCPs de proteção permanentes** (negar regiões fora de `sa-east-1`, negar desligar criptografia ou trilha): a única SCP escrita é a do freio.
- **AWS Cost Anomaly Detection:** avisaria de um salto de gasto sem esperar o orçamento chegar a 80%.
- **Orçamento por serviço ou por etiqueta:** os recursos já levam as etiquetas `projeto` e `ambiente`; o orçamento é da conta inteira.
- **Etiquetas de alocação de custo ativadas e relatório de custo e uso (CUR):** custo por pipeline quando houver mais de um.
- **Trilha da organização e configuração central do GuardDuty e do Macie:** os módulos cuidam de uma conta cada, sem acesso à conta de gerenciamento.
- **Ações de orçamento que aplicam política de IAM ou param instâncias:** só a ação de SCP foi escrita.
- **AWS Control Tower:** criaria e padronizaria as contas; excessivo para duas.

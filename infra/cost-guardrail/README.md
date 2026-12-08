# Freio de gasto das contas (aplicado na conta de gerenciamento)

Aplicado **uma vez, à mão, na conta de gerenciamento da organização**, por quem a administra. É o único Terraform do projeto que roda nela, e não cria nada do pipeline: só o controle de gasto das contas de homologação e de produção.

**Por que existe:** a AWS não tem teto rígido de gasto. O orçamento de cada conta (`infra/bootstrap`) avisa por e-mail; este módulo acrescenta um freio automático.

## O que cria

| Recurso | Para quê |
|---|---|
| Política de controle de serviço (SCP) `saldo-contrato-freio-de-gasto` | Nega iniciar gasto novo: execuções de job e de qualidade do Glue, execuções do Step Functions, consultas do Athena e a criação dos serviços caros mais comuns. Ler, parar e apagar continuam permitidos. Nasce sem estar anexada a nada |
| Orçamento `saldo-contrato-<ambiente>-freio`, um por conta | Mede só o gasto daquela conta, por mês |
| Ação do orçamento, uma por conta | Ao atingir 100% do gasto real, anexa a SCP à conta, sem esperar aprovação, e avisa por e-mail |
| Role `saldo-contrato-freio-de-gasto` | Assumida pelo AWS Budgets para anexar e retirar a política. Só o serviço, só esta política, só estas contas |

Custo: nenhum. SCP e role não são cobradas, e o preço do AWS Budgets inclui dois orçamentos com ação por mês; por isso o módulo recusa mais de duas contas.

## Limites conhecidos

- **Atua com atraso.** O orçamento é atualizado até três vezes por dia, com 8 a 12 horas entre atualizações. O gasto pode passar do limite antes de o freio entrar.
- **Impede gasto novo; não apaga o que existe.** Armazenamento, chaves e logs continuam cobrando até serem destruídos, e um job em execução termina no próprio limite de tempo.
- **Vale para todos na conta**, inclusive administradores e a esteira. Não vale para as roles vinculadas a serviço.
- **Sai sozinho no mês seguinte.** O AWS Budgets retira a política no início do novo período.

## Como aplicar

```bash
cd infra/cost-guardrail
TF="docker run --rm -it -v $PWD:/w -w /w -v $HOME/.aws:/root/.aws:ro -e AWS_PROFILE=<perfil da conta de gerenciamento> hashicorp/terraform:1.11"

$TF init
$TF plan -out freio.tfplan \
  -var conta_gerenciamento_id=<12 dígitos> \
  -var 'contas={hml="<12 dígitos>",prd="<12 dígitos>"}' \
  -var orcamento_mensal_usd=10 \
  -var email=<e-mail>
$TF apply freio.tfplan
```

Pré-requisito: o tipo de política "Service control policies" habilitado na organização (AWS Organizations > Policies).

O estado fica local e não é versionado: são poucos recursos, sem custo, e a conta de gerenciamento não tem bucket de estado do projeto. Guarde o arquivo `terraform.tfstate`; sem ele, os recursos têm de ser importados ou apagados à mão.

## Retirar o freio antes do mês seguinte

Depois de entender e resolver a causa do gasto: no console, em **Billing and Cost Management > Budgets**, abra o orçamento da conta, vá à ação e escolha reverter. A alternativa é desanexar a política da conta em **AWS Organizations > Policies**.

## Remover tudo

`$TF destroy` com as mesmas variáveis. Se a política estiver anexada a alguma conta, retire o freio antes.

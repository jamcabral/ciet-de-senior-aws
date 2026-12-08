# Freio de gasto das contas do projeto.
#
# A AWS não tem teto rígido de gasto. O que existe são as ações de orçamento: quando o gasto real
# da conta chega ao limite, o AWS Budgets aplica uma política de controle de serviço (SCP) na
# conta, a partir da conta de gerenciamento.
# Cost Management User Guide, "Configuring budget actions" ("From the management account, you can
# apply an SCP to another account").
#
# Limites conhecidos:
# - O orçamento é atualizado até três vezes por dia, com 8 a 12 horas entre atualizações
#   ("Budget considerations"): o freio atua com horas de atraso.
# - O freio impede gasto novo; não apaga o que já existe (armazenamento, chaves, logs) nem
#   interrompe um job em execução, que termina no próprio limite de tempo.
# - A SCP vale para todo usuário e role da conta, inclusive administradores e a esteira, mas não
#   para as roles vinculadas a serviço (Organizations User Guide, "Service control policies").
# - O AWS Budgets retira a política no início do mês seguinte; antes disso, só à mão.

data "aws_organizations_organization" "atual" {}

locals {
  organizacao = data.aws_organizations_organization.atual.id
  arn_org     = "arn:aws:organizations::${var.conta_gerenciamento_id}"

  # Ações que iniciam gasto. Primeiro as que o pipeline usa; depois as dos serviços caros mais
  # comuns, para a conta não ser usada para outra coisa depois do limite. Ler, listar e apagar
  # continuam permitidos: dá para investigar e para destruir o ambiente com o freio aplicado.
  acoes_que_iniciam_gasto = [
    # Pipeline: execuções de job, avaliações de qualidade e a máquina de estados.
    "glue:StartJobRun",
    "glue:StartDataQualityRulesetEvaluationRun",
    "glue:StartDataQualityRuleRecommendationRun",
    "glue:StartCrawler",
    "glue:StartWorkflowRun",
    "glue:StartTrigger",
    "glue:CreateSession",
    "glue:CreateDevEndpoint",
    "states:StartExecution",
    "states:StartSyncExecution",
    "athena:StartQueryExecution",
    # Serviços opcionais do pipeline que cobram por uso.
    "kms:CreateKey",
    "macie2:EnableMacie",
    "guardduty:CreateDetector",
    "cloudtrail:CreateTrail",
    # Outros serviços caros.
    "ec2:RunInstances",
    "ec2:StartInstances",
    "ec2:CreateNatGateway",
    "ec2:CreateVpcEndpoint",
    "rds:CreateDBInstance",
    "rds:CreateDBCluster",
    "rds:StartDBInstance",
    "rds:StartDBCluster",
    "redshift:CreateCluster",
    "redshift:ResumeCluster",
    "redshift-serverless:CreateWorkgroup",
    "airflow:CreateEnvironment",
    "elasticmapreduce:RunJobFlow",
    "emr-serverless:CreateApplication",
    "emr-serverless:StartJobRun",
    "sagemaker:Create*",
    "bedrock:InvokeModel*",
    "eks:CreateCluster",
    "ecs:CreateService",
    "ecs:RunTask",
    "es:CreateDomain",
    "kinesis:CreateStream",
  ]
}

# A política existe desde já, mas não fica anexada a nada: quem anexa é a ação do orçamento.
resource "aws_organizations_policy" "freio" {
  name        = "${var.projeto}-freio-de-gasto"
  description = "Nega iniciar gasto novo. Aplicada pelo AWS Budgets quando a conta atinge o limite do mes."
  type        = "SERVICE_CONTROL_POLICY"

  content = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "NegarGastoNovo"
      Effect   = "Deny"
      Action   = local.acoes_que_iniciam_gasto
      Resource = "*"
    }]
  })
}

# Role que o AWS Budgets assume para anexar e retirar a política. Só o serviço, só a partir de um
# orçamento desta conta, e só esta política nestas contas.
resource "aws_iam_role" "freio" {
  name        = "${var.projeto}-freio-de-gasto"
  description = "Assumida pelo AWS Budgets para aplicar a SCP do freio de gasto"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "budgets.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = var.conta_gerenciamento_id }
        ArnLike      = { "aws:SourceArn" = "arn:aws:budgets::${var.conta_gerenciamento_id}:budget/*" }
      }
    }]
  })
}

resource "aws_iam_role_policy" "freio" {
  name = "anexar-a-politica-do-freio"
  role = aws_iam_role.freio.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "AnexarERetirarSoEstaPolitica"
      Effect = "Allow"
      Action = ["organizations:AttachPolicy", "organizations:DetachPolicy"]
      Resource = concat(
        [aws_organizations_policy.freio.arn],
        [for id in values(var.contas) : "${local.arn_org}:account/${local.organizacao}/${id}"],
      )
    }]
  })
}

# Um orçamento por conta, medindo só o gasto daquela conta. O alerta por e-mail aos 80% já existe
# no orçamento da própria conta (infra/bootstrap); este aqui existe para disparar o freio.
resource "aws_budgets_budget" "conta" {
  for_each = var.contas

  name         = "${var.projeto}-${each.key}-freio"
  budget_type  = "COST"
  limit_amount = tostring(var.orcamento_mensal_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "LinkedAccount"
    values = [each.value]
  }
}

resource "aws_budgets_budget_action" "freio" {
  for_each = var.contas

  budget_name        = aws_budgets_budget.conta[each.key].name
  action_type        = "APPLY_SCP_POLICY"
  approval_model     = "AUTOMATIC" # sem esperar ninguém: é para funcionar de madrugada
  notification_type  = "ACTUAL"    # gasto real, não previsão: previsão oscila nos primeiros dias do mês
  execution_role_arn = aws_iam_role.freio.arn

  action_threshold {
    action_threshold_type  = "PERCENTAGE"
    action_threshold_value = 100
  }

  definition {
    scp_action_definition {
      policy_id  = aws_organizations_policy.freio.id
      target_ids = [each.value]
    }
  }

  subscriber {
    address           = var.email
    subscription_type = "EMAIL"
  }
}

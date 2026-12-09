# Consumo por SQL: Amazon Redshift Serverless lendo as tabelas Iceberg do lake, sem copiar dado.
#
# Por que Redshift: é o motor de SQL da AWS que lê Iceberg V3 na região (o Athena ainda não lê).
# Serverless: parado, não cobra computação; cobra RPUs x segundos enquanto uma consulta roda,
# inclusive nas consultas ao lake (Amazon Redshift Management Guide, "Billing for Amazon Redshift
# Serverless"). Não há dado guardado no Redshift: ele lê pelo Glue Data Catalog, e o acesso ao
# dado passa pelo Lake Formation, com as roles dos perfis de leitura (governance.tf).
#
# Travas de custo (AWS Big Data Blog, "Configure monitoring, limits, and alarms in Amazon Redshift
# Serverless to keep costs predictable"):
#   1. capacidade fixa (base = máximo): o serviço não escala sozinho;
#   2. tempo máximo por consulta: como o custo é capacidade x tempo, isto é um teto em dólar por
#      consulta. Com 4 RPUs e 750 s: 4 x 750 / 3600 x US$ 0,5976 (São Paulo) = US$ 0,50.
#      A consulta é interrompida ao bater o limite; o tempo que rodou é cobrado;
#   3. corte por linhas lidas (max_scan_row_count): a consulta que passa de N linhas num passo de
#      leitura é interrompida logo que passa, sem esperar o tempo máximo. É o que segura o
#      "SELECT * sem WHERE": ele custa a cobrança mínima de 60 s (4 x 60 / 3600 x US$ 0,5976 =
#      US$ 0,04), não US$ 0,50. Antes de começar não há trava: nem o Redshift nem o Athena recusam
#      uma consulta pelo custo previsto; os dois interrompem ao atingir o limite e cobram o que
#      rodou (Redshift: "Billing for Amazon Redshift Serverless", consultas canceladas; Athena:
#      "Configure per-query and per-workgroup data usage controls");
#   4. limites de RPU-hora no dia e no mês: ao bater, as consultas de usuário são desligadas até o
#      fim do período. O do mês (8 RPU-hora = US$ 4,78) segura o gasto do mês abaixo de US$ 5.
# A capacidade máxima é um teto que vale o tempo todo (Management Guide, "Billing for on-demand
# compute capacity"). 4 RPUs existe em São Paulo desde 29 de maio de 2026 (What's New, "Amazon
# Redshift Serverless now offers 4-RPU Minimum Capacity in 7 additional AWS Regions"); a página
# "Compute capacity for Amazon Redshift Serverless" ainda traz a lista de regiões anterior.
#
# Criptografia: o namespace usa a chave do domínio, como os buckets e os logs. O Redshift acessa a
# chave por concessões (grants) que ele mesmo cria em nome de quem cria o namespace (Management
# Guide, "Authorizing use of an AWS KMS customer managed key"); a role de deploy tem kms:CreateGrant
# só para concessões feitas por serviço da AWS (infra/bootstrap/permissions.tf).
#
# O que NÃO é criado aqui: os esquemas externos (CREATE EXTERNAL SCHEMA ... FROM DATA CATALOG),
# que são SQL; o comando está no runbook.

variable "habilitar_redshift" {
  description = "Cria o Redshift Serverless de consumo (namespace, workgroup e limites de custo). Parado, não cobra computação."
  type        = bool
  default     = false
}

variable "redshift_rpus" {
  description = "Capacidade do workgroup, em RPUs, fixa (base = máximo). 4 é o mínimo do serviço (em São Paulo desde maio de 2026)."
  type        = number
  default     = 4
  validation {
    condition     = var.redshift_rpus == 4 || (var.redshift_rpus >= 8 && var.redshift_rpus <= 512 && var.redshift_rpus % 8 == 0)
    error_message = "redshift_rpus deve ser 4 ou um múltiplo de 8 até 512."
  }
}

variable "redshift_segundos_por_consulta" {
  description = "Tempo máximo de uma consulta, em segundos; passou disso, o serviço a interrompe. É o teto de custo por consulta: RPUs x segundos / 3600 x tarifa do RPU-hora (4 x 750 / 3600 x US$ 0,5976 = US$ 0,50)."
  type        = number
  default     = 750
  validation {
    condition     = var.redshift_segundos_por_consulta >= 60 && var.redshift_segundos_por_consulta <= 86399
    error_message = "redshift_segundos_por_consulta deve estar entre 60 e 86399."
  }
}

variable "redshift_linhas_lidas_por_consulta" {
  description = "Quantas linhas um passo de leitura de uma consulta pode ler antes de a consulta ser interrompida (regra max_scan_row_count). Conta as linhas lidas antes dos filtros da consulta, depois da poda de partição: tem de caber a consulta legítima de um dia inteiro da maior tabela de consumo."
  type        = number
  default     = 50000000
  validation {
    condition     = var.redshift_linhas_lidas_por_consulta >= 1000000
    error_message = "redshift_linhas_lidas_por_consulta deve ser pelo menos 1 milhão."
  }
}

variable "redshift_rpu_hora_por_mes" {
  description = "Limite mensal de uso, em RPU-hora; ao bater, as consultas de usuário são desligadas até o mês seguinte. 8 RPU-hora x US$ 0,5976 = US$ 4,78."
  type        = number
  default     = 8
  validation {
    condition     = var.redshift_rpu_hora_por_mes >= 1
    error_message = "redshift_rpu_hora_por_mes deve ser pelo menos 1."
  }
}

variable "redshift_rpu_hora_por_dia" {
  description = "Limite diário de uso, em RPU-hora; ao bater, as consultas de usuário são desligadas até o dia seguinte."
  type        = number
  default     = 2
  validation {
    condition     = var.redshift_rpu_hora_por_dia >= 1
    error_message = "redshift_rpu_hora_por_dia deve ser pelo menos 1."
  }
}

locals {
  redshift = var.habilitar_redshift && var.habilitar_lake_formation ? 1 : 0
}

# Rede: a VPC padrão da conta, sem acesso público. Ninguém se conecta por rede: o acesso é pelo
# editor de consultas do console ou pela Data API, com a identidade do IAM.
data "aws_vpc" "padrao" {
  count   = local.redshift
  default = true
}

data "aws_subnets" "padrao" {
  count = local.redshift
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.padrao[0].id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

data "aws_security_group" "padrao" {
  count  = local.redshift
  vpc_id = data.aws_vpc.padrao[0].id
  name   = "default"
}

resource "aws_redshiftserverless_namespace" "consumo" {
  count          = local.redshift
  namespace_name = "${local.prefixo}-consumo"
  db_name        = "consumo"
  kms_key_id     = aws_kms_key.dominio.arn
  # As roles dos perfis de leitura: cada esquema externo é criado com uma delas, e o Lake
  # Formation entrega só o que a etiqueta do perfil permite.
  iam_roles = [for perfil in sort(keys(local.leitores)) : aws_iam_role.leitor[perfil].arn]
}

resource "aws_redshiftserverless_workgroup" "consumo" {
  count               = local.redshift
  namespace_name      = aws_redshiftserverless_namespace.consumo[0].namespace_name
  workgroup_name      = "${local.prefixo}-consumo"
  base_capacity       = var.redshift_rpus
  max_capacity        = var.redshift_rpus
  publicly_accessible = false
  subnet_ids          = data.aws_subnets.padrao[0].ids
  security_group_ids  = [data.aws_security_group.padrao[0].id]

  # Capacidade fixa de verdade: o escalonamento por IA (alvo de preço e desempenho) é o padrão dos
  # workgroups novos desde abril de 2026 (What's New, "Amazon Redshift Serverless AI-driven scaling
  # is now the default for new workgroups") e fica desligado, porque o teto por consulta depende
  # de a capacidade não mudar.
  price_performance_target {
    enabled = false
  }

  config_parameter {
    parameter_key   = "max_query_execution_time"
    parameter_value = tostring(var.redshift_segundos_por_consulta)
  }
  config_parameter {
    parameter_key   = "max_scan_row_count"
    parameter_value = tostring(var.redshift_linhas_lidas_por_consulta)
  }
}

resource "aws_redshiftserverless_usage_limit" "diario" {
  count         = local.redshift
  resource_arn  = aws_redshiftserverless_workgroup.consumo[0].arn
  usage_type    = "serverless-compute"
  period        = "daily"
  amount        = var.redshift_rpu_hora_por_dia
  breach_action = "deactivate"
}

resource "aws_redshiftserverless_usage_limit" "mensal" {
  count         = local.redshift
  resource_arn  = aws_redshiftserverless_workgroup.consumo[0].arn
  usage_type    = "serverless-compute"
  period        = "monthly"
  amount        = var.redshift_rpu_hora_por_mes
  breach_action = "deactivate"
}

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
#   3. limite diário de RPU-hora: ao bater, as consultas de usuário são desligadas até o dia seguinte.
#
# O que NÃO é criado aqui: os esquemas externos (CREATE EXTERNAL SCHEMA ... FROM DATA CATALOG),
# que são SQL; o comando está no runbook.

variable "habilitar_redshift" {
  description = "Cria o Redshift Serverless de consumo (namespace, workgroup e limites de custo). Parado, não cobra computação."
  type        = bool
  default     = false
}

variable "redshift_rpus" {
  description = "Capacidade do workgroup, em RPUs, fixa (base = máximo). 4 é o mínimo do serviço."
  type        = number
  default     = 4
  validation {
    condition     = var.redshift_rpus == 4 || (var.redshift_rpus >= 8 && var.redshift_rpus % 8 == 0)
    error_message = "redshift_rpus deve ser 4 ou um múltiplo de 8."
  }
}

variable "redshift_segundos_por_consulta" {
  description = "Tempo máximo de uma consulta, em segundos; passou disso, o serviço a interrompe. É o teto de custo por consulta: RPUs x segundos / 3600 x tarifa do RPU-hora."
  type        = number
  default     = 750
  validation {
    condition     = var.redshift_segundos_por_consulta >= 60 && var.redshift_segundos_por_consulta <= 86399
    error_message = "redshift_segundos_por_consulta deve estar entre 60 e 86399."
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

  config_parameter {
    parameter_key   = "max_query_execution_time"
    parameter_value = tostring(var.redshift_segundos_por_consulta)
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

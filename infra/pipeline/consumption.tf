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
#   3. corte por linhas lidas (max_scan_row_count): regra do serviço para interromper a consulta
#      que lê linhas demais. ATENÇÃO, medido em homologação: ela NÃO interrompeu consultas sobre as
#      tabelas do lake. Três consultas sem filtro leram 65 milhões de linhas (corte de 50 milhões)
#      e terminaram em 2 a 11 segundos. A lista de métricas do Serverless não tem métrica de
#      leitura externa (as "spectrum_scan_*" são do provisionado). A regra fica configurada, mas
#      quem protege a leitura do lake é o tempo máximo (item 2). Na prática, a consulta sem filtro
#      custou a cobrança mínima de 60 s (4 x 60 / 3600 x US$ 0,5976 = US$ 0,04). Antes de começar
#      não há trava: nem o Redshift nem o Athena recusam uma consulta pelo custo previsto; os dois
#      interrompem ao atingir o limite e cobram o que rodou (Redshift: "Billing for Amazon
#      Redshift Serverless", consultas canceladas; Athena: "Configure per-query and
#      per-workgroup data usage controls");
#   4. limite mensal de RPU-hora (8 RPU-hora = US$ 4,78): ao bater, as consultas de usuário são
#      desligadas até o mês seguinte. É um só: o serviço aceita um único limite com a ação de
#      desligar por workgroup (um segundo é recusado com "Only one DISABLE usage limit allowed
#      per feature", visto em homologação).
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
# Esquemas externos (o caminho do banco do Redshift até as tabelas do catálogo): também são
# criados aqui, por SQL, pela Data API do Redshift, com a identidade da própria role de deploy.
# Quem cria o namespace vira superusuário do banco dele (visto em homologação: o usuário
# "IAMR:<role de deploy>" existe com esse privilégio desde a criação), então não há senha de
# administrador para guardar nem segredo para gerenciar. Detalhes no fim do arquivo.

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

# As duas travas por consulta. Mudar uma delas recria o workgroup (cerca de dois minutos); o banco
# e os esquemas externos ficam no namespace e não são afetados. O motivo está no bloco "lifecycle"
# do workgroup.
resource "terraform_data" "travas_por_consulta" {
  count = local.redshift
  input = {
    segundos = var.redshift_segundos_por_consulta
    linhas   = var.redshift_linhas_lidas_por_consulta
  }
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

  # O serviço devolve, além das duas travas acima, nove parâmetros com valor padrão (datestyle,
  # require_ssl, search_path etc.). O provedor compara a lista inteira e, a cada deploy, tentaria
  # "remover" os que não estão escritos aqui: uma alteração que não muda nada e nunca termina
  # (visto no plano contra a conta de homologação). Escrever os nove aqui obrigaria a fixar valor
  # até para parâmetro que não tem volta depois de definido (enable_large_strings_opt_in). Por
  # isso a lista é ignorada depois da criação, e a mudança de uma trava entra pelo gatilho.
  lifecycle {
    ignore_changes       = [config_parameter]
    replace_triggered_by = [terraform_data.travas_por_consulta[0]]
  }
}

resource "aws_redshiftserverless_usage_limit" "mensal" {
  count         = local.redshift
  resource_arn  = aws_redshiftserverless_workgroup.consumo[0].arn
  usage_type    = "serverless-compute"
  period        = "monthly"
  amount        = var.redshift_rpu_hora_por_mes
  breach_action = "deactivate"
}

# --- Esquemas externos de consumo ---
# Um esquema externo por database do catálogo que o consumo lê, com o mesmo nome (a consulta fica
# gold.saldo_contrato_diario). Cada esquema usa a role de um perfil de leitura: o Lake Formation
# entrega ao Redshift só o que a etiqueta desse perfil permite (governance.tf). O perfil
# contabilidade lê a gold e o controle (para o consumidor saber quais dias estão fechados).
#
# Quem pode consultar: USAGE para PUBLIC, isto é, todo usuário que entra no workgroup. Entrar no
# workgroup é decidido pelo IAM (redshift-serverless:GetCredentials); o que o esquema enxerga é
# decidido pelo Lake Formation. O Redshift não aceita GRANT em tabela externa: o acesso é pelo
# esquema (Database Developer Guide, "CREATE EXTERNAL SCHEMA").
#
# Limite do Redshift com Iceberg V3 (Database Developer Guide, "Apache Iceberg v3 features in
# Amazon Redshift"): não lê tipos complexos. As tabelas da gold e do controle não têm; a
# quarentena da silver tem uma lista (motivos_rejeicao) e por isso não é exposta aqui.
locals {
  esquemas_de_consumo = local.redshift == 1 ? { gold = "contabilidade", controle = "contabilidade" } : {}

  # ARN montado pelo nome, e não lido do recurso: assim o texto do SQL é conhecido já no plano.
  # Limite conhecido: com IF NOT EXISTS, trocar o perfil de um esquema neste mapa reexecuta o SQL
  # mas não altera o esquema que já existe; a troca exige apagar o esquema antes (DROP SCHEMA).
  sql_do_esquema_externo = {
    for esquema, perfil in local.esquemas_de_consumo : esquema =>
    "CREATE EXTERNAL SCHEMA IF NOT EXISTS ${esquema} FROM DATA CATALOG DATABASE '${esquema}' IAM_ROLE 'arn:${local.particao}:iam::${local.conta}:role/${local.prefixo}-leitor-${perfil}'"
  }
  sql_de_uso_do_esquema = { for esquema in keys(local.esquemas_de_consumo) : esquema => "GRANT USAGE ON SCHEMA ${esquema} TO PUBLIC" }
}

# O que faz o SQL rodar de novo: mudar o texto dele ou trocar o workgroup. A Data API guarda cada
# execução por cerca de 24 horas; depois disso o provedor não consegue mais ler o SQL executado e,
# sem o "ignore_changes" abaixo, veria uma diferença e executaria tudo de novo a cada deploy.
resource "terraform_data" "sql_de_consumo" {
  for_each = local.esquemas_de_consumo
  input = {
    esquema   = local.sql_do_esquema_externo[each.key]
    uso       = local.sql_de_uso_do_esquema[each.key]
    workgroup = aws_redshiftserverless_workgroup.consumo[0].workgroup_id
  }
}

resource "aws_redshiftdata_statement" "esquema_externo" {
  for_each       = local.esquemas_de_consumo
  workgroup_name = aws_redshiftserverless_workgroup.consumo[0].workgroup_name
  database       = aws_redshiftserverless_namespace.consumo[0].db_name
  sql            = local.sql_do_esquema_externo[each.key]
  statement_name = "${local.prefixo}-esquema-externo-${each.key}"

  lifecycle {
    ignore_changes       = all
    replace_triggered_by = [terraform_data.sql_de_consumo[each.key]]
  }
  # A role do perfil tem de existir e aceitar o Redshift antes de o esquema apontar para ela.
  depends_on = [aws_iam_role.leitor, aws_iam_role_policy.leitor]
}

resource "aws_redshiftdata_statement" "uso_do_esquema" {
  for_each       = local.esquemas_de_consumo
  workgroup_name = aws_redshiftserverless_workgroup.consumo[0].workgroup_name
  database       = aws_redshiftserverless_namespace.consumo[0].db_name
  sql            = local.sql_de_uso_do_esquema[each.key]
  statement_name = "${local.prefixo}-uso-do-esquema-${each.key}"

  lifecycle {
    ignore_changes       = all
    replace_triggered_by = [terraform_data.sql_de_consumo[each.key]]
  }
  depends_on = [aws_redshiftdata_statement.esquema_externo]
}

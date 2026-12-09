# Governança de dados: AWS Lake Formation em modo híbrido, classificação por LF-Tags, perfis de
# leitura e manutenção das tabelas Iceberg pelo Glue Data Catalog.
#
# Por que modo híbrido (Lake Formation Developer Guide, "Hybrid access mode"; AWS Big Data Blog,
# "Read and write Apache Iceberg tables using AWS Lake Formation hybrid access mode"):
#   - Os jobs que mantêm as tabelas continuam com acesso por IAM, uma role por job, só com as
#     camadas que leem e escrevem (iam.tf). Nada muda para eles além da permissão de local de
#     dados: num local registrado, criar tabela passa pelo Lake Formation mesmo no modo híbrido.
#   - Quem CONSOME o dado entra pelo Lake Formation: recebe permissão por etiqueta (LF-Tags),
#     inclusive por coluna, e é incluído explicitamente (opt-in). Para esses perfis valem as
#     duas coisas, IAM e Lake Formation.
# O grupo IAMAllowedPrincipals continua com acesso aos databases e tabelas: é o que mantém o
# caminho por IAM. A configuração da conta que garante isso, e que torna a role de deploy
# administradora do Lake Formation, está na base da conta (infra/bootstrap/governance.tf).
#
# Em duas etapas, porque as tabelas são criadas pelos jobs e não pelo Terraform:
#   1. primeiro apply: registro do local, etiquetas, databases etiquetados, perfis e concessões;
#   2. depois do primeiro fechamento, com tabelas_criadas = true: etiqueta "pessoal" nas colunas
#      que identificam o cliente e otimizador das tabelas.

variable "habilitar_lake_formation" {
  description = "Registra o warehouse no Lake Formation (modo híbrido) e cria etiquetas, perfis de leitura e concessões."
  type        = bool
  default     = true
}

variable "tabelas_criadas" {
  description = "Ligar depois que os jobs criaram as tabelas (primeiro fechamento): etiqueta as colunas pessoais e liga o otimizador das tabelas. Em hml fica desligado: o que os jobs gravam expira em 7 dias."
  type        = bool
  default     = false
}

variable "snapshots_retencao_dias" {
  description = "Dias de histórico de versões (snapshots) mantidos nas tabelas: é a janela de consulta a uma versão anterior e de rollback."
  type        = number
  default     = 7
  validation {
    condition     = var.snapshots_retencao_dias >= 1
    error_message = "snapshots_retencao_dias deve ser pelo menos 1."
  }
}

locals {
  governanca = var.habilitar_lake_formation ? 1 : 0

  # Classificação: tudo é dado contábil regulatório (confidencial); as colunas que identificam
  # um cliente de forma indireta levam "pessoal" (mesma lista de data_dictionary.COLUNAS_PESSOAIS).
  etiquetas = {
    camada        = local.camadas
    dominio       = ["financas_contabilidade"]
    classificacao = ["confidencial", "pessoal"]
  }
  colunas_pessoais = {
    "bronze.lancamento_raw"        = ["id_contrato", "id_conta"]
    "silver.lancamento"            = ["id_contrato", "id_conta"]
    "silver.lancamento_quarentena" = ["id_contrato", "id_conta"]
    "gold.saldo_contrato_diario"   = ["id_contrato", "id_conta"]
    "gold.saldo_conta_diario"      = ["id_conta"]
    # A linha rejeitada é guardada inteira, em texto: traz os mesmos identificadores.
    "bronze.lancamento_rejeitado" = ["linha_bruta", "primeiro_campo"]
  }

  # Perfis de leitura: o que cada um enxerga, em etiquetas.
  #   contabilidade: a gold, sem as colunas pessoais (saldos por agência, COSIF e totais), e o
  #   controle, para saber quais dias estão fechados (a gold é gravada antes de ser avaliada).
  #   auditoria: todas as camadas, inclusive quarentenas e controle, com as colunas pessoais.
  leitores = {
    contabilidade = { camadas = ["gold", "controle"], classificacoes = ["confidencial"] }
    auditoria     = { camadas = local.camadas, classificacoes = ["confidencial", "pessoal"] }
  }
  leitor_por_camada = merge([
    for perfil, acesso in local.leitores : {
      for camada in acesso.camadas : "${perfil}.${camada}" => { perfil = perfil, camada = camada }
    }
  ]...)

  # Tabelas que recebem manutenção automática: as três grandes e a de controle, que é pequena
  # mas recebe vários commits por dia (cada etapa concluída é um).
  # Toda tabela recebe commits todo dia, então todas têm os snapshots antigos expirados e os
  # arquivos órfãos removidos. A compactação fica nas que acumulam arquivos pequenos.
  tabelas_do_pipeline = [
    "bronze.lancamento_raw", "bronze.lancamento_rejeitado",
    "silver.lancamento", "silver.lancamento_quarentena", "silver.dq_metricas", "silver.cosif_dominio",
    # Tabelas de ids da unicidade global: a de apoio é regravada inteira a cada execução (sem
    # expirar snapshots, cada dia deixaria uma cópia dos ids presa para sempre).
    "silver.id_publicado", "silver.id_candidato",
    "gold.saldo_contrato_diario", "gold.saldo_conta_diario", "gold.classificacao_cosif", "gold.reconciliacao_agencia",
    "controle.fechamento_diario",
  ]
  # silver.id_publicado ganha um arquivo por balde por dia: sem compactar, o cruzamento balde a
  # balde abriria todos eles, todo dia.
  tabelas_compactadas = ["bronze.lancamento_raw", "silver.lancamento", "silver.id_publicado", "gold.saldo_contrato_diario", "controle.fechamento_diario"]
  tabelas_otimizadas = var.habilitar_lake_formation && var.tabelas_criadas ? {
    for par in concat(
      tolist(setproduct(local.tabelas_do_pipeline, ["retention", "orphan_file_deletion"])),
      tolist(setproduct(local.tabelas_compactadas, ["compaction"])),
    ) :
    "${par[0]}.${par[1]}" => { database = split(".", par[0])[0], tabela = split(".", par[0])[1], tipo = par[1] }
  } : {}
}

# --- Registro dos buckets das camadas no Lake Formation, em modo híbrido ---
# Role própria, e não a role de serviço do Lake Formation: é o que a documentação recomenda para
# local criptografado com chave gerenciada pelo cliente ("Registering an encrypted Amazon S3
# location"), e um local registrado com a role de serviço não pode ter os parâmetros alterados.
data "aws_iam_policy_document" "confianca_lake_formation" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lakeformation.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.conta]
    }
  }
}

resource "aws_iam_role" "lake_formation" {
  count                = local.governanca
  name                 = "${local.prefixo}-lake-formation"
  assume_role_policy   = data.aws_iam_policy_document.confianca_lake_formation.json
  permissions_boundary = local.limite_de_permissoes
}

data "aws_iam_policy_document" "lake_formation" {
  statement {
    sid       = "DadosDoWarehouse"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [for c in local.camadas : "${local.bucket_da_camada[c].arn}/*"]
  }
  statement {
    sid       = "ListarOsBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for c in local.camadas : local.bucket_da_camada[c].arn]
  }
  statement {
    sid       = "ChaveDoDominio"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey"]
    resources = [aws_kms_key.dominio.arn]
  }
}

resource "aws_iam_role_policy" "lake_formation" {
  count  = local.governanca
  name   = "acesso-ao-warehouse"
  role   = aws_iam_role.lake_formation[0].id
  policy = data.aws_iam_policy_document.lake_formation.json
}

# Um local registrado por bucket de camada.
resource "aws_lakeformation_resource" "camada" {
  for_each              = var.habilitar_lake_formation ? local.bucket_da_camada : {}
  arn                   = each.value.arn
  role_arn              = aws_iam_role.lake_formation[0].arn
  hybrid_access_enabled = true
  depends_on            = [aws_iam_role_policy.lake_formation]
}

# Os jobs criam as tabelas: precisam da permissão de local de dados (sem ela, a escrita falha).
# Uma permissão por role e por camada em que ela grava: a role do job da bronze recebe o local da
# bronze e o do controle, e nenhum outro. A de consumo (notebook) só lê e não recebe nenhuma.
locals {
  locais_de_escrita = merge([
    for nome, acesso in local.acessos : { for c in acesso.escreve : "${nome}-${c}" => { role = nome, camada = c } }
  ]...)
}

resource "aws_lakeformation_permissions" "local_de_dados" {
  for_each    = var.habilitar_lake_formation ? local.locais_de_escrita : {}
  principal   = aws_iam_role.job[each.value.role].arn
  permissions = ["DATA_LOCATION_ACCESS"]
  data_location {
    arn = aws_lakeformation_resource.camada[each.value.camada].arn
  }
}

# --- Classificação por etiquetas (LF-Tags) ---
resource "aws_lakeformation_lf_tag" "etiqueta" {
  for_each = var.habilitar_lake_formation ? local.etiquetas : {}
  key      = each.key
  values   = each.value
}

# Cada database leva a camada, o domínio e a classificação; tabelas e colunas herdam.
resource "aws_lakeformation_resource_lf_tags" "database" {
  for_each = var.habilitar_lake_formation ? aws_glue_catalog_database.camada : {}
  database {
    name = each.value.name
  }
  lf_tag {
    key   = aws_lakeformation_lf_tag.etiqueta["camada"].key
    value = each.key
  }
  lf_tag {
    key   = aws_lakeformation_lf_tag.etiqueta["dominio"].key
    value = "financas_contabilidade"
  }
  lf_tag {
    key   = aws_lakeformation_lf_tag.etiqueta["classificacao"].key
    value = "confidencial"
  }
}

# Segunda etapa: as colunas que identificam o cliente passam de "confidencial" (herdado) para
# "pessoal". Quem só tem acesso a "confidencial" deixa de enxergá-las.
resource "aws_lakeformation_resource_lf_tags" "colunas_pessoais" {
  for_each = var.habilitar_lake_formation && var.tabelas_criadas ? local.colunas_pessoais : {}
  table_with_columns {
    database_name = split(".", each.key)[0]
    name          = split(".", each.key)[1]
    column_names  = each.value
  }
  lf_tag {
    key   = aws_lakeformation_lf_tag.etiqueta["classificacao"].key
    value = "pessoal"
  }
  depends_on = [aws_lakeformation_resource_lf_tags.database]
}

# --- Perfis de leitura ---
# Roles assumidas por pessoas ou ferramentas da própria conta que tenham permissão de IAM para
# isso. Elas definem O QUE cada perfil pode ler; a permissão para usar um motor de consulta que
# leia Iceberg V3 (Spark no Glue ou no EMR, Redshift) é dada por quem implanta esse motor. Não têm acesso direto ao S3: leem pelo Lake Formation, que entrega credenciais
# temporárias só para o que a etiqueta permite.
data "aws_iam_policy_document" "confianca_leitor" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:${local.particao}:iam::${local.conta}:root"]
    }
  }
  # Com o Redshift de consumo ligado (consumption.tf), o serviço assume o perfil para ler as
  # tabelas do esquema externo. O que ele enxerga continua sendo o que a etiqueta permite.
  dynamic "statement" {
    for_each = var.habilitar_redshift ? [1] : []
    content {
      actions = ["sts:AssumeRole"]
      principals {
        type        = "Service"
        identifiers = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
      }
      condition {
        test     = "StringEquals"
        variable = "aws:SourceAccount"
        values   = [local.conta]
      }
    }
  }
}

resource "aws_iam_role" "leitor" {
  for_each             = var.habilitar_lake_formation ? local.leitores : {}
  name                 = "${local.prefixo}-leitor-${each.key}"
  assume_role_policy   = data.aws_iam_policy_document.confianca_leitor.json
  permissions_boundary = local.limite_de_permissoes
}

data "aws_iam_policy_document" "leitor" {
  for_each = local.leitores
  statement {
    sid     = "LerOCatalogo"
    actions = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
    resources = concat(
      ["${local.arn_catalogo}:catalog"],
      [for c in each.value.camadas : "${local.arn_catalogo}:database/${c}"],
      [for c in each.value.camadas : "${local.arn_catalogo}:table/${c}/*"],
    )
  }
  # O dado em si vem pelo Lake Formation, que confere a etiqueta a cada pedido.
  statement {
    sid       = "PedirOAcessoAoLakeFormation"
    actions   = ["lakeformation:GetDataAccess"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "leitor" {
  for_each = var.habilitar_lake_formation ? local.leitores : {}
  name     = "ler-pelo-lake-formation"
  role     = aws_iam_role.leitor[each.key].id
  policy   = data.aws_iam_policy_document.leitor[each.key].json
}

resource "aws_lakeformation_permissions" "leitor_databases" {
  for_each    = var.habilitar_lake_formation ? local.leitores : {}
  principal   = aws_iam_role.leitor[each.key].arn
  permissions = ["DESCRIBE"]
  lf_tag_policy {
    resource_type = "DATABASE"
    expression {
      key    = aws_lakeformation_lf_tag.etiqueta["camada"].key
      values = each.value.camadas
    }
    expression {
      key    = aws_lakeformation_lf_tag.etiqueta["dominio"].key
      values = ["financas_contabilidade"]
    }
  }
}

resource "aws_lakeformation_permissions" "leitor_tabelas" {
  for_each    = var.habilitar_lake_formation ? local.leitores : {}
  principal   = aws_iam_role.leitor[each.key].arn
  permissions = ["SELECT", "DESCRIBE"]
  lf_tag_policy {
    resource_type = "TABLE"
    expression {
      key    = aws_lakeformation_lf_tag.etiqueta["camada"].key
      values = each.value.camadas
    }
    expression {
      key    = aws_lakeformation_lf_tag.etiqueta["dominio"].key
      values = ["financas_contabilidade"]
    }
    expression {
      key    = aws_lakeformation_lf_tag.etiqueta["classificacao"].key
      values = each.value.classificacoes
    }
  }
}

# Inclusão (opt-in): para estes perfis, nestes databases e nas tabelas deles, valem as permissões
# do Lake Formation. Os demais (os jobs) seguem por IAM.
resource "aws_lakeformation_opt_in" "leitor_database" {
  for_each = var.habilitar_lake_formation ? local.leitor_por_camada : {}
  principal {
    data_lake_principal_identifier = aws_iam_role.leitor[each.value.perfil].arn
  }
  resource_data {
    database {
      # catalog_id explícito: a AWS devolve o ID da conta; sem ele aqui, o Terraform veria uma
      # diferença a cada plano e recriaria a inclusão em todo deploy.
      catalog_id = local.conta
      name       = aws_glue_catalog_database.camada[each.value.camada].name
    }
  }
  depends_on = [aws_lakeformation_resource.camada, aws_lakeformation_permissions.leitor_databases]
}

resource "aws_lakeformation_opt_in" "leitor_tabelas" {
  for_each = var.habilitar_lake_formation ? local.leitor_por_camada : {}
  principal {
    data_lake_principal_identifier = aws_iam_role.leitor[each.value.perfil].arn
  }
  resource_data {
    table {
      catalog_id    = local.conta # mesmo motivo da inclusão do database
      database_name = aws_glue_catalog_database.camada[each.value.camada].name
      wildcard      = true
    }
  }
  depends_on = [aws_lakeformation_resource.camada, aws_lakeformation_permissions.leitor_tabelas]
}

# --- Manutenção das tabelas Iceberg pelo Glue Data Catalog (segunda etapa) ---
# Compactação (junta arquivos pequenos), retenção de snapshots (apaga versões antigas e os
# arquivos que só elas usavam) e remoção de arquivos órfãos. Fonte: AWS Prescriptive Guidance,
# "Using Apache Iceberg on AWS"; Glue Developer Guide, "Table optimization prerequisites".
resource "aws_iam_role" "otimizador" {
  count                = length(local.tabelas_otimizadas) > 0 ? 1 : 0
  name                 = "${local.prefixo}-otimizador"
  assume_role_policy   = data.aws_iam_policy_document.confianca_glue.json
  permissions_boundary = local.limite_de_permissoes
}

data "aws_iam_policy_document" "otimizador" {
  statement {
    sid       = "ArquivosDasTabelas"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [for c in local.camadas : "${local.bucket_da_camada[c].arn}/*"]
  }
  statement {
    sid       = "ListarOsBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for c in local.camadas : local.bucket_da_camada[c].arn]
  }
  statement {
    sid     = "TabelasNoCatalogo"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:UpdateTable"]
    resources = concat(
      ["${local.arn_catalogo}:catalog"],
      [for c in local.camadas : "${local.arn_catalogo}:database/${c}"],
      [for c in local.camadas : "${local.arn_catalogo}:table/${c}/*"],
    )
  }
  statement {
    sid       = "ChaveDoDominio"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey"]
    resources = [aws_kms_key.dominio.arn]
  }
  # Os buckets das camadas são locais registrados no Lake Formation: o otimizador pede o acesso ao dado por
  # ele (Glue Developer Guide, "Table optimization prerequisites"). As tabelas mantêm o grupo
  # IAMAllowedPrincipals, então não é preciso concessão de tabela no Lake Formation.
  statement {
    sid       = "PedirOAcessoAoLakeFormation"
    actions   = ["lakeformation:GetDataAccess"]
    resources = ["*"]
  }
  statement {
    sid       = "LogsDaOtimizacao"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:${local.particao}:logs:${var.regiao}:${local.conta}:log-group:/aws-glue/*"]
  }
}

resource "aws_iam_role_policy" "otimizador" {
  count  = length(local.tabelas_otimizadas) > 0 ? 1 : 0
  name   = "manter-as-tabelas"
  role   = aws_iam_role.otimizador[0].id
  policy = data.aws_iam_policy_document.otimizador.json
}

resource "aws_glue_catalog_table_optimizer" "tabela" {
  for_each      = local.tabelas_otimizadas
  catalog_id    = local.conta
  database_name = each.value.database
  table_name    = each.value.tabela
  type          = each.value.tipo

  configuration {
    role_arn = aws_iam_role.otimizador[0].arn
    enabled  = true

    dynamic "retention_configuration" {
      for_each = each.value.tipo == "retention" ? [1] : []
      content {
        iceberg_configuration {
          snapshot_retention_period_in_days = var.snapshots_retencao_dias
          number_of_snapshots_to_retain     = 1
          clean_expired_files               = true
        }
      }
    }

    dynamic "orphan_file_deletion_configuration" {
      for_each = each.value.tipo == "orphan_file_deletion" ? [1] : []
      content {
        iceberg_configuration {
          orphan_file_retention_period_in_days = 3 # folga para arquivo de escrita ainda em andamento
        }
      }
    }
  }

  depends_on = [aws_iam_role_policy.otimizador]
}

# --- Estatísticas de coluna das tabelas de consumo ---
# O Glue Data Catalog calcula, para cada coluna de uma tabela Iceberg, o número de valores
# distintos e grava o resultado junto da tabela (arquivo Puffin). Os motores de consulta usam
# isso para planejar: a documentação do Redshift pede as estatísticas para ter bom desempenho em
# Iceberg (Redshift Database Developer Guide, "Using Apache Iceberg tables with Amazon Redshift").
# A tarefa é do Glue e assume esta role; quem a dispara informa a tabela (docs/runbook.md).
resource "aws_iam_role" "estatisticas" {
  name                 = "${local.prefixo}-estatisticas"
  assume_role_policy   = data.aws_iam_policy_document.confianca_glue.json
  permissions_boundary = local.limite_de_permissoes
}

data "aws_iam_policy_document" "estatisticas" {
  statement {
    sid       = "LerAsTabelasEGravarAsEstatisticas"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = [for c in local.camadas_com_estatisticas : "${local.bucket_da_camada[c].arn}/*"]
  }
  statement {
    sid       = "ListarOsBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for c in local.camadas_com_estatisticas : local.bucket_da_camada[c].arn]
  }
  statement {
    sid = "TabelasEEstatisticasNoCatalogo"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:UpdateTable", "glue:GetPartitions",
      "glue:GetColumnStatisticsForTable", "glue:UpdateColumnStatisticsForTable",
    ]
    resources = concat(
      ["${local.arn_catalogo}:catalog"],
      [for c in local.camadas_com_estatisticas : "${local.arn_catalogo}:database/${c}"],
      [for c in local.camadas_com_estatisticas : "${local.arn_catalogo}:table/${c}/*"],
    )
  }
  statement {
    sid       = "ChaveDoDominio"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey"]
    resources = [aws_kms_key.dominio.arn]
  }
  statement {
    sid       = "PedirOAcessoAoLakeFormation"
    actions   = ["lakeformation:GetDataAccess"]
    resources = ["*"]
  }
  statement {
    sid       = "LogsDaTarefa"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:${local.particao}:logs:${var.regiao}:${local.conta}:log-group:/aws-glue/*"]
  }
}

resource "aws_iam_role_policy" "estatisticas" {
  name   = "gerar-estatisticas-de-coluna"
  role   = aws_iam_role.estatisticas.id
  policy = data.aws_iam_policy_document.estatisticas.json
}

output "role_de_estatisticas" {
  description = "Role que o Glue assume para gerar as estatísticas de coluna das tabelas de consumo."
  value       = aws_iam_role.estatisticas.arn
}

output "leitores" {
  description = "Roles de leitura governadas pelo Lake Formation, por perfil."
  value       = { for perfil, role in aws_iam_role.leitor : perfil => role.arn }
}

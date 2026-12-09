# Código: os scripts de jobs/ e o pacote saldo_contrato (zip) vão para o bucket de artefatos.
# O nome do objeto leva o hash do conteúdo: cada versão do código é um objeto novo e o job
# aponta exatamente para a versão implantada.
data "archive_file" "pacote" {
  type        = "zip"
  source_dir  = "${path.module}/../../src"
  output_path = "${path.module}/.build/saldo_contrato.zip"
  excludes    = ["**/__pycache__/**", "**/.DS_Store"]
}

resource "aws_s3_object" "pacote" {
  bucket = aws_s3_bucket.artefatos.id
  key    = "pacotes/saldo_contrato-${data.archive_file.pacote.output_md5}.zip"
  source = data.archive_file.pacote.output_path
}

# Arquivo de cada job em jobs/. O job de qualidade é "qualidade" nos nomes dos recursos e
# "quality_job.py" no repositório (arquivos em inglês).
locals {
  arquivo_do_job = { for job in keys(var.jobs) : job => "${job == "qualidade" ? "quality" : job}_job.py" }
}

resource "aws_s3_object" "script" {
  for_each = var.jobs
  bucket   = aws_s3_bucket.artefatos.id
  key      = "scripts/${replace(local.arquivo_do_job[each.key], ".py", "")}-${filemd5("${path.module}/../../jobs/${local.arquivo_do_job[each.key]}")}.py"
  source   = "${path.module}/../../jobs/${local.arquivo_do_job[each.key]}"
}

locals {
  # Mesmas configurações que o código define em config.py. Repetidas aqui porque
  # spark.sql.extensions é estática: tem de valer desde a criação da sessão no Glue.
  conf_iceberg = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.glue_catalog.warehouse=${local.warehouse}",
  ])

  argumentos_comuns = {
    # Portão de qualidade no fim do job de cada camada: os resultados do Glue Data Quality são
    # publicados como <prefixo>-<camada> (o mesmo nome dos conjuntos de regras registrados).
    "--prefixo_regras"               = local.prefixo
    "--datalake-formats"             = "iceberg" # carrega as bibliotecas do Iceberg do Glue
    "--extra-py-files"               = "s3://${aws_s3_object.pacote.bucket}/${aws_s3_object.pacote.key}"
    "--ambiente"                     = "aws"
    "--warehouse"                    = local.warehouse
    "--enable-auto-scaling"          = "true" # number_of_workers vira o teto
    "--enable-metrics"               = "true"
    "--enable-observability-metrics" = "true"
    "--custom-logGroup-prefix"       = local.prefixo_logs # stdout do script em <prefixo>/output
    # Job bookmarks: o recurso do Glue para não reler o que já foi processado. Fica ligado por
    # decisão (usar o recurso nativo), mas hoje não registra nem altera nada: o bookmark só
    # acompanha leituras feitas pela API do Glue (DynamicFrame com transformation_ctx, entre
    # job.init e job.commit), e os jobs não chamam job.init/job.commit: leem por DataFrame do
    # Spark e por tabela Iceberg. A carga é um arquivo por dia, e a idempotência vem de substituir o dia
    # inteiro; reprocessar um dia tem de reler o arquivo, o que um bookmark ativo impediria. Passa
    # a fazer sentido com mais de uma entrega por dia (carga incremental dentro do dia).
    "--job-bookmark-option" = "job-bookmark-enable"
  }

  # Registro de eventos do Spark (interface do Spark no console do Glue), só quando ligado.
  argumentos_de_eventos = var.registrar_eventos_spark ? {
    "--enable-spark-ui"       = "true"
    "--spark-event-logs-path" = "s3://${aws_s3_bucket.artefatos.bucket}/spark-logs/"
  } : {}

  # Landing por dia. Em CSV, ano/mês/dia, com uma subpasta por agência dentro (o job lê todas).
  # Em Parquet, a pasta segue o padrão de partição ("dt_processamento=AAAA-MM-DD"), para o job
  # recuperar a coluna da partição do caminho.
  pasta_do_dia = var.formato_origem == "parquet" ? "dt_processamento={dt_processamento}" : "{ano}/{mes}/{dia}"

  # Parâmetros próprios de cada job. --dt_processamento é passado a cada execução (pela DAG).
  argumentos_do_job = {
    # Landing por dia: o job troca {ano}, {mes} e {dia} pelo dia pedido e lê só a pasta daquele dia.
    bronze = {
      "--caminho_origem"    = "${local.landing}/fin_contabilidade_saldo_contrato/${local.pasta_do_dia}/"
      "--formato_origem"    = var.formato_origem
      "--limite_rejeitadas" = var.limite_rejeitadas
    }
    silver = {
      "--caminho_cosif"     = "${local.landing}/cosif_dominio/"
      "--limite_quarentena" = var.limite_quarentena
      "--baldes_de_id"      = tostring(var.baldes_de_id)
    }
    gold = {}
    # A camada (--camada) é passada a cada execução, junto com o dia.
    qualidade = {
      "--role_qualidade"    = aws_iam_role.qualidade.arn
      "--workers_avaliacao" = tostring(var.workers_avaliacao)
      "--motor_qualidade"   = var.motor_qualidade
    }
  }
}

resource "aws_glue_job" "job" {
  for_each = var.jobs

  name              = "${local.prefixo}-${each.key}"
  description       = each.key == "qualidade" ? "Saldo por contrato: reavaliação avulsa da qualidade de uma camada (Glue Data Quality)" : "Saldo por contrato: camada ${each.key}"
  role_arn          = aws_iam_role.job[each.key].arn
  glue_version      = var.glue_version
  worker_type       = each.value.worker_type
  number_of_workers = each.value.number_of_workers
  timeout           = each.value.timeout_minutos
  max_retries       = each.value.max_retries
  execution_class   = var.classe_de_execucao

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_object.script[each.key].bucket}/${aws_s3_object.script[each.key].key}"
  }

  # Um dia de cada vez: saldo acumulado e unicidade dependem da ordem.
  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = merge(local.argumentos_comuns, local.argumentos_do_job[each.key], local.argumentos_de_eventos, {
    "--conf" = join(" --conf ", [
      local.conf_iceberg,
      "spark.sql.shuffle.partitions=${each.value.shuffle_partitions}",
      # Alvo de 128 MB por partição nos shuffles de join e agregação (o shuffle de escrita segue
      # o alvo do próprio Iceberg); sem parallelismFirst=false o AQE ignora o alvo.
      "spark.sql.adaptive.advisoryPartitionSizeInBytes=134217728",
      "spark.sql.adaptive.coalescePartitions.parallelismFirst=false",
    ])
  })
}

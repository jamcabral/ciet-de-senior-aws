# Limite de permissões (permissions boundary) das roles do pipeline.
#
# A role de deploy cria as roles dos jobs e a da avaliação de qualidade. O limite é o teto do que
# essas roles podem fazer, seja qual for a política que alguém escreva nelas: só os serviços que
# o pipeline usa, só os dois buckets do pipeline, e de IAM só entregar a role de qualidade ao Glue. A role de deploy é obrigada a
# aplicar este limite em toda role que criar (permissions.tf) e não pode alterá-lo.
#
# O nome é fixo porque infra/pipeline monta o ARN por convenção (iam.tf).
locals {
  nome_limite = "${local.prefixo}-limite"
  arn_limite  = "${local.arn}:iam::${var.conta_id}:policy/${local.nome_limite}"
}

data "aws_iam_policy_document" "limite" {
  statement {
    sid     = "DadosEArtefatosDoPipeline"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = flatten([
      for bucket in local.buckets_do_pipeline : ["${local.arn}:s3:::${bucket}", "${local.arn}:s3:::${bucket}/*"]
    ])
  }
  statement {
    sid       = "BibliotecasDoGlue"
    actions   = ["s3:GetObject"]
    resources = ["${local.arn}:s3:::aws-glue-*"]
  }
  # Só o que os jobs e a avaliação de qualidade fazem no catálogo: ler, criar e atualizar tabela.
  # Nada de apagar tabela ou database, nem de mudar a política do catálogo.
  statement {
    sid = "CatalogoEQualidade"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartitions",
      "glue:CreateTable", "glue:UpdateTable",
      "glue:GetDataQualityRuleset", "glue:GetDataQualityRulesetEvaluationRun", "glue:PublishDataQuality",
      # Estatísticas de coluna das tabelas Iceberg, geradas pelo Glue com a role de estatísticas.
      "glue:GetColumnStatisticsForTable", "glue:UpdateColumnStatisticsForTable",
    ]
    resources = ["${local.arn}:glue:${local.regiao_conta}:*"]
  }
  # Linhagem enviada pelos jobs ao Glue Data Catalog (Glue 6.1). A ação não aceita restrição por
  # recurso: com um ARN no lugar de "*", o Glue nega o envio ("no permissions boundary allows the
  # glue:PostLineageEvent action") e os eventos de linhagem são descartados sem derrubar o job.
  statement {
    sid       = "EnviarLinhagemAoCatalogo"
    actions   = ["glue:PostLineageEvent"]
    resources = ["*"]
  }
  # A role da máquina de estados (Step Functions) roda os jobs. A role do job de qualidade pede
  # a avaliação ao Glue Data Quality, lê o resultado e entrega a role de qualidade ao Glue: é a
  # única ação de IAM no limite, presa a essa role e ao Glue.
  statement {
    sid = "OrquestracaoEAvaliacaoDeQualidade"
    actions = [
      "glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun",
      "glue:StartDataQualityRulesetEvaluationRun", "glue:GetDataQualityResult",
    ]
    resources = ["${local.arn}:glue:${local.regiao_conta}:*"]
  }
  statement {
    sid       = "EntregarARoleDeQualidadeAoGlue"
    actions   = ["iam:PassRole"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-qualidade"]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["glue.amazonaws.com"]
    }
  }
  # Os perfis de leitura não têm acesso direto ao S3: pedem o dado ao Lake Formation, que confere
  # a etiqueta e entrega credenciais temporárias.
  statement {
    sid       = "LerPeloLakeFormation"
    actions   = ["lakeformation:GetDataAccess"]
    resources = ["*"]
  }
  statement {
    sid       = "LogsDoGlue"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${local.arn}:logs:${local.regiao_conta}:log-group:/aws-glue/*"]
  }
  # A chave não pode ser restrita por nome aqui (ela é criada depois, pelo módulo principal).
  statement {
    sid       = "ChaveEMetricas"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey", "cloudwatch:PutMetricData"]
    resources = ["*"]
  }
}

resource "aws_iam_policy" "limite" {
  name        = local.nome_limite
  description = "Teto de permissoes das roles do pipeline em ${var.ambiente} (jobs Glue e avaliacao de qualidade)"
  policy      = data.aws_iam_policy_document.limite.json
}

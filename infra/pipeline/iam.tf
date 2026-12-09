# Menor privilégio: uma role por job, cada uma só com os buckets das camadas que lê e escreve.
locals {
  acessos = {
    # landing: subpasta que o job lê ("" = não lê o landing). controle: etapas concluídas por dia.
    bronze = { landing = "fin_contabilidade_saldo_contrato", le = [], escreve = ["bronze", "controle"] }
    silver = { landing = "cosif_dominio", le = ["bronze"], escreve = ["silver", "controle"] }
    gold   = { landing = "", le = ["silver"], escreve = ["gold", "controle"] }
    # Portão de qualidade: confere se o dia tem linhas na tabela da camada, pede a avaliação ao
    # Glue Data Quality e registra a etapa no controle. Não grava em nenhuma camada.
    qualidade = { landing = "", le = ["bronze", "silver", "gold"], escreve = ["controle"] }
    # Consumo: a role da sessão do notebook Spark (notebooks/consumption.ipynb). Só lê; não é job
    # do pipeline e não grava em nenhuma camada.
    consumo = { landing = "", le = ["silver", "gold", "controle"], escreve = [] }
  }
  arn_catalogo = "arn:${local.particao}:glue:${var.regiao}:${local.conta}"
  # Limite de permissões criado pela base da conta (infra/bootstrap/permissions_boundary.tf). A role de deploy só
  # consegue criar roles que o levem: é o que impede a esteira de criar uma role com mais poder.
  limite_de_permissoes = "arn:${local.particao}:iam::${local.conta}:policy/${local.prefixo}-limite"
}

data "aws_iam_policy_document" "confianca_glue" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
    # Só o Glue desta conta pode assumir as roles.
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.conta]
    }
  }
}

resource "aws_iam_role" "job" {
  for_each             = local.acessos
  name                 = "${local.prefixo}-${each.key}-job"
  assume_role_policy   = data.aws_iam_policy_document.confianca_glue.json
  permissions_boundary = local.limite_de_permissoes
}

data "aws_iam_policy_document" "job" {
  for_each = local.acessos

  statement {
    sid       = "LerArtefatos"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.artefatos.arn}/*"]
  }

  dynamic "statement" {
    for_each = var.registrar_eventos_spark && each.key != "consumo" ? [1] : []
    content {
      sid       = "GravarEventosDoSpark"
      actions   = ["s3:PutObject", "s3:GetObject"]
      resources = ["${aws_s3_bucket.artefatos.arn}/spark-logs/*"]
    }
  }

  statement {
    sid     = "ListarBuckets"
    actions = ["s3:ListBucket", "s3:GetBucketLocation"]
    # Só os buckets que o job usa: o de artefatos, o landing (se lê) e os das suas camadas.
    resources = concat(
      [aws_s3_bucket.artefatos.arn],
      each.value.landing != "" ? [aws_s3_bucket.landing.arn] : [],
      [for c in distinct(concat(each.value.le, each.value.escreve)) : local.bucket_da_camada[c].arn],
    )
  }

  dynamic "statement" {
    for_each = each.value.landing != "" ? [1] : []
    content {
      sid       = "LerLanding"
      actions   = ["s3:GetObject"]
      resources = ["${aws_s3_bucket.landing.arn}/${each.value.landing}/*"]
    }
  }

  dynamic "statement" {
    for_each = length(each.value.le) > 0 ? [1] : []
    content {
      sid       = "LerCamadas"
      actions   = ["s3:GetObject"]
      resources = [for c in each.value.le : "${local.bucket_da_camada[c].arn}/*"]
    }
  }

  dynamic "statement" {
    for_each = length(each.value.escreve) > 0 ? [1] : []
    content {
      sid       = "EscreverCamadas"
      actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
      resources = [for c in each.value.escreve : "${local.bucket_da_camada[c].arn}/*"]
    }
  }

  statement {
    sid     = "CatalogoLeitura"
    actions = ["glue:GetDatabase", "glue:GetTable"]
    resources = concat(
      ["${local.arn_catalogo}:catalog"],
      [for c in concat(each.value.le, each.value.escreve) : "${local.arn_catalogo}:database/${c}"],
      [for c in concat(each.value.le, each.value.escreve) : "${local.arn_catalogo}:table/${c}/*"],
    )
  }

  dynamic "statement" {
    for_each = length(each.value.escreve) > 0 ? [1] : []
    content {
      sid     = "CatalogoEscrita"
      actions = ["glue:CreateTable", "glue:UpdateTable"] # nenhum job apaga tabela
      resources = concat(
        ["${local.arn_catalogo}:catalog"],
        [for c in each.value.escreve : "${local.arn_catalogo}:database/${c}"],
        [for c in each.value.escreve : "${local.arn_catalogo}:table/${c}/*"],
      )
    }
  }

  # A sessão interativa do notebook grava o log dela nos grupos /aws-glue/sessions.
  dynamic "statement" {
    for_each = each.key == "consumo" ? [1] : []
    content {
      sid       = "LogsDaSessaoDoNotebook"
      actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
      resources = ["arn:${local.particao}:logs:${var.regiao}:${local.conta}:log-group:/aws-glue/sessions/*"]
    }
  }

  statement {
    sid       = "ChaveDoDominio"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey"]
    resources = [aws_kms_key.dominio.arn]
  }

  # Linhagem: no Glue 6.1 cada job que grava envia ao Glue Data Catalog o que leu, o que
  # escreveu e de quais colunas cada coluna saiu. A ação não aceita restrição por recurso.
  statement {
    sid       = "EnviarLinhagemAoCatalogo"
    actions   = ["glue:PostLineageEvent"]
    resources = ["*"]
  }

  # Só o job de qualidade: pedir a avaliação, acompanhar, ler o resultado e entregar ao Glue
  # Data Quality a role com que ele lê as tabelas.
  dynamic "statement" {
    for_each = each.key == "qualidade" ? [1] : []
    content {
      sid = "AvaliarComOGlueDataQuality"
      actions = [
        "glue:StartDataQualityRulesetEvaluationRun", "glue:GetDataQualityRulesetEvaluationRun",
        "glue:GetDataQualityResult",
      ]
      resources = ["${local.arn_catalogo}:dataQualityRuleset/*"]
    }
  }
  # O portão de qualidade roda dentro do job de cada camada (transform do Glue Data Quality): é o
  # próprio job que publica o resultado e as métricas da avaliação. A role de consumo não avalia.
  dynamic "statement" {
    for_each = each.key != "consumo" ? [1] : []
    content {
      sid       = "PublicarOResultadoDaAvaliacao"
      actions   = ["glue:PublishDataQuality"]
      resources = ["${local.arn_catalogo}:dataQualityRuleset/*"]
    }
  }
  dynamic "statement" {
    for_each = each.key != "consumo" ? [1] : []
    content {
      sid       = "MetricasDaAvaliacao"
      actions   = ["cloudwatch:PutMetricData"]
      resources = ["*"]
      condition {
        test     = "StringEquals"
        variable = "cloudwatch:namespace"
        values   = ["Glue Data Quality"]
      }
    }
  }
  dynamic "statement" {
    for_each = each.key == "qualidade" ? [1] : []
    content {
      sid       = "EntregarARoleDeQualidadeAoGlue"
      actions   = ["iam:PassRole"]
      resources = [aws_iam_role.qualidade.arn]
      condition {
        test     = "StringEquals"
        variable = "iam:PassedToService"
        values   = ["glue.amazonaws.com"]
      }
    }
  }

  statement {
    sid = "Logs"
    # CreateLogGroup: os grupos já existem (Terraform), mas o agente de log do Glue pode tentar criá-los.
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = [for grupo in aws_cloudwatch_log_group.jobs : "${grupo.arn}:*"]
  }

  statement {
    sid       = "Metricas"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Glue"]
    }
  }
}

resource "aws_iam_role_policy" "job" {
  for_each = local.acessos
  name     = "acesso-${each.key}"
  role     = aws_iam_role.job[each.key].id
  policy   = data.aws_iam_policy_document.job[each.key].json
}

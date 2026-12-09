# Chave do domínio: criptografa dados, artefatos e logs.
resource "aws_kms_key" "dominio" {
  description             = "Chave do dominio financas-contabilidade (${local.prefixo})"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = data.aws_iam_policy_document.chave.json
}

resource "aws_kms_alias" "dominio" {
  name          = "alias/${local.prefixo}"
  target_key_id = aws_kms_key.dominio.key_id
}

data "aws_iam_policy_document" "chave" {
  statement {
    sid       = "AdministracaoPelaConta"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["arn:${local.particao}:iam::${local.conta}:root"]
    }
  }
  statement {
    sid       = "LogsDoCloudWatch"
    actions   = ["kms:Encrypt*", "kms:Decrypt*", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["logs.${var.regiao}.amazonaws.com"]
    }
  }
  statement {
    sid       = "AlertasDoEventBridge"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey*"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com", "cloudwatch.amazonaws.com"]
    }
  }
}

# Um bucket de dados (landing + warehouse Iceberg) e um de artefatos (scripts e pacote Python).
resource "aws_s3_bucket" "dados" {
  bucket = "${local.prefixo}-dados-${local.conta}"
}

resource "aws_s3_bucket" "artefatos" {
  bucket = "${local.prefixo}-artefatos-${local.conta}"
}

locals {
  buckets = { dados = aws_s3_bucket.dados, artefatos = aws_s3_bucket.artefatos }
}

resource "aws_s3_bucket_public_access_block" "todos" {
  for_each                = local.buckets
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "todos" {
  for_each = local.buckets
  bucket   = each.value.id
  rule {
    bucket_key_enabled = true # reduz chamadas ao KMS
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.dominio.arn
    }
  }
}

resource "aws_s3_bucket_versioning" "todos" {
  for_each = local.buckets
  bucket   = each.value.id
  versioning_configuration {
    status = "Enabled"
  }
}

data "aws_iam_policy_document" "somente_tls" {
  for_each = local.buckets
  statement {
    sid       = "NegarSemTLS"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [each.value.arn, "${each.value.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "somente_tls" {
  for_each = local.buckets
  bucket   = each.value.id
  policy   = data.aws_iam_policy_document.somente_tls[each.key].json
}

# Landing: o arquivo como chegou da origem, guardado para auditoria. Ninguém o altera; os jobs
# só leem. Quem responde consulta é a bronze (cópia fiel, em tabela). Por isso o landing esfria
# sozinho: o S3 Intelligent-Tiering acompanha o acesso a cada arquivo e o move para camadas mais
# baratas conforme ele deixa de ser lido. Com as duas camadas de arquivamento ligadas, o arquivo
# sem nenhum acesso por var.landing_dias_ate_arquivar dias (padrão 90) vai para a Archive Access
# e, com o dobro disso, para a Deep Archive Access. O mínimo do serviço é 90 e 180 dias.
# Consequência: reprocessar um dia cujo arquivo já foi arquivado exige restaurá-lo antes (horas);
# está no runbook. O arquivo é apagado aos 15 anos (5 + 10 do enunciado).
resource "aws_s3_bucket_intelligent_tiering_configuration" "landing" {
  bucket = aws_s3_bucket.dados.id
  name   = "landing-arquiva-o-que-nao-e-lido"

  filter {
    prefix = "landing/"
  }
  tiering {
    access_tier = "ARCHIVE_ACCESS"
    days        = var.landing_dias_ate_arquivar
  }
  tiering {
    access_tier = "DEEP_ARCHIVE_ACCESS"
    days        = 2 * var.landing_dias_ate_arquivar
  }
}

# Retenção do enunciado: 5 anos quente + 10 anos frio. O dado quente são as tabelas (warehouse);
# o arquivo de origem fica 15 anos no landing, esfriando conforme deixa de ser lido.
resource "aws_s3_bucket_lifecycle_configuration" "dados" {
  bucket = aws_s3_bucket.dados.id

  rule {
    id     = "landing-esfria-sem-acesso-e-expira-em-15-anos"
    status = "Enabled"
    filter {
      prefix = "landing/"
    }
    transition {
      days          = 0
      storage_class = "INTELLIGENT_TIERING"
    }
    expiration {
      days = 5475
    }
    # Com versionamento, a expiração só marca o objeto como excluído; isto apaga de fato.
    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  # Warehouse Iceberg em produção (sem expiração): não se arquiva arquivo por arquivo (a tabela
  # deixaria de ser legível). Intelligent-Tiering move sozinho o que não é lido para camadas mais
  # baratas, sem custo de recuperação. Versões antigas de objetos (já substituídas) saem em 30 dias.
  dynamic "rule" {
    for_each = var.warehouse_expiracao_dias == 0 ? [1] : []
    content {
      id     = "warehouse-intelligent-tiering"
      status = "Enabled"
      filter {
        prefix = "warehouse/"
      }
      transition {
        days          = 0
        storage_class = "INTELLIGENT_TIERING"
      }
      noncurrent_version_expiration {
        noncurrent_days = 30
      }
      # Os deletes do próprio Iceberg (expiração de snapshots, arquivos órfãos) deixam marcadores
      # de exclusão no bucket versionado; sem isto, eles se acumulam e pesam na listagem.
      expiration {
        expired_object_delete_marker = true
      }
      abort_incomplete_multipart_upload {
        days_after_initiation = 7
      }
    }
  }

  # Warehouse em homologação: nada fica guardado. O bucket é versionado, então são três passos:
  # expirar a versão atual, apagar as versões antigas e remover o marcador de exclusão que sobra
  # (o S3 não aceita esse último na mesma regra que tem "days").
  # É esta regra que apaga de fato: a limpeza do script de conferência só marca os arquivos como excluídos.
  # Atenção: a expiração apaga arquivos, não a tabela no catálogo. Uma tabela registrada cujos
  # arquivos expiraram deixa de abrir; por isso o script de conferência limpa catálogo e pasta antes de
  # rodar (scripts/aws/validate_hml.py).
  dynamic "rule" {
    for_each = var.warehouse_expiracao_dias > 0 ? [1] : []
    content {
      id     = "warehouse-expira"
      status = "Enabled"
      filter {
        prefix = "warehouse/"
      }
      expiration {
        days = var.warehouse_expiracao_dias
      }
      # A versão atual expira no prazo e vira versão antiga; a antiga é apagada depois do mesmo
      # prazo. No pior caso, um arquivo que ninguém apagou fica o dobro do prazo (14 dias com 7).
      noncurrent_version_expiration {
        noncurrent_days = var.warehouse_expiracao_dias
      }
      abort_incomplete_multipart_upload {
        days_after_initiation = var.warehouse_expiracao_dias
      }
    }
  }

  dynamic "rule" {
    for_each = var.warehouse_expiracao_dias > 0 ? [1] : []
    content {
      id     = "warehouse-remove-marcador-de-exclusao"
      status = "Enabled"
      filter {
        prefix = "warehouse/"
      }
      expiration {
        expired_object_delete_marker = true
      }
    }
  }
}

# Glue Data Catalog: um database por camada.
# Premissa: um ambiente por conta AWS (os nomes bronze/silver/gold/controle não levam o ambiente,
# porque o código dos jobs os referencia por nome fixo).
resource "aws_glue_catalog_database" "camada" {
  for_each     = toset(local.camadas)
  name         = each.key
  description  = "Camada ${each.key} do pipeline de saldo por contrato"
  location_uri = "${local.warehouse}/${each.key}"
}

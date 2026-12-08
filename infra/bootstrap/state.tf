# Bucket do estado do Terraform deste ambiente, na própria conta do ambiente.
# Prescriptive Guidance (Terraform AWS Provider, "Backend best practices"): um backend por
# ambiente, versionamento, criptografia, acesso só por TLS e bloqueio pelo próprio S3
# (use_lockfile, no init).
resource "aws_s3_bucket" "estado" {
  bucket = "${local.prefixo}-tfstate-${var.conta_id}"

  lifecycle {
    prevent_destroy = true # apagar o estado é perder o controle do que foi criado
  }
}

resource "aws_s3_bucket_versioning" "estado" {
  bucket = aws_s3_bucket.estado.id
  versioning_configuration {
    status = "Enabled" # cada gravação do estado vira uma versão: dá para voltar atrás
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "estado" {
  bucket = aws_s3_bucket.estado.id
  rule {
    bucket_key_enabled = true
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms" # chave gerenciada pela AWS (aws/s3): sem custo fixo de chave
    }
  }
}

resource "aws_s3_bucket_public_access_block" "estado" {
  bucket                  = aws_s3_bucket.estado.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

data "aws_iam_policy_document" "estado_somente_tls" {
  statement {
    sid       = "NegarSemTLS"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.estado.arn, "${aws_s3_bucket.estado.arn}/*"]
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

resource "aws_s3_bucket_policy" "estado" {
  bucket = aws_s3_bucket.estado.id
  policy = data.aws_iam_policy_document.estado_somente_tls.json
}

# Versões antigas do estado saem depois de 90 dias.
resource "aws_s3_bucket_lifecycle_configuration" "estado" {
  bucket = aws_s3_bucket.estado.id
  rule {
    id     = "versoes-antigas-do-estado"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

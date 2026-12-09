# Segurança do lake (DataSecOps): três serviços de detecção, todos DESLIGADOS por padrão.
#
# Cada um é pago e a conta tem orçamento pequeno; por isso cada serviço tem a própria variável
# booleana (padrão false) e os recursos usam "count". Ligar é uma decisão de custo, tomada por
# ambiente em envs/<ambiente>/terraform.tfvars.
#
#   habilitar_macie        -> Amazon Macie: procura dado sensível (CPF, cartão, credencial) nos buckets de dados (o landing e os das camadas).
#   habilitar_trilha_dados -> AWS CloudTrail: registra quem leu, gravou ou apagou cada objeto dos buckets de dados.
#   habilitar_guardduty    -> Amazon GuardDuty com proteção do S3: detecta acesso anômalo ao dado.
#
# Fontes (AWS):
#   - Whitepaper "Building Data Lakes on AWS", seção "Monitoring and optimizing the data lake
#     environment" (Amazon Macie).
#   - CloudTrail User Guide, "Logging CloudTrail S3 data events for data governance, security, and
#     compliance" e "Logging data events" (seletor avançado por bucket).
#   - GuardDuty User Guide, "GuardDuty S3 Protection".

variable "habilitar_macie" {
  description = "Liga o Amazon Macie na conta e cria o job de descoberta de dado sensível nos buckets de dados. Pago: por bucket da conta e por GB inspecionado."
  type        = bool
  default     = false
}

variable "macie_amostragem_percentual" {
  description = "Percentual dos objetos dos buckets de dados que o job do Macie inspeciona (1 a 100). O job cobra por GB inspecionado: em volume de produção, reduzir."
  type        = number
  default     = 100

  validation {
    condition     = var.macie_amostragem_percentual >= 1 && var.macie_amostragem_percentual <= 100 && floor(var.macie_amostragem_percentual) == var.macie_amostragem_percentual
    error_message = "Informe um percentual inteiro entre 1 e 100."
  }
}

variable "habilitar_trilha_dados" {
  description = "Cria a trilha do CloudTrail com os eventos de dados do S3 dos buckets de dados e o bucket de auditoria que a recebe. Pago: por evento de dados entregue."
  type        = bool
  default     = false
}

variable "auditoria_retencao_dias" {
  description = "Dias que os registros da trilha ficam no bucket de auditoria antes de serem apagados."
  type        = number
  default     = 365

  validation {
    condition     = var.auditoria_retencao_dias >= 1 && floor(var.auditoria_retencao_dias) == var.auditoria_retencao_dias
    error_message = "Informe um número inteiro de dias, um ou maior."
  }
}

variable "habilitar_guardduty" {
  description = "Liga o Amazon GuardDuty na conta, com a proteção do S3. Pago: por evento analisado. Só existe um detector por conta e região."
  type        = bool
  default     = false
}

locals {
  # ARNs montados pelo nome (e não lidos dos recursos) para serem conhecidos já no plano: é o
  # que deixa o teste do Terraform conferir o que a trilha registra.
  # Os buckets que guardam dado: o landing e os das camadas.
  arns_dos_buckets_de_dados = [for n in sort(keys(local.nomes_dos_buckets)) : "arn:${local.particao}:s3:::${local.nomes_dos_buckets[n]}"]
  nome_trilha               = "${local.prefixo}-dados"
  arn_trilha                = "arn:${local.particao}:cloudtrail:${var.regiao}:${local.conta}:trail/${local.nome_trilha}"
  nome_auditoria            = "${local.prefixo}-auditoria-${local.conta}"
  arn_auditoria             = "arn:${local.particao}:s3:::${local.nome_auditoria}"
  # Role que o próprio Macie cria na conta ao ser ligado (service-linked role).
  role_do_macie = "arn:${local.particao}:iam::${local.conta}:role/aws-service-role/macie.amazonaws.com/AWSServiceRoleForAmazonMacie"
}

# ---------------------------------------------------------------------------------------------
# 1) Amazon Macie
# Protege contra: dado pessoal ou credencial gravado no lake sem que ninguém saiba (o contrato de
# dados não prevê CPF nem cartão; o Macie confere). Ligado, ele também passa a vigiar os buckets
# da conta: avisa se algum ficar público, sem criptografia ou compartilhado com outra conta.
# ---------------------------------------------------------------------------------------------
resource "aws_macie2_account" "conta" {
  count  = var.habilitar_macie ? 1 : 0
  status = "ENABLED"
}

# Os buckets de dados são criptografados com a chave do domínio (SSE-KMS). O Macie só inspeciona um
# objeto se puder descriptografá-lo, e a única ação de KMS de que precisa é kms:Decrypt
# (Macie User Guide, "Allowing Macie to use a customer managed AWS KMS key").
# A documentação dá a permissão por um statement na política da chave; aqui ela é dada por uma
# concessão (grant) na mesma chave, porque a role do Macie só existe depois que o serviço é
# ligado, e uma política de chave não aceita principal que ainda não existe.
resource "aws_kms_grant" "macie" {
  count             = var.habilitar_macie ? 1 : 0
  name              = "${local.prefixo}-macie"
  key_id            = aws_kms_key.dominio.key_id
  grantee_principal = local.role_do_macie
  operations        = ["Decrypt"]

  depends_on = [aws_macie2_account.conta]
}

# Job de descoberta: roda uma vez, quando é criado, só nos buckets de dados. Não é agendado de
# propósito: o Macie cobra por GB inspecionado, e um job diário inspecionaria todo dia o volume
# novo. Para repetir a inspeção, recriar o job (terraform apply -replace) ou trocar para
# job_type = "SCHEDULED".
resource "aws_macie2_classification_job" "dados" {
  count               = var.habilitar_macie ? 1 : 0
  name                = "${local.prefixo}-dado-sensivel"
  description         = "Descoberta de dado sensivel nos buckets de dados do pipeline"
  job_type            = "ONE_TIME"
  sampling_percentage = var.macie_amostragem_percentual

  s3_job_definition {
    bucket_definitions {
      account_id = local.conta
      buckets    = [for n in sort(keys(local.nomes_dos_buckets)) : local.buckets[n].bucket]
    }
  }

  depends_on = [aws_macie2_account.conta, aws_kms_grant.macie]
}

# ---------------------------------------------------------------------------------------------
# 2) Trilha do CloudTrail com eventos de dados do S3
# Protege contra: não conseguir responder "quem leu, alterou ou apagou este objeto, e quando".
# Sem a trilha, o CloudTrail só guarda operações de administração (criar bucket, mudar política);
# leitura e escrita de objeto são "eventos de dados" e só são registrados se pedidos.
# ---------------------------------------------------------------------------------------------

# Bucket próprio para os registros: separado dos buckets de dados para que quem lê o dado não
# alcance (nem apague) a prova de quem leu.
resource "aws_s3_bucket" "auditoria" {
  #checkov:skip=CKV_AWS_18:Registro de acesso deste bucket exigiria um terceiro bucket; a trilha ja registra os buckets de dados, que e o ativo protegido.
  #checkov:skip=CKV_AWS_144:Replicacao entre regioes dobra o custo de armazenamento e nao e requisito; a integridade vem da validacao de arquivo de log.
  #checkov:skip=CKV_AWS_145:SSE-S3 de proposito; ver o comentario no recurso de criptografia abaixo.
  #checkov:skip=CKV2_AWS_62:Nenhum consumidor de notificacao de evento para os registros de auditoria.
  count  = var.habilitar_trilha_dados ? 1 : 0
  bucket = local.nome_auditoria
}

resource "aws_s3_bucket_public_access_block" "auditoria" {
  count                   = var.habilitar_trilha_dados ? 1 : 0
  bucket                  = aws_s3_bucket.auditoria[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Criptografia com chave gerenciada pelo S3 (SSE-S3), e não com a chave do domínio. Motivos:
# quem tem acesso à chave do domínio (os jobs) não deve ser quem protege a trilha, e para o
# CloudTrail gravar com SSE-KMS a política da chave teria de liberar o serviço
# (CloudTrail User Guide, "Encrypting CloudTrail log files ... with AWS KMS keys (SSE-KMS)").
# O registro não contém o dado: contém nome do objeto, quem acessou e quando.
# Evolução: uma chave KMS só da auditoria (custo fixo mensal por chave) e kms_key_id na trilha.
resource "aws_s3_bucket_server_side_encryption_configuration" "auditoria" {
  count  = var.habilitar_trilha_dados ? 1 : 0
  bucket = aws_s3_bucket.auditoria[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "auditoria" {
  count  = var.habilitar_trilha_dados ? 1 : 0
  bucket = aws_s3_bucket.auditoria[0].id
  versioning_configuration {
    status = "Enabled"
  }
}

# Sem isto o bucket cresceria para sempre. A versão antiga (que só existe se alguém sobrescrever
# ou apagar um registro) fica 30 dias, como nos outros buckets do pipeline.
resource "aws_s3_bucket_lifecycle_configuration" "auditoria" {
  count  = var.habilitar_trilha_dados ? 1 : 0
  bucket = aws_s3_bucket.auditoria[0].id

  rule {
    id     = "registros-expiram"
    status = "Enabled"
    filter {}
    expiration {
      days = var.auditoria_retencao_dias
    }
    noncurrent_version_expiration {
      noncurrent_days = 30
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.auditoria]
}

# Política do bucket: só TLS, e só o CloudTrail grava, e só em nome desta trilha.
# É a política da documentação (CloudTrail User Guide, "Amazon S3 bucket policy for CloudTrail"),
# com a condição aws:SourceArn que ela recomenda: sem a condição, uma trilha de outra conta
# poderia gravar neste bucket.
data "aws_iam_policy_document" "auditoria" {
  statement {
    sid       = "NegarSemTLS"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [local.arn_auditoria, "${local.arn_auditoria}/*"]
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
  statement {
    sid       = "CloudTrailConfereOBucket"
    actions   = ["s3:GetBucketAcl"]
    resources = [local.arn_auditoria]
    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceArn"
      values   = [local.arn_trilha]
    }
  }
  statement {
    sid       = "CloudTrailGravaOsRegistros"
    actions   = ["s3:PutObject"]
    resources = ["${local.arn_auditoria}/AWSLogs/${local.conta}/*"]
    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceArn"
      values   = [local.arn_trilha]
    }
    condition {
      test     = "StringEquals"
      variable = "s3:x-amz-acl"
      values   = ["bucket-owner-full-control"]
    }
  }
}

resource "aws_s3_bucket_policy" "auditoria" {
  count  = var.habilitar_trilha_dados ? 1 : 0
  bucket = aws_s3_bucket.auditoria[0].id
  policy = data.aws_iam_policy_document.auditoria.json

  depends_on = [aws_s3_bucket_public_access_block.auditoria]
}

resource "aws_cloudtrail" "dados" {
  #checkov:skip=CKV_AWS_67:Trilha de uma regiao de proposito; os buckets de dados so existem nesta regiao e a trilha so registra os objetos dele.
  #checkov:skip=CKV_AWS_35:Registros com SSE-S3 de proposito; ver o comentario na criptografia do bucket de auditoria.
  #checkov:skip=CKV2_AWS_10:Sem copia para o CloudWatch Logs; cobraria a ingestao de cada evento de dados. Consulta pelo Athena sobre o bucket.
  #checkov:skip=CKV_AWS_252:Sem topico SNS por arquivo entregue; nenhum consumidor. Os alertas do pipeline saem pelo EventBridge.
  count          = var.habilitar_trilha_dados ? 1 : 0
  name           = local.nome_trilha
  s3_bucket_name = aws_s3_bucket.auditoria[0].id

  # Arquivo de resumo assinado a cada hora: permite provar que nenhum registro foi alterado ou
  # apagado depois de entregue (CloudTrail User Guide, "Validating CloudTrail log file integrity").
  enable_log_file_validation = true

  # Só esta região e só eventos de dados: a trilha existe para os buckets de dados, não para
  # auditar a conta inteira (isso é papel de uma trilha da organização).
  is_multi_region_trail         = false
  include_global_service_events = false

  # Seletor avançado: só objetos dos buckets de dados. O ARN termina em "/" porque o ARN de um
  # objeto é "<arn do bucket>/<chave>" (CloudTrail User Guide, "Logging data events", exemplo
  # "Log all Amazon S3 events for an Amazon S3 bucket by using advanced event selectors").
  # Sem o filtro, a trilha registraria (e cobraria) todos os buckets da conta.
  advanced_event_selector {
    name = "Objetos dos buckets de dados"
    field_selector {
      field  = "eventCategory"
      equals = ["Data"]
    }
    field_selector {
      field  = "resources.type"
      equals = ["AWS::S3::Object"]
    }
    field_selector {
      field       = "resources.ARN"
      starts_with = [for arn in local.arns_dos_buckets_de_dados : "${arn}/"]
    }
  }

  # O CloudTrail confere a política do bucket ao criar a trilha.
  depends_on = [aws_s3_bucket_policy.auditoria]
}

# ---------------------------------------------------------------------------------------------
# 3) Amazon GuardDuty com proteção do S3
# Protege contra: uso indevido de credencial válida (leitura em massa, acesso de origem incomum,
# desligamento de proteção do bucket). O Macie diz ONDE está o dado sensível; a trilha guarda
# QUEM acessou; o GuardDuty avisa quando o acesso é suspeito.
# A proteção do S3 analisa os eventos de dados do S3 por conta própria: não depende da trilha
# acima estar ligada (GuardDuty User Guide, "GuardDuty S3 Protection").
# ---------------------------------------------------------------------------------------------
resource "aws_guardduty_detector" "conta" {
  #checkov:skip=CKV2_AWS_3:A verificacao pede a configuracao do GuardDuty pela organizacao (AWS Organizations); este modulo cuida de uma conta so, sem acesso a conta de gerenciamento.
  count  = var.habilitar_guardduty ? 1 : 0
  enable = true
}

resource "aws_guardduty_detector_feature" "s3" {
  count       = var.habilitar_guardduty ? 1 : 0
  detector_id = aws_guardduty_detector.conta[0].id
  name        = "S3_DATA_EVENTS"
  status      = "ENABLED"
}

# ---------------------------------------------------------------------------------------------
# Achado do Macie ou do GuardDuty -> mesmo tópico de alertas do pipeline.
# Detecção que ninguém lê não protege: os dois serviços publicam cada achado no EventBridge
# ("Macie Finding" e "GuardDuty Finding") e a regra abaixo entrega ao tópico SNS, que já aceita
# publicações do EventBridge (observability.tf).
# ---------------------------------------------------------------------------------------------
resource "aws_cloudwatch_event_rule" "achado_de_seguranca" {
  count       = var.habilitar_macie || var.habilitar_guardduty ? 1 : 0
  name        = "${local.prefixo}-achado-de-seguranca"
  description = "Achado do Amazon Macie ou do Amazon GuardDuty"
  event_pattern = jsonencode({
    source      = ["aws.macie", "aws.guardduty"]
    detail-type = ["Macie Finding", "GuardDuty Finding"]
  })
}

resource "aws_cloudwatch_event_target" "achado_de_seguranca" {
  count = var.habilitar_macie || var.habilitar_guardduty ? 1 : 0
  rule  = aws_cloudwatch_event_rule.achado_de_seguranca[0].name
  arn   = aws_sns_topic.alertas.arn
}

output "bucket_auditoria" {
  description = "Bucket com os registros da trilha de eventos de dados (vazio se a trilha está desligada)."
  value       = var.habilitar_trilha_dados ? local.nome_auditoria : ""
}

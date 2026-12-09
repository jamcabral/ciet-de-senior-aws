# Permissões a mais da role de deploy para o que infra/pipeline cria em security.tf (Macie,
# trilha do CloudTrail com o bucket de auditoria, GuardDuty) e em monitoring.tf (painel).
# Mesmo critério de permissions.tf: só as ações que o Terraform chama, presas ao nome ou ao
# prefixo do pipeline onde o serviço aceita.
#
# A parte do painel já foi exercitada pela esteira. A de Macie, trilha e GuardDuty é PONTO DE
# PARTIDA: os três estão desligados por variável, e no primeiro apply com um deles ligado o que
# faltar aparece como AccessDenied e entra aqui.
#
# A regra de eventos que leva os achados ao tópico de alertas não precisa de nada novo: tem o
# prefixo do pipeline e já está coberta por "RegrasDeEvento" em permissions.tf.
locals {
  arn_auditoria = "${local.arn}:s3:::${local.prefixo}-auditoria-${var.conta_id}"
  # Roles que os próprios serviços criam na conta quando são ligados (service-linked roles).
  role_do_macie     = "${local.arn}:iam::${var.conta_id}:role/aws-service-role/macie.amazonaws.com/AWSServiceRoleForAmazonMacie"
  role_do_guardduty = "${local.arn}:iam::${var.conta_id}:role/aws-service-role/guardduty.amazonaws.com/AWSServiceRoleForAmazonGuardDuty"
}

data "aws_iam_policy_document" "deploy_seguranca" {
  # --- Painel do CloudWatch ---
  statement {
    sid       = "PainelDoPipeline"
    actions   = ["cloudwatch:PutDashboard", "cloudwatch:GetDashboard", "cloudwatch:DeleteDashboards"]
    resources = ["${local.arn}:cloudwatch::${var.conta_id}:dashboard/${local.prefixo}-*"] # o ARN de painel não tem região
  }

  # --- Bucket de auditoria (recebe os registros da trilha) ---
  # Só configuração do bucket. O recurso é o bucket, sem "/*": a role de deploy cria e configura,
  # mas não lê, não grava e não apaga os registros de auditoria.
  statement {
    sid = "BucketDeAuditoria"
    actions = [
      "s3:CreateBucket", "s3:DeleteBucket", "s3:ListBucket", "s3:Get*",
      "s3:PutBucketPolicy", "s3:DeleteBucketPolicy", "s3:PutBucketPublicAccessBlock",
      "s3:PutEncryptionConfiguration", "s3:PutBucketVersioning", "s3:PutLifecycleConfiguration",
      "s3:PutBucketTagging",
    ]
    resources = [local.arn_auditoria]
  }

  # --- Trilha do CloudTrail ---
  statement {
    sid = "TrilhaDeEventosDeDados"
    actions = [
      "cloudtrail:CreateTrail", "cloudtrail:UpdateTrail", "cloudtrail:DeleteTrail",
      "cloudtrail:GetTrail", "cloudtrail:GetTrailStatus", "cloudtrail:StartLogging", "cloudtrail:StopLogging",
      "cloudtrail:PutEventSelectors", "cloudtrail:GetEventSelectors",
      "cloudtrail:AddTags", "cloudtrail:RemoveTags", "cloudtrail:ListTags",
    ]
    resources = ["${local.arn}:cloudtrail:${local.regiao_conta}:trail/${local.prefixo}-*"]
  }
  statement {
    sid       = "DescreverTrilhas" # leitura; não aceita restrição por recurso
    actions   = ["cloudtrail:DescribeTrails"]
    resources = ["*"]
  }

  # --- Amazon Macie ---
  # Ligar o serviço e consultar a sessão são ações da conta: não aceitam restrição por recurso.
  statement {
    sid       = "LigarOMacie"
    actions   = ["macie2:EnableMacie", "macie2:DisableMacie", "macie2:GetMacieSession", "macie2:UpdateMacieSession", "macie2:ListClassificationJobs"]
    resources = ["*"]
  }
  statement {
    sid = "JobDeDescobertaDoMacie"
    actions = [
      "macie2:CreateClassificationJob", "macie2:DescribeClassificationJob", "macie2:UpdateClassificationJob",
      "macie2:TagResource", "macie2:UntagResource", "macie2:ListTagsForResource",
    ]
    resources = ["${local.arn}:macie2:${local.regiao_conta}:classification-job/*"]
  }
  # Concessão (grant) para o Macie descriptografar os buckets de dados. A condição prende a
  # concessão a quem a recebe (a role do Macie) e ao que ela libera (só Decrypt): a role de
  # deploy não consegue usar esta permissão para dar a chave a outra identidade.
  statement {
    sid       = "ConcederAChaveSoAoMacie"
    actions   = ["kms:CreateGrant"]
    resources = ["${local.arn}:kms:${local.regiao_conta}:key/*"]
    condition {
      test     = "StringEquals"
      variable = "kms:GranteePrincipal"
      values   = [local.role_do_macie]
    }
    condition {
      test     = "ForAllValues:StringEquals"
      variable = "kms:GrantOperations"
      values   = ["Decrypt"]
    }
  }
  statement {
    sid       = "ConsultarERevogarConcessoes"
    actions   = ["kms:ListGrants", "kms:RevokeGrant"]
    resources = ["${local.arn}:kms:${local.regiao_conta}:key/*"]
  }

  # --- Amazon GuardDuty ---
  statement {
    sid = "DetectorDoGuardDuty"
    actions = [
      "guardduty:CreateDetector", "guardduty:UpdateDetector", "guardduty:DeleteDetector", "guardduty:GetDetector",
      "guardduty:TagResource", "guardduty:UntagResource", "guardduty:ListTagsForResource",
    ]
    resources = ["${local.arn}:guardduty:${local.regiao_conta}:detector/*"]
  }
  statement {
    sid       = "ListarDetectores" # leitura; não aceita restrição por recurso
    actions   = ["guardduty:ListDetectors"]
    resources = ["*"]
  }

  # --- Roles criadas pelos próprios serviços ---
  # Macie e GuardDuty criam a própria role na conta quando são ligados, e quem liga precisa
  # poder criá-la (Macie User Guide, "AWS managed policies for Macie"; GuardDuty User Guide,
  # "Service-linked role permissions for GuardDuty"). Só essas duas roles, só para esses dois
  # serviços. Elas ficam fora do prefixo do pipeline e não podem ser assumidas por ninguém além
  # do próprio serviço.
  statement {
    sid       = "RolesDosServicosDeSeguranca"
    actions   = ["iam:CreateServiceLinkedRole"]
    resources = [local.role_do_macie, local.role_do_guardduty]
    condition {
      test     = "StringEquals"
      variable = "iam:AWSServiceName"
      values   = ["macie.amazonaws.com", "guardduty.amazonaws.com"]
    }
  }
  # A página do GuardDuty citada acima lista também estas duas ações, só na role do GuardDuty,
  # entre as permissões de quem liga o serviço.
  statement {
    sid       = "PoliticaDaRoleDoGuardDuty"
    actions   = ["iam:PutRolePolicy", "iam:DeleteRolePolicy"]
    resources = [local.role_do_guardduty]
  }
}

# Política gerenciada (e não embutida na role): as políticas embutidas de uma role somam no máximo
# 10.240 caracteres, e as cinco da role de deploy passam disso. Cada gerenciada pode ter até
# 6.144, e a role de deploy não consegue alterá-las (negação "NaoMexerEmPoliticasGerenciadas").
resource "aws_iam_policy" "deploy_seguranca" {
  name        = "${local.prefixo}-deploy-seguranca-e-monitoramento"
  description = "Role de deploy: painel, auditoria, Macie e GuardDuty"
  policy      = data.aws_iam_policy_document.deploy_seguranca.json
}

resource "aws_iam_role_policy_attachment" "deploy_seguranca" {
  role       = aws_iam_role.deploy.name
  policy_arn = aws_iam_policy.deploy_seguranca.arn
}

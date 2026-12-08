# O GitHub Actions entra na conta por OIDC: troca um token assinado pelo GitHub por credenciais
# temporárias. Não existe chave de acesso guardada no GitHub.
# IAM User Guide, "Create a role for OpenID Connect federation"; Prescriptive Guidance
# (Terraform AWS Provider, "Security best practices").
resource "aws_iam_openid_connect_provider" "github" {
  count          = var.criar_provedor_oidc ? 1 : 0
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

locals {
  provedor_oidc = "${local.arn}:iam::${var.conta_id}:oidc-provider/token.actions.githubusercontent.com"
}

# Quem pode assumir a role: só este repositório, só no ambiente do GitHub com o nome deste
# ambiente e só a partir da branch de deploy (hml em homologação, main em produção). A role de
# hml não serve para prd, e vice-versa, porque cada uma existe em uma conta e confia em um
# ambiente e em uma branch diferentes.
data "aws_iam_policy_document" "confianca_github" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [local.provedor_oidc]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:${var.repositorio_github}:environment:${var.ambiente}"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:ref"
      values   = ["refs/heads/${var.branch_de_deploy}"]
    }
  }
}

resource "aws_iam_role" "deploy" {
  name                 = "${local.prefixo}-deploy"
  description          = "Assumida pelo GitHub Actions (OIDC) para implantar o pipeline em ${var.ambiente}"
  assume_role_policy   = data.aws_iam_policy_document.confianca_github.json
  max_session_duration = 7200 # a validação em homologação roda dezoito execuções de job: mais de uma hora

  depends_on = [aws_iam_openid_connect_provider.github]
}

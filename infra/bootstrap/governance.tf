# Governança: o que a conta precisa para o módulo principal (infra/pipeline/governance.tf) ligar
# o AWS Lake Formation em modo híbrido.
#
# 1) Configuração do Lake Formation na conta:
#    - a role de deploy é administradora do Lake Formation: só um administrador cria etiquetas
#      (LF-Tags), concede permissões e inclui perfis no modo híbrido (Lake Formation Developer
#      Guide, "Hybrid access mode considerations and limitations");
#    - databases e tabelas novos continuam recebendo o grupo IAMAllowedPrincipals: é o que
#      mantém o acesso por IAM dos jobs. Sem isso, o que os jobs criam ficaria só sob o Lake
#      Formation e eles perderiam o acesso.
#    A configuração é única por conta: se a conta já tiver administradores do Lake Formation,
#    informe-os em administradores_lake_formation para não removê-los.
#
# Limite conhecido: um administrador do Lake Formation pode conceder a si mesmo a leitura de
# qualquer tabela. Vale o que já vale para o restante das permissões da role de deploy: a
# barreira contra mudança maliciosa é o merge na main e a conferência da esteira contra hml.
variable "administradores_lake_formation" {
  description = "ARNs de usuários ou roles que continuam administradores do Lake Formation, além da role de deploy."
  type        = list(string)
  default     = []
}

resource "aws_lakeformation_data_lake_settings" "conta" {
  # ARN montado por convenção (e não lido da role) para ser conhecido já no plano.
  admins = concat(["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-deploy"], var.administradores_lake_formation)

  create_database_default_permissions {
    permissions = ["ALL"]
    principal   = "IAM_ALLOWED_PRINCIPALS"
  }
  create_table_default_permissions {
    permissions = ["ALL"]
    principal   = "IAM_ALLOWED_PRINCIPALS"
  }

  depends_on = [aws_iam_role.deploy]
}

# 2) Permissões de IAM da role de deploy para o que o módulo principal cria. As ações do Lake
#    Formation não aceitam restrição por recurso. Exercitado pela esteira nas duas contas.
data "aws_iam_policy_document" "deploy_governanca" {
  statement {
    sid = "LakeFormationDoPipeline"
    actions = [
      "lakeformation:RegisterResource", "lakeformation:DeregisterResource", "lakeformation:DescribeResource",
      "lakeformation:UpdateResource", "lakeformation:ListResources",
      "lakeformation:CreateLFTag", "lakeformation:UpdateLFTag", "lakeformation:DeleteLFTag",
      "lakeformation:GetLFTag", "lakeformation:ListLFTags",
      "lakeformation:AddLFTagsToResource", "lakeformation:RemoveLFTagsFromResource", "lakeformation:GetResourceLFTags",
      "lakeformation:GrantPermissions", "lakeformation:RevokePermissions", "lakeformation:ListPermissions",
      "lakeformation:CreateLakeFormationOptIn", "lakeformation:DeleteLakeFormationOptIn",
      "lakeformation:ListLakeFormationOptIns",
      "lakeformation:GetDataLakeSettings",
    ]
    resources = ["*"]
  }
  # Entregar ao Lake Formation a role com que ele acessa o warehouse (registro do local).
  statement {
    sid       = "EntregarRoleAoLakeFormation"
    actions   = ["iam:PassRole"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-lake-formation"]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["lakeformation.amazonaws.com"]
    }
  }
  # Otimizador de tabelas Iceberg do Glue Data Catalog (compactação, snapshots, órfãos).
  statement {
    sid = "OtimizadorDeTabelas"
    actions = [
      "glue:CreateTableOptimizer", "glue:UpdateTableOptimizer", "glue:DeleteTableOptimizer",
      "glue:GetTableOptimizer", "glue:ListTableOptimizerRuns",
    ]
    resources = concat(
      ["${local.arn}:glue:${local.regiao_conta}:catalog"],
      [for c in local.camadas : "${local.arn}:glue:${local.regiao_conta}:database/${c}"],
      [for c in local.camadas : "${local.arn}:glue:${local.regiao_conta}:table/${c}/*"],
    )
  }
}

# Política gerenciada (e não embutida na role): as políticas embutidas de uma role somam no máximo
# 10.240 caracteres, e as cinco da role de deploy passam disso. Cada gerenciada pode ter até
# 6.144, e a role de deploy não consegue alterá-las (negação "NaoMexerEmPoliticasGerenciadas").
resource "aws_iam_policy" "deploy_governanca" {
  name        = "${local.prefixo}-deploy-governanca"
  description = "Role de deploy: Lake Formation e otimizador de tabelas"
  policy      = data.aws_iam_policy_document.deploy_governanca.json
}

resource "aws_iam_role_policy_attachment" "deploy_governanca" {
  role       = aws_iam_role.deploy.name
  policy_arn = aws_iam_policy.deploy_governanca.arn
}

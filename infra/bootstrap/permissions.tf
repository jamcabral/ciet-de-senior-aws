# O que a role de deploy pode fazer. Tudo o que o módulo principal (infra/pipeline) cria tem o
# prefixo "saldo-contrato-<ambiente>"; a role só mexe em recursos com esse prefixo.
#
# Exercitado pela esteira nas duas contas. O Prescriptive Guidance manda começar restrito e abrir
# conforme a necessidade: o que faltou apareceu como AccessDenied no plan/apply e entrou aqui.
# Próximo passo: o IAM Access Analyzer gera a política a partir do que a role de fato chamou
# (CloudTrail), para apertar o que sobrou.
locals {
  regiao_conta = "${var.regiao}:${var.conta_id}"
  camadas      = ["bronze", "silver", "gold", "controle"]
  # Nomes dos buckets criados por infra/pipeline (storage.tf): um por camada do lakehouse (o
  # landing e um por database do catálogo) e o de artefatos.
  buckets_de_dados    = [for n in concat(["landing"], local.camadas) : "${local.prefixo}-${n}-${var.conta_id}"]
  buckets_do_pipeline = concat(local.buckets_de_dados, ["${local.prefixo}-artefatos-${var.conta_id}"])
  # ARN montado pelo nome (e não lido do recurso) para a política ser conhecida já no plano.
  arn_estado = "${local.arn}:s3:::${local.prefixo}-tfstate-${var.conta_id}"
}

data "aws_iam_policy_document" "deploy_infra" {
  statement {
    sid     = "EstadoDoTerraform"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"] # DeleteObject: arquivo de bloqueio (.tflock)
    # Só o estado do módulo principal. O estado desta base fica em outra chave (base/...), fora
    # do alcance da role de deploy.
    resources = [
      "${local.arn_estado}/saldo-contrato/${var.ambiente}/terraform.tfstate",
      "${local.arn_estado}/saldo-contrato/${var.ambiente}/terraform.tfstate.tflock",
    ]
  }
  statement {
    sid       = "ListarEstado"
    actions   = ["s3:ListBucket"]
    resources = [local.arn_estado]
  }

  # Só os buckets do pipeline, pelo nome. O bucket do estado tem o mesmo prefixo e fica
  # de fora: nele a role só alcança as duas chaves do statement "EstadoDoTerraform".
  statement {
    sid     = "BucketsDoPipeline"
    actions = ["s3:*"]
    resources = flatten([
      for bucket in local.buckets_do_pipeline : ["${local.arn}:s3:::${bucket}", "${local.arn}:s3:::${bucket}/*"]
    ])
  }

  # Criar chave e apelido não aceita restrição por nome; as demais ações de KMS valem para as
  # chaves da conta (a chave do domínio é a única criada pelo pipeline).
  statement {
    sid = "ChaveDoDominio"
    actions = [
      "kms:CreateKey", "kms:CreateAlias", "kms:DeleteAlias", "kms:UpdateAlias", "kms:ListAliases",
      "kms:DescribeKey", "kms:GetKeyPolicy", "kms:PutKeyPolicy", "kms:GetKeyRotationStatus",
      "kms:EnableKeyRotation", "kms:ListResourceTags", "kms:TagResource", "kms:UntagResource",
      "kms:ScheduleKeyDeletion", "kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey*",
    ]
    resources = ["*"]
  }

  statement {
    sid = "CatalogoDoPipeline"
    actions = [
      "glue:CreateDatabase", "glue:UpdateDatabase", "glue:DeleteDatabase", "glue:GetDatabase",
      "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:GetTags", "glue:TagResource", "glue:UntagResource",
    ]
    resources = concat(
      ["${local.arn}:glue:${local.regiao_conta}:catalog"],
      [for c in local.camadas : "${local.arn}:glue:${local.regiao_conta}:database/${c}"],
      [for c in local.camadas : "${local.arn}:glue:${local.regiao_conta}:table/${c}/*"],
    )
  }

  statement {
    sid = "JobsERegrasDeQualidade"
    actions = [
      "glue:CreateJob", "glue:UpdateJob", "glue:DeleteJob", "glue:GetJob", "glue:GetJobs",
      "glue:CreateDataQualityRuleset", "glue:UpdateDataQualityRuleset", "glue:DeleteDataQualityRuleset",
      "glue:GetDataQualityRuleset", "glue:ListDataQualityRulesets",
      "glue:GetTags", "glue:TagResource", "glue:UntagResource",
    ]
    resources = [
      "${local.arn}:glue:${local.regiao_conta}:job/${local.prefixo}-*",
      "${local.arn}:glue:${local.regiao_conta}:dataQualityRuleset/*",
    ]
  }

  # A role de deploy não roda job nem apaga tabela, em nenhum ambiente: a esteira só implanta.
  # Quem roda os jobs é a máquina de estados, o Airflow ou uma pessoa com o próprio acesso.

  # Em produção, a role de deploy administra os buckets de dados mas não lê, grava nem apaga
  # diretamente o que está dentro deles. É barreira contra acidente, não contra ataque: quem
  # administra um bucket pelo Terraform pode mudar a política e o ciclo de vida dele, apagar um
  # database do catálogo, e a esteira implanta o código dos jobs que leem o dado. O controle
  # contra isso é quem faz o merge na main e a conferência da esteira contra homologação.
  dynamic "statement" {
    for_each = var.ambiente == "prd" ? [1] : []
    content {
      sid       = "SemAcessoAoDadoDeProducao"
      effect    = "Deny"
      actions   = ["s3:GetObject*", "s3:PutObject*", "s3:DeleteObject*"]
      resources = [for bucket in local.buckets_de_dados : "${local.arn}:s3:::${bucket}/*"]
    }
  }
}

data "aws_iam_policy_document" "deploy_apoio" {
  # Roles dos jobs e da avaliação de qualidade: a role de deploy cria e entrega ao Glue, mas só
  # as que têm o prefixo do pipeline e só para o serviço Glue.
  statement {
    sid = "RolesDoPipeline"
    actions = [
      "iam:DeleteRole", "iam:GetRole", "iam:UpdateRole", "iam:UpdateAssumeRolePolicy",
      "iam:TagRole", "iam:UntagRole", "iam:ListRolePolicies", "iam:ListAttachedRolePolicies",
      "iam:ListInstanceProfilesForRole", "iam:GetRolePolicy",
    ]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-*"]
  }
  # Criar uma role ou mudar a permissão de uma só é aceito se a role levar o limite de permissões
  # (permissions_boundary.tf). Sem isto, a role de deploy poderia criar uma role com permissão total e
  # assumi-la, e as restrições desta política não valeriam nada.
  statement {
    sid       = "CriarEAlterarRolesSoComOLimite"
    actions   = ["iam:CreateRole", "iam:PutRolePolicy", "iam:DeleteRolePolicy", "iam:PutRolePermissionsBoundary"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-*"]
    condition {
      test     = "StringEquals"
      variable = "iam:PermissionsBoundary"
      values   = [local.arn_limite]
    }
  }
  # A role de deploy cria as roles do pipeline, mas não pode usá-las: sem isto, bastaria pôr a
  # si mesma na confiança de uma delas e assumi-la, para agir sem as negações desta política.
  statement {
    sid       = "NaoAssumirAsRolesDoPipeline"
    effect    = "Deny"
    actions   = ["sts:AssumeRole"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-*"]
  }
  statement {
    sid       = "NaoRetirarOLimite"
    effect    = "Deny"
    actions   = ["iam:DeleteRolePermissionsBoundary"]
    resources = ["*"]
  }
  statement {
    sid       = "EntregarRoleAoGlue"
    actions   = ["iam:PassRole"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-*"]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["glue.amazonaws.com", "states.amazonaws.com", "redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
    }
  }
  # A role de deploy não pode alterar a si mesma nem a própria permissão.
  statement {
    sid       = "NaoMexerNaRoleDeDeploy"
    effect    = "Deny"
    actions   = ["iam:*"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/${local.prefixo}-deploy"]
  }
  # Nem alterar o limite de permissões ou qualquer outra política gerenciada.
  statement {
    sid       = "NaoMexerEmPoliticasGerenciadas"
    effect    = "Deny"
    actions   = ["iam:CreatePolicy*", "iam:DeletePolicy*", "iam:SetDefaultPolicyVersion", "iam:AttachRolePolicy", "iam:DetachRolePolicy"]
    resources = ["*"]
  }

  statement {
    sid       = "LogsDosJobs"
    actions   = ["logs:*"]
    resources = ["${local.arn}:logs:${local.regiao_conta}:log-group:/aws-glue/jobs/${local.prefixo}/*"]
  }
  statement {
    sid       = "DescreverLogs"
    actions   = ["logs:DescribeLogGroups", "logs:DescribeMetricFilters"]
    resources = ["*"]
  }

  statement {
    sid = "MaquinaDeEstadosDoFechamento"
    actions = [
      "states:CreateStateMachine", "states:UpdateStateMachine", "states:DeleteStateMachine",
      "states:DescribeStateMachine", "states:ListStateMachineVersions", "states:ListTagsForResource",
      "states:TagResource", "states:UntagResource",
    ]
    resources = ["${local.arn}:states:${local.regiao_conta}:stateMachine:${local.prefixo}-*"]
  }
  statement {
    sid       = "ValidarDefinicaoDaMaquinaDeEstados" # só confere o texto da definição; não aceita restrição por recurso
    actions   = ["states:ValidateStateMachineDefinition"]
    resources = ["*"]
  }
  statement {
    sid       = "AlertasDoPipeline"
    actions   = ["sns:*"]
    resources = ["${local.arn}:sns:${local.regiao_conta}:${local.prefixo}-*"]
  }
  statement {
    sid       = "RegrasDeEvento"
    actions   = ["events:*"]
    resources = ["${local.arn}:events:${local.regiao_conta}:rule/${local.prefixo}-*"]
  }
  statement {
    sid       = "AlarmesDoPipeline"
    actions   = ["cloudwatch:PutMetricAlarm", "cloudwatch:DeleteAlarms", "cloudwatch:DescribeAlarms", "cloudwatch:ListTagsForResource", "cloudwatch:TagResource", "cloudwatch:UntagResource"]
    resources = ["${local.arn}:cloudwatch:${local.regiao_conta}:alarm:${local.prefixo}-*"]
  }
}

# Política gerenciada (e não embutida na role): as políticas embutidas de uma role somam no máximo
# 10.240 caracteres, e as cinco da role de deploy passam disso. Cada gerenciada pode ter até
# 6.144, e a role de deploy não consegue alterá-las (negação "NaoMexerEmPoliticasGerenciadas").
resource "aws_iam_policy" "deploy_infra" {
  name        = "${local.prefixo}-deploy-infraestrutura"
  description = "Role de deploy: buckets, chave, catalogo, jobs e regras de qualidade do pipeline"
  policy      = data.aws_iam_policy_document.deploy_infra.json
}

resource "aws_iam_role_policy_attachment" "deploy_infra" {
  role       = aws_iam_role.deploy.name
  policy_arn = aws_iam_policy.deploy_infra.arn
}

# Política gerenciada (e não embutida na role): as políticas embutidas de uma role somam no máximo
# 10.240 caracteres, e as cinco da role de deploy passam disso. Cada gerenciada pode ter até
# 6.144, e a role de deploy não consegue alterá-las (negação "NaoMexerEmPoliticasGerenciadas").
resource "aws_iam_policy" "deploy_apoio" {
  name        = "${local.prefixo}-deploy-roles-logs-e-alertas"
  description = "Role de deploy: roles do pipeline (com limite), logs, maquina de estados, alertas"
  policy      = data.aws_iam_policy_document.deploy_apoio.json
}

resource "aws_iam_role_policy_attachment" "deploy_apoio" {
  role       = aws_iam_role.deploy.name
  policy_arn = aws_iam_policy.deploy_apoio.arn
}

# Consumo por SQL (Redshift Serverless): a role de deploy cria o namespace, o workgroup e os
# limites de custo, na região do pipeline. Os identificadores são gerados pelo serviço, por isso
# o recurso é a região inteira da conta. A rede é só leitura: o workgroup usa a VPC padrão.
data "aws_iam_policy_document" "deploy_consumo" {
  statement {
    sid       = "RedshiftServerlessDeConsumo"
    actions   = ["redshift-serverless:*"]
    resources = ["${local.arn}:redshift-serverless:${local.regiao_conta}:*"]
  }
  statement {
    sid = "LerARedeDoWorkgroup"
    actions = [
      "ec2:DescribeVpcs", "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups", "ec2:DescribeAvailabilityZones",
      "ec2:DescribeVpcAttribute", "ec2:DescribeAddresses", "ec2:DescribeInternetGateways", "ec2:DescribeAccountAttributes",
      "ec2:DescribeNetworkInterfaces", "ec2:DescribeVpcEndpoints",
    ]
    resources = ["*"]
  }
  # O namespace é criptografado com a chave do domínio: o Redshift acessa a chave por concessões
  # (grants) criadas em nome de quem cria o namespace e o workgroup. Só concessões pedidas por um
  # serviço da AWS, como a documentação recomenda (Amazon Redshift Management Guide, "Authorizing
  # use of an AWS KMS customer managed key"; condição kms:GrantIsForAWSResource). As demais ações
  # de KMS que o Redshift exige de quem chama (Encrypt, Decrypt, GenerateDataKey, DescribeKey) já
  # estão em "ChaveDoDominio".
  statement {
    sid       = "ChaveDoDominioNoRedshift"
    actions   = ["kms:CreateGrant"]
    resources = ["${local.arn}:kms:${local.regiao_conta}:key/*"]
    condition {
      test     = "Bool"
      variable = "kms:GrantIsForAWSResource"
      values   = ["true"]
    }
  }
  # Esquemas externos de consumo: o Terraform executa o SQL (CREATE EXTERNAL SCHEMA e GRANT USAGE)
  # pela Data API do Redshift, com a identidade desta role, que é superusuária do banco por ter
  # criado o namespace. A credencial temporária do banco vem de redshift-serverless:GetCredentials
  # (já coberta acima). ExecuteStatement aceita o workgroup como recurso; DescribeStatement, não
  # (Service Authorization Reference, "Actions, resources, and condition keys for Amazon Redshift
  # Data API"). Consequência a conhecer: por esse caminho a role de deploy consegue consultar o
  # que os esquemas externos expõem (a gold e o controle, pelo perfil de leitura).
  statement {
    sid       = "ExecutarSqlNoRedshiftDeConsumo"
    actions   = ["redshift-data:ExecuteStatement"]
    resources = ["${local.arn}:redshift-serverless:${local.regiao_conta}:workgroup/*"]
  }
  statement {
    sid       = "AcompanharOSqlExecutado"
    actions   = ["redshift-data:DescribeStatement"]
    resources = ["*"]
  }
  # Na primeira vez, o serviço cria a própria role vinculada (AWSServiceRoleForRedshift).
  statement {
    sid       = "RoleVinculadaDoRedshift"
    actions   = ["iam:CreateServiceLinkedRole"]
    resources = ["${local.arn}:iam::${var.conta_id}:role/aws-service-role/redshift.amazonaws.com/*"]
    condition {
      test     = "StringEquals"
      variable = "iam:AWSServiceName"
      values   = ["redshift.amazonaws.com"]
    }
  }
}

# A descrição não muda quando a política ganha ações: mudar a descrição obriga a recriar a política
# (e a desanexá-la da role por um instante). Hoje ela cobre também os esquemas externos.
resource "aws_iam_policy" "deploy_consumo" {
  name        = "${local.prefixo}-deploy-consumo"
  description = "Role de deploy: Redshift Serverless de consumo (namespace, workgroup e limites)"
  policy      = data.aws_iam_policy_document.deploy_consumo.json
}

resource "aws_iam_role_policy_attachment" "deploy_consumo" {
  role       = aws_iam_role.deploy.name
  policy_arn = aws_iam_policy.deploy_consumo.arn
}

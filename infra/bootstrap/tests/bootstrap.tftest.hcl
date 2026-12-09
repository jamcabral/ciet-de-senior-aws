# Testes da base da conta, só com "plan": sem conta, com credenciais de mentira e sem nenhuma
# chamada à AWS. O provedor verdadeiro é usado para que as políticas sejam montadas de verdade
# e o teste possa ler o que está escrito nelas.
# Rodar: make tf-test

provider "aws" {
  region                      = "sa-east-1"
  access_key                  = "teste"
  secret_key                  = "teste"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
}

variables {
  conta_id             = "111122223333"
  repositorio_github   = "dono/repositorio"
  orcamento_mensal_usd = 30
  email_orcamento      = "alguem@example.com"
}

run "role_de_homologacao" {
  command = plan

  variables {
    ambiente         = "hml"
    branch_de_deploy = "hml"
  }

  assert {
    condition     = aws_iam_role.deploy.name == "saldo-contrato-hml-deploy"
    error_message = "Nome da role de deploy."
  }

  assert {
    condition     = aws_s3_bucket.estado.bucket == "saldo-contrato-hml-tfstate-111122223333"
    error_message = "O bucket do estado fica na conta do ambiente."
  }

  assert {
    condition     = aws_budgets_budget.mensal.limit_amount == "30"
    error_message = "Limite do orçamento."
  }

  # Quem pode assumir a role: este repositório, o ambiente hml do GitHub e a branch hml.
  assert {
    condition = jsondecode(data.aws_iam_policy_document.confianca_github.json).Statement[0].Condition.StringEquals == {
      "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
      "token.actions.githubusercontent.com:sub" = "repo:dono/repositorio:environment:hml"
      "token.actions.githubusercontent.com:ref" = "refs/heads/hml"
    }
    error_message = "A confiança da role de deploy deve prender repositório, ambiente e branch."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : alltrue([
        for acao in flatten([s.Action]) : !contains(["glue:StartJobRun", "glue:DeleteTable"], acao)
      ])
    ])
    error_message = "A role de deploy de hml não roda jobs nem apaga tabelas: a esteira só implanta."
  }

  assert {
    condition     = !contains([for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : s.Sid], "SemAcessoAoDadoDeProducao")
    error_message = "A negação de acesso ao dado é só de produção."
  }
}

run "role_de_producao" {
  command = plan

  variables {
    ambiente = "prd"
  }

  assert {
    condition     = jsondecode(data.aws_iam_policy_document.confianca_github.json).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == "repo:dono/repositorio:environment:prd"
    error_message = "A role de prd só confia no ambiente prd do GitHub."
  }

  # Em produção a esteira não roda job, não apaga tabela e não toca no dado.
  assert {
    condition = alltrue([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : alltrue([
        for acao in flatten([s.Action]) : !contains(["glue:StartJobRun", "glue:DeleteTable"], acao)
      ])
    ])
    error_message = "A role de deploy de prd não pode rodar jobs nem apagar tabelas."
  }

  assert {
    condition = one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : s.Effect
      if s.Sid == "SemAcessoAoDadoDeProducao"
    ]) == "Deny"
    error_message = "A role de deploy de prd deve ter o acesso ao dado negado."
  }

  # A negação cobre o conteúdo dos cinco buckets de dados (o landing e os das camadas), e só eles.
  assert {
    condition = sort(one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : s.Resource
      if s.Sid == "SemAcessoAoDadoDeProducao"
    ])) == sort([for n in ["landing", "bronze", "silver", "gold", "controle"] : "arn:aws:s3:::saldo-contrato-prd-${n}-111122223333/*"])
    error_message = "Em prd, a role de deploy não lê, grava nem apaga o conteúdo de nenhum dos cinco buckets de dados."
  }

  # O limite de permissões das roles do pipeline alcança os seis buckets do pipeline, e só eles.
  assert {
    condition = sort(one([
      for s in jsondecode(data.aws_iam_policy_document.limite.json).Statement : s.Resource
      if s.Sid == "DadosEArtefatosDoPipeline"
      ])) == sort(flatten([for n in ["landing", "bronze", "silver", "gold", "controle", "artefatos"] :
    ["arn:aws:s3:::saldo-contrato-prd-${n}-111122223333", "arn:aws:s3:::saldo-contrato-prd-${n}-111122223333/*"]]))
    error_message = "O limite de permissões cobre os buckets das camadas e o de artefatos, pelo nome."
  }

  assert {
    condition     = jsondecode(data.aws_iam_policy_document.confianca_github.json).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:ref"] == "refs/heads/main"
    error_message = "A role de prd só aceita a branch main."
  }

  # O estado desta base fica fora do alcance da role de deploy. Todo recurso de S3 que aparece
  # num statement Allow tem de estar nesta lista fechada: os buckets do pipeline, as duas
  # chaves do estado do módulo principal e o próprio bucket do estado (só para listar).
  assert {
    condition = alltrue(flatten([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : [
        for recurso in flatten([s.Resource]) : contains([
          "arn:aws:s3:::saldo-contrato-prd-landing-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-landing-111122223333/*",
          "arn:aws:s3:::saldo-contrato-prd-bronze-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-bronze-111122223333/*",
          "arn:aws:s3:::saldo-contrato-prd-silver-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-silver-111122223333/*",
          "arn:aws:s3:::saldo-contrato-prd-gold-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-gold-111122223333/*",
          "arn:aws:s3:::saldo-contrato-prd-controle-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-controle-111122223333/*",
          "arn:aws:s3:::saldo-contrato-prd-artefatos-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-artefatos-111122223333/*",
          "arn:aws:s3:::saldo-contrato-prd-tfstate-111122223333",
          "arn:aws:s3:::saldo-contrato-prd-tfstate-111122223333/saldo-contrato/prd/terraform.tfstate",
          "arn:aws:s3:::saldo-contrato-prd-tfstate-111122223333/saldo-contrato/prd/terraform.tfstate.tflock",
        ], recurso) if startswith(recurso, "arn:aws:s3:::")
      ] if s.Effect == "Allow"
    ]))
    error_message = "Há um recurso de S3 fora da lista fechada numa permissão da role de deploy."
  }

  # Curinga total só no statement das chaves KMS (criar chave não aceita restrição por nome).
  assert {
    condition = alltrue([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement :
      !contains(flatten([s.Resource]), "*") if s.Effect == "Allow" && s.Sid != "ChaveDoDominio"
    ])
    error_message = "Só o statement das chaves pode usar recurso \"*\"."
  }

  assert {
    condition = one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : flatten([s.Action])
      if s.Sid == "ListarEstado"
    ]) == ["s3:ListBucket"]
    error_message = "No bucket do estado inteiro, a role de deploy só lista."
  }

  assert {
    condition = join(" ", sort(one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : s.Resource
      if s.Sid == "EstadoDoTerraform"
    ]))) == "arn:aws:s3:::saldo-contrato-prd-tfstate-111122223333/saldo-contrato/prd/terraform.tfstate arn:aws:s3:::saldo-contrato-prd-tfstate-111122223333/saldo-contrato/prd/terraform.tfstate.tflock"
    error_message = "No bucket do estado, a role de deploy só alcança o estado do módulo principal."
  }

  assert {
    condition = join(" ", sort(one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_infra.json).Statement : s.Resource
      if s.Sid == "BucketsDoPipeline"
    ]))) == "arn:aws:s3:::saldo-contrato-prd-artefatos-111122223333 arn:aws:s3:::saldo-contrato-prd-artefatos-111122223333/* arn:aws:s3:::saldo-contrato-prd-bronze-111122223333 arn:aws:s3:::saldo-contrato-prd-bronze-111122223333/* arn:aws:s3:::saldo-contrato-prd-controle-111122223333 arn:aws:s3:::saldo-contrato-prd-controle-111122223333/* arn:aws:s3:::saldo-contrato-prd-gold-111122223333 arn:aws:s3:::saldo-contrato-prd-gold-111122223333/* arn:aws:s3:::saldo-contrato-prd-landing-111122223333 arn:aws:s3:::saldo-contrato-prd-landing-111122223333/* arn:aws:s3:::saldo-contrato-prd-silver-111122223333 arn:aws:s3:::saldo-contrato-prd-silver-111122223333/*"
    error_message = "A role de deploy só administra os buckets das camadas (landing, bronze, silver, gold e controle) e o de artefatos."
  }

  # A role de deploy só cria ou altera role que leve o limite de permissões, e não pode retirá-lo.
  assert {
    condition = one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_apoio.json).Statement : s.Condition.StringEquals["iam:PermissionsBoundary"]
      if s.Sid == "CriarEAlterarRolesSoComOLimite"
    ]) == "arn:aws:iam::111122223333:policy/saldo-contrato-prd-limite"
    error_message = "Criar ou alterar role exige o limite de permissões."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(data.aws_iam_policy_document.deploy_apoio.json).Statement :
      !contains(flatten([s.Action]), "iam:CreateRole") && !contains(flatten([s.Action]), "iam:PutRolePolicy")
      if s.Effect == "Allow" && s.Sid != "CriarEAlterarRolesSoComOLimite"
    ])
    error_message = "Fora do statement com o limite, a role de deploy não pode criar role nem escrever política."
  }

  assert {
    condition     = contains([for s in jsondecode(data.aws_iam_policy_document.deploy_apoio.json).Statement : s.Sid if s.Effect == "Deny"], "NaoRetirarOLimite")
    error_message = "A role de deploy não pode retirar o limite de permissões de uma role."
  }

  assert {
    condition     = contains([for s in jsondecode(data.aws_iam_policy_document.deploy_apoio.json).Statement : s.Sid if s.Effect == "Deny" && flatten([s.Action]) == ["sts:AssumeRole"]], "NaoAssumirAsRolesDoPipeline")
    error_message = "A role de deploy não pode assumir as roles do pipeline."
  }

  # O envio da linhagem não aceita restrição por recurso: no limite, tem de estar com "*". Com
  # um ARN, o Glue nega o envio e a linhagem dos jobs se perde em silêncio.
  assert {
    condition = one([
      for s in jsondecode(data.aws_iam_policy_document.limite.json).Statement : s.Resource
      if contains(flatten([s.Action]), "glue:PostLineageEvent")
    ]) == "*"
    error_message = "glue:PostLineageEvent tem de estar no limite com recurso \"*\"."
  }

  # O limite não apaga tabela nem database e não muda a política do catálogo.
  assert {
    condition = alltrue(flatten([
      for s in jsondecode(data.aws_iam_policy_document.limite.json).Statement : [
        for acao in flatten([s.Action]) : !contains(["glue:*", "glue:DeleteTable", "glue:DeleteDatabase", "glue:PutResourcePolicy", "logs:*", "s3:*"], acao)
      ]
    ]))
    error_message = "O limite de permissões está mais largo do que o que os jobs usam."
  }

  # No limite não há STS, e de IAM só entregar a role de qualidade ao Glue (a máquina de estados
  # precisa disso para pedir a avaliação).
  assert {
    condition = alltrue(flatten([
      for s in jsondecode(data.aws_iam_policy_document.limite.json).Statement : [
        for acao in flatten([s.Action]) : !startswith(acao, "sts:") && acao != "*" && (!startswith(acao, "iam:") || s.Sid == "EntregarARoleDeQualidadeAoGlue")
      ]
    ]))
    error_message = "O limite de permissões não pode liberar STS, nem IAM além de entregar a role de qualidade."
  }

  assert {
    condition = one([
      for s in jsondecode(data.aws_iam_policy_document.limite.json).Statement :
      "${join(",", flatten([s.Action]))} ${join(",", flatten([s.Resource]))} ${s.Condition.StringEquals["iam:PassedToService"]}"
      if s.Sid == "EntregarARoleDeQualidadeAoGlue"
    ]) == "iam:PassRole arn:aws:iam::111122223333:role/saldo-contrato-prd-qualidade glue.amazonaws.com"
    error_message = "A única ação de IAM do limite é entregar a role de qualidade ao Glue."
  }
}

run "conta_invalida_e_recusada" {
  command = plan

  variables {
    ambiente = "prd"
    conta_id = "123"
  }

  expect_failures = [var.conta_id]
}

run "repositorio_sem_dono_e_recusado" {
  command = plan

  variables {
    ambiente           = "prd"
    repositorio_github = "so-o-nome"
  }

  expect_failures = [var.repositorio_github]
}

# Governança: a role de deploy administra o Lake Formation, e o que os jobs criam continua
# acessível por IAM (modo híbrido).
run "lake_formation_da_conta" {
  command = plan

  variables {
    ambiente                       = "prd"
    administradores_lake_formation = ["arn:aws:iam::111122223333:role/administracao"]
  }

  assert {
    condition     = contains(aws_lakeformation_data_lake_settings.conta.admins, "arn:aws:iam::111122223333:role/administracao") && length(aws_lakeformation_data_lake_settings.conta.admins) == 2
    error_message = "Os administradores já existentes do Lake Formation têm de ser mantidos, junto com a role de deploy."
  }

  assert {
    condition     = aws_lakeformation_data_lake_settings.conta.create_table_default_permissions[0].principal == "IAM_ALLOWED_PRINCIPALS" && aws_lakeformation_data_lake_settings.conta.create_database_default_permissions[0].principal == "IAM_ALLOWED_PRINCIPALS"
    error_message = "Tabelas e databases novos têm de manter o acesso por IAM (IAMAllowedPrincipals): os jobs dependem disso."
  }

  # A role de deploy só entrega ao Lake Formation a role de registro do warehouse.
  assert {
    condition = one([
      for s in jsondecode(data.aws_iam_policy_document.deploy_governanca.json).Statement :
      "${s.Resource} ${s.Condition.StringEquals["iam:PassedToService"]}" if s.Sid == "EntregarRoleAoLakeFormation"
    ]) == "arn:aws:iam::111122223333:role/saldo-contrato-prd-lake-formation lakeformation.amazonaws.com"
    error_message = "A role de deploy só pode entregar ao Lake Formation a role de registro do warehouse."
  }

  # O limite das roles do pipeline ganha só a leitura pelo Lake Formation, nada de administração.
  assert {
    condition = [
      for acao in flatten([for s in jsondecode(data.aws_iam_policy_document.limite.json).Statement : flatten([s.Action])]) : acao if startswith(acao, "lakeformation:")
    ] == ["lakeformation:GetDataAccess"]
    error_message = "No limite, a única ação do Lake Formation é pedir o acesso ao dado."
  }
}

# Limites de tamanho do IAM, que só apareceriam como erro no apply: política gerenciada até
# 6.144 caracteres (sem contar espaços).
run "tamanho_das_politicas_cabe_no_iam" {
  command = plan

  variables {
    ambiente = "hml"
  }

  assert {
    condition     = length(replace(data.aws_iam_policy_document.limite.json, "/\\s/", "")) < 6144
    error_message = "O limite de permissões passa do tamanho máximo de uma política gerenciada (6.144 caracteres)."
  }

  assert {
    condition = alltrue([
      for politica in [data.aws_iam_policy_document.deploy_infra.json, data.aws_iam_policy_document.deploy_apoio.json, data.aws_iam_policy_document.deploy_seguranca.json, data.aws_iam_policy_document.deploy_governanca.json, data.aws_iam_policy_document.deploy_consumo.json] :
      length(replace(politica, "/\\s/", "")) < 6144
    ])
    error_message = "Alguma política da role de deploy passa do tamanho máximo de uma política gerenciada (6.144 caracteres)."
  }

  # Redshift de consumo: a role de deploy só cria concessões de KMS pedidas por um serviço da AWS
  # (o Redshift, para usar a chave do domínio no namespace).
  assert {
    condition = alltrue([
      for st in jsondecode(data.aws_iam_policy_document.deploy_consumo.json).Statement :
      st.Condition.Bool["kms:GrantIsForAWSResource"] == "true" if contains(flatten([st.Action]), "kms:CreateGrant")
    ]) && contains([for st in jsondecode(data.aws_iam_policy_document.deploy_consumo.json).Statement : st.Sid], "ChaveDoDominioNoRedshift")
    error_message = "kms:CreateGrant na role de deploy só para concessões pedidas por serviço da AWS."
  }

  # Data API do Redshift: executar SQL só nos workgroups da conta e da região; nada de ler
  # resultado de consulta (GetStatementResult) nem de usar segredo.
  assert {
    condition = (
      one([for st in jsondecode(data.aws_iam_policy_document.deploy_consumo.json).Statement : st.Resource if st.Sid == "ExecutarSqlNoRedshiftDeConsumo"]) == "arn:aws:redshift-serverless:sa-east-1:111122223333:workgroup/*" &&
      join(",", sort(flatten([for st in jsondecode(data.aws_iam_policy_document.deploy_consumo.json).Statement : flatten([st.Action]) if startswith(flatten([st.Action])[0], "redshift-data:")]))) == "redshift-data:DescribeStatement,redshift-data:ExecuteStatement"
    )
    error_message = "A role de deploy só executa e acompanha SQL pela Data API, nos workgroups da própria conta."
  }

  # São cinco políticas gerenciadas anexadas (embutidas, somariam mais que os 10.240 do IAM).
  assert {
    condition     = aws_iam_policy.deploy_infra.name == "saldo-contrato-hml-deploy-infraestrutura" && aws_iam_role_policy_attachment.deploy_governanca.role == "saldo-contrato-hml-deploy"
    error_message = "As permissões da role de deploy são políticas gerenciadas anexadas."
  }
}

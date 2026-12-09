# Homologação: o plano gerado com os valores de envs/hml/terraform.tfvars (lidos pelo make tf-test).
# Provedor AWS simulado: nenhum acesso à conta, nenhuma credencial.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "111122223333"
    }
  }
  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
  # ARN da chave conhecido já no plano, para conferir que o namespace do Redshift usa a chave do domínio.
  mock_resource "aws_kms_key" {
    defaults = {
      arn = "arn:aws:kms:sa-east-1:111122223333:key/chave-do-dominio"
    }
    override_during = plan
  }
}

run "homologacao" {
  command = plan

  # Redshift de consumo: capacidade fixa, tempo máximo e corte de linhas por consulta, um único
  # limite de uso (o mensal, que desliga) e namespace com a chave do domínio.
  assert {
    condition = (
      aws_redshiftserverless_workgroup.consumo[0].base_capacity == 4 &&
      aws_redshiftserverless_workgroup.consumo[0].max_capacity == 4 &&
      aws_redshiftserverless_workgroup.consumo[0].publicly_accessible == false &&
      one([for p in aws_redshiftserverless_workgroup.consumo[0].config_parameter : p.parameter_value if p.parameter_key == "max_query_execution_time"]) == "750" &&
      aws_redshiftserverless_usage_limit.mensal[0].period == "monthly" &&
      aws_redshiftserverless_usage_limit.mensal[0].amount == 8 &&
      aws_redshiftserverless_usage_limit.mensal[0].breach_action == "deactivate" &&
      one([for p in aws_redshiftserverless_workgroup.consumo[0].config_parameter : p.parameter_value if p.parameter_key == "max_scan_row_count"]) == "50000000" &&
      aws_redshiftserverless_workgroup.consumo[0].price_performance_target[0].enabled == false &&
      aws_redshiftserverless_namespace.consumo[0].kms_key_id == aws_kms_key.dominio.arn
    )
    error_message = "O Redshift de consumo tem 4 RPUs fixos sem escalonamento por IA, 750 s e 50 milhões de linhas lidas por consulta, 8 RPU-hora por mês com desligamento, e a chave do domínio."
  }

  # Esquemas externos de consumo: gold e controle, pelo perfil contabilidade (Lake Formation), com
  # uso liberado a quem entra no workgroup. O SQL só roda de novo se o texto ou o workgroup mudar.
  assert {
    condition = (
      { for k, s in aws_redshiftdata_statement.esquema_externo : k => s.sql } == {
        controle = "CREATE EXTERNAL SCHEMA IF NOT EXISTS controle FROM DATA CATALOG DATABASE 'controle' IAM_ROLE 'arn:aws:iam::111122223333:role/saldo-contrato-hml-leitor-contabilidade'"
        gold     = "CREATE EXTERNAL SCHEMA IF NOT EXISTS gold FROM DATA CATALOG DATABASE 'gold' IAM_ROLE 'arn:aws:iam::111122223333:role/saldo-contrato-hml-leitor-contabilidade'"
      } &&
      { for k, s in aws_redshiftdata_statement.uso_do_esquema : k => s.sql } == {
        controle = "GRANT USAGE ON SCHEMA controle TO PUBLIC"
        gold     = "GRANT USAGE ON SCHEMA gold TO PUBLIC"
      } &&
      alltrue([for s in aws_redshiftdata_statement.esquema_externo : s.database == "consumo" && s.workgroup_name == "saldo-contrato-hml-consumo"]) &&
      keys(terraform_data.sql_de_consumo) == ["controle", "gold"] &&
      terraform_data.travas_por_consulta[0].input == { segundos = 750, linhas = 50000000 }
    )
    error_message = "Os esquemas externos gold e controle usam o perfil contabilidade e são criados pela Data API no banco consumo."
  }

  assert {
    condition     = alltrue([for j in aws_glue_job.job : j.execution_class == "FLEX"])
    error_message = "Em hml os jobs usam a capacidade ociosa (FLEX): não há horário para terminar."
  }

  assert {
    condition = (
      toset(keys(aws_s3_bucket_lifecycle_configuration.camada)) == toset(["bronze", "silver", "gold", "controle"]) &&
      alltrue([for c in aws_s3_bucket_lifecycle_configuration.camada : [for r in c.rule : r.id] == ["warehouse-expira", "warehouse-remove-marcador-de-exclusao"]]) &&
      [for r in aws_s3_bucket_lifecycle_configuration.landing.rule : r.id] == ["landing-esfria-sem-acesso-e-expira-em-15-anos"]
    )
    error_message = "Em hml cada bucket de camada deve ter as duas regras de expiração e nenhuma de Intelligent-Tiering; o landing, só a regra dele."
  }

  assert {
    condition     = alltrue([for c in aws_s3_bucket_lifecycle_configuration.camada : one([for r in c.rule : r.expiration[0].days if r.id == "warehouse-expira"]) == 7])
    error_message = "A expiração do warehouse em hml deve ser de 7 dias."
  }

  assert {
    condition     = alltrue([for c in aws_s3_bucket_lifecycle_configuration.camada : one([for r in c.rule : r.noncurrent_version_expiration[0].noncurrent_days if r.id == "warehouse-expira"]) == 7])
    error_message = "Em hml a versão antiga deve ser apagada em 7 dias."
  }

  assert {
    condition     = alltrue([for c in aws_s3_bucket_lifecycle_configuration.camada : one([for r in c.rule : r.expiration[0].expired_object_delete_marker if r.id == "warehouse-remove-marcador-de-exclusao"]) == true])
    error_message = "Em hml o marcador de exclusão que sobra deve ser removido."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.sem_fechamento.actions_enabled == false
    error_message = "Sem execução diária, o alarme de fechamento não deve notificar."
  }

  assert {
    condition     = aws_glue_job.job["silver"].name == "saldo-contrato-hml-silver" && aws_glue_job.job["silver"].glue_version == "6.1"
    error_message = "Os jobs de hml levam o ambiente no nome e rodam no Glue 6.1."
  }

  assert {
    condition     = alltrue([for j in aws_glue_job.job : j.number_of_workers == 4 && j.worker_type == "G.1X"])
    error_message = "Em hml os jobs têm teto de 4 workers G.1X (teste de 32 milhões de linhas)."
  }

  # O portão roda dentro do job de cada camada: os três publicam o resultado da avaliação. Pedir
  # uma avaliação ao serviço e entregar a role de qualidade continua sendo só do job de
  # reavaliação avulsa. A role de consumo (notebook) não avalia nem publica nada.
  assert {
    condition = (
      contains([for s in data.aws_iam_policy_document.job["qualidade"].statement : s.sid], "AvaliarComOGlueDataQuality") &&
      contains([for s in data.aws_iam_policy_document.job["qualidade"].statement : s.sid], "EntregarARoleDeQualidadeAoGlue") &&
      alltrue([for c in ["bronze", "silver", "gold"] : !contains(flatten([for s in data.aws_iam_policy_document.job[c].statement : s.actions]), "iam:PassRole")]) &&
      alltrue([for c in ["bronze", "silver", "gold"] : [for a in flatten([for s in data.aws_iam_policy_document.job[c].statement : s.actions]) : a if strcontains(a, "DataQuality")] == ["glue:PublishDataQuality"]]) &&
      !anytrue([for a in flatten([for s in data.aws_iam_policy_document.job["consumo"].statement : s.actions]) : strcontains(a, "DataQuality") || contains(["s3:PutObject", "s3:DeleteObject", "glue:CreateTable", "glue:UpdateTable"], a)])
    )
    error_message = "Os jobs de camada só publicam o resultado da avaliação; pedir avaliação e entregar role são do job de qualidade; a role de consumo só lê."
  }

  assert {
    condition     = alltrue([for c in ["bronze", "silver", "gold"] : aws_glue_job.job[c].default_arguments["--prefixo_regras"] == "saldo-contrato-hml"])
    error_message = "Os jobs de camada recebem o prefixo com que publicam o resultado do portão."
  }

  assert {
    condition     = aws_glue_job.job["bronze"].default_arguments["--limite_rejeitadas"] == "0.15" && aws_glue_job.job["qualidade"].default_arguments["--workers_avaliacao"] == "2"
    error_message = "A bronze recebe o limite de linhas rejeitadas; em hml a avaliação de qualidade usa o mínimo de workers."
  }

  # Linha rejeitada na bronze não entra no saldo do dia: qualquer uma avisa.
  assert {
    condition     = aws_cloudwatch_metric_alarm.linhas_rejeitadas.threshold == 0 && aws_cloudwatch_metric_alarm.linhas_rejeitadas.comparison_operator == "GreaterThanThreshold" && aws_cloudwatch_log_metric_filter.linhas_rejeitadas.metric_transformation[0].value == "$.linhas_rejeitadas"
    error_message = "Tem de haver alarme para qualquer linha rejeitada na bronze."
  }

  # Monitores de execução: sucesso do job não basta. Variação de volume e duração perto do limite.
  assert {
    condition = (
      aws_cloudwatch_metric_alarm.variacao_de_volume.threshold == 0.5 &&
      aws_cloudwatch_log_metric_filter.volume["VariacaoVolume"].metric_transformation[0].value == "$.variacao_volume" &&
      aws_cloudwatch_metric_alarm.duracao_perto_do_limite["silver"].threshold == 40 * 60 * 0.8 &&
      aws_cloudwatch_metric_alarm.duracao_perto_do_limite["qualidade"].dimensions["Job"] == "qualidade_job" &&
      length(aws_cloudwatch_metric_alarm.duracao_perto_do_limite) == 4
    )
    error_message = "Alarmes de variação de volume e de duração perto do limite de tempo de cada job."
  }

  # Um bucket por camada do lakehouse: o landing e um por database, e cada database do catálogo
  # aponta para a raiz do seu bucket (o Iceberg cria a tabela em <local do database>/<tabela>).
  assert {
    condition = (
      aws_s3_bucket.landing.bucket == "saldo-contrato-hml-landing-111122223333" &&
      { for c, b in local.bucket_da_camada : c => b.bucket } == { for c in ["bronze", "silver", "gold", "controle"] : c => "saldo-contrato-hml-${c}-111122223333" } &&
      alltrue([for c, d in aws_glue_catalog_database.camada : d.location_uri == "s3://saldo-contrato-hml-${c}-111122223333"]) &&
      toset(keys(local.buckets)) == toset(["landing", "artefatos", "bronze", "silver", "gold", "controle"])
    )
    error_message = "Cada camada (landing, bronze, silver, gold e controle) tem o seu bucket, e cada database aponta para o dele."
  }

  # Os apontamentos dos jobs: a origem no bucket do landing e o local padrão do catálogo no de controle.
  assert {
    condition = (
      aws_glue_job.job["bronze"].default_arguments["--caminho_origem"] == "s3://saldo-contrato-hml-landing-111122223333/fin_contabilidade_saldo_contrato/{ano}/{mes}/{dia}/" &&
      aws_glue_job.job["silver"].default_arguments["--caminho_cosif"] == "s3://saldo-contrato-hml-landing-111122223333/cosif_dominio/" &&
      alltrue([for j in aws_glue_job.job : j.default_arguments["--warehouse"] == "s3://saldo-contrato-hml-controle-111122223333"]) &&
      alltrue([for j in aws_glue_job.job : strcontains(j.default_arguments["--conf"], "spark.sql.catalog.glue_catalog.warehouse=s3://saldo-contrato-hml-controle-111122223333")])
    )
    error_message = "A bronze lê o arquivo do dia e a silver lê o domínio COSIF no bucket do landing; o local padrão do catálogo é o bucket de controle."
  }

  # Bloqueio público, criptografia, versionamento e política de TLS valem para todos os buckets.
  assert {
    condition = alltrue([
      for recurso in [aws_s3_bucket_public_access_block.todos, aws_s3_bucket_server_side_encryption_configuration.todos, aws_s3_bucket_versioning.todos, aws_s3_bucket_policy.somente_tls] :
      toset(keys(recurso)) == toset(keys(local.buckets))
    ])
    error_message = "Todo bucket do pipeline tem bloqueio de acesso público, criptografia com a chave do domínio, versionamento e política que exige TLS."
  }

  # As políticas das roles saem desta tabela: cada job só recebe os buckets das camadas listadas.
  assert {
    condition = (
      local.acessos["bronze"].le == [] && local.acessos["bronze"].escreve == ["bronze", "controle"] &&
      local.acessos["silver"].le == ["bronze"] && local.acessos["silver"].escreve == ["silver", "controle"] &&
      local.acessos["gold"].le == ["silver"] && local.acessos["gold"].escreve == ["gold", "controle"] &&
      local.acessos["gold"].landing == ""
    )
    error_message = "O job de cada camada só lê o bucket da camada anterior e só grava no da sua camada e no de controle; o da gold não lê o landing."
  }

  # O job de qualidade lê as três camadas e só escreve na tabela de controle.
  assert {
    condition     = local.acessos["qualidade"].escreve == ["controle"] && local.acessos["qualidade"].landing == ""
    error_message = "O job de qualidade não grava em nenhuma camada nem lê o landing."
  }

  assert {
    condition     = aws_iam_role.job["gold"].permissions_boundary == "arn:aws:iam::111122223333:policy/saldo-contrato-hml-limite" && aws_iam_role.qualidade.permissions_boundary == "arn:aws:iam::111122223333:policy/saldo-contrato-hml-limite"
    error_message = "Toda role do pipeline leva o limite de permissões criado pela base da conta."
  }
}

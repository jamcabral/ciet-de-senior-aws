# Segurança do lake (security.tf) e painel (monitoring.tf): o plano gerado com os valores de
# envs/hml/terraform.tfvars. Provedor AWS simulado: nenhum acesso à conta, nenhuma credencial.
# Rodar: terraform test -filter=tests/security_monitoring.tftest.hcl -var-file=envs/hml/terraform.tfvars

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
}

# Com as variáveis no padrão: nada pago é criado, e o painel existe.
run "padrao_nao_cria_servico_pago" {
  command = plan

  assert {
    condition     = length(aws_macie2_account.conta) == 0 && length(aws_macie2_classification_job.dados) == 0 && length(aws_kms_grant.macie) == 0
    error_message = "Por padrão o Macie fica desligado."
  }

  assert {
    condition     = length(aws_cloudtrail.dados) == 0 && length(aws_s3_bucket.auditoria) == 0 && length(aws_s3_bucket_policy.auditoria) == 0
    error_message = "Por padrão não há trilha nem bucket de auditoria."
  }

  assert {
    condition     = length(aws_guardduty_detector.conta) == 0 && length(aws_guardduty_detector_feature.s3) == 0
    error_message = "Por padrão o GuardDuty fica desligado."
  }

  assert {
    condition     = length(aws_cloudwatch_event_rule.achado_de_seguranca) == 0
    error_message = "Sem Macie nem GuardDuty, não há regra de achados."
  }

  assert {
    condition     = aws_cloudwatch_dashboard.fechamento.dashboard_name == "saldo-contrato-hml-fechamento"
    error_message = "O painel é sempre criado, com o prefixo do ambiente."
  }

  # O corpo do painel tem de ser JSON válido e conhecido já no plano.
  assert {
    condition     = length(jsondecode(aws_cloudwatch_dashboard.fechamento.dashboard_body).widgets) == 9
    error_message = "O painel tem nove gráficos."
  }

  # Os quatro jobs aparecem, pelo nome do ambiente, com as dimensões que a documentação lista para
  # as métricas de observabilidade.
  assert {
    condition = [
      for m in jsondecode(aws_cloudwatch_dashboard.fechamento.dashboard_body).widgets[0].properties.metrics :
      join(" ", slice(m, 0, 10)) if m[1] == "glue.error.ALL"
      ] == [
      "Glue glue.error.ALL JobName saldo-contrato-hml-bronze JobRunId ALL Type count ObservabilityGroup error",
      "Glue glue.error.ALL JobName saldo-contrato-hml-silver JobRunId ALL Type count ObservabilityGroup error",
      "Glue glue.error.ALL JobName saldo-contrato-hml-gold JobRunId ALL Type count ObservabilityGroup error",
      "Glue glue.error.ALL JobName saldo-contrato-hml-qualidade JobRunId ALL Type count ObservabilityGroup error",
    ]
    error_message = "O gráfico de erros deve trazer os quatro jobs do ambiente."
  }

  # As métricas dos filtros entram pelo namespace e nome definidos em observability.tf.
  assert {
    condition     = slice(jsondecode(aws_cloudwatch_dashboard.fechamento.dashboard_body).widgets[2].properties.metrics[0], 0, 2) == ["SaldoContrato/hml", "FracaoQuarentena"]
    error_message = "O gráfico de quarentena usa a métrica do filtro de métrica."
  }

  assert {
    condition     = slice(jsondecode(aws_cloudwatch_dashboard.fechamento.dashboard_body).widgets[3].properties.metrics[0], 0, 2) == ["SaldoContrato/hml", "DiaFechado"]
    error_message = "O gráfico de dias fechados usa a métrica do filtro de métrica."
  }

  # As linhas de referência da quarentena são os limites do alarme e do job.
  assert {
    condition     = [for a in jsondecode(aws_cloudwatch_dashboard.fechamento.dashboard_body).widgets[2].properties.annotations.horizontal : a.value] == [0.1, 0.15]
    error_message = "As linhas de referência devem ser o aviso (0,10) e o bloqueio (0,15)."
  }

  assert {
    condition     = jsondecode(aws_cloudwatch_dashboard.fechamento.dashboard_body).widgets[4].properties.metrics[0][3] == "arn:aws:states:sa-east-1:111122223333:stateMachine:saldo-contrato-hml-fechamento-diario"
    error_message = "As métricas do Step Functions são filtradas pela máquina de estados do fechamento."
  }

  assert {
    condition     = output.bucket_auditoria == ""
    error_message = "Sem trilha, a saída do bucket de auditoria fica vazia."
  }
}

# Com tudo ligado: os recursos aparecem com a configuração certa.
run "ligado_cria_com_a_configuracao_certa" {
  command = plan

  variables {
    habilitar_macie             = true
    macie_amostragem_percentual = 20
    habilitar_trilha_dados      = true
    habilitar_guardduty         = true
  }

  # --- Macie ---
  assert {
    condition     = aws_macie2_account.conta[0].status == "ENABLED"
    error_message = "O Macie deve ser ligado na conta."
  }

  assert {
    condition     = aws_macie2_classification_job.dados[0].job_type == "ONE_TIME" && aws_macie2_classification_job.dados[0].sampling_percentage == 20
    error_message = "O job do Macie roda uma vez, com a amostragem informada."
  }

  assert {
    condition     = aws_macie2_classification_job.dados[0].s3_job_definition[0].bucket_definitions[0].buckets == tolist([for n in ["bronze", "controle", "gold", "landing", "silver"] : "saldo-contrato-hml-${n}-111122223333"]) && aws_macie2_classification_job.dados[0].s3_job_definition[0].bucket_definitions[0].account_id == "111122223333"
    error_message = "O job do Macie inspeciona só os buckets de dados: o landing e os das camadas."
  }

  assert {
    condition     = aws_kms_grant.macie[0].operations == toset(["Decrypt"]) && aws_kms_grant.macie[0].grantee_principal == "arn:aws:iam::111122223333:role/aws-service-role/macie.amazonaws.com/AWSServiceRoleForAmazonMacie"
    error_message = "A role do Macie recebe só Decrypt na chave do domínio."
  }

  # --- Trilha ---
  assert {
    condition     = aws_cloudtrail.dados[0].name == "saldo-contrato-hml-dados" && aws_cloudtrail.dados[0].enable_log_file_validation == true
    error_message = "A trilha leva o prefixo do ambiente e valida a integridade dos arquivos de log."
  }

  assert {
    condition     = aws_cloudtrail.dados[0].is_multi_region_trail == false && aws_cloudtrail.dados[0].include_global_service_events == false
    error_message = "A trilha é só desta região e não registra serviços globais."
  }

  # Um seletor só, com os três filtros: evento de dados, objeto do S3, dentro dos buckets de dados.
  assert {
    condition     = length(aws_cloudtrail.dados[0].advanced_event_selector) == 1
    error_message = "A trilha tem um único seletor."
  }

  assert {
    condition = {
      for f in aws_cloudtrail.dados[0].advanced_event_selector[0].field_selector :
      f.field => f.field == "resources.ARN" ? join(",", f.starts_with) : join(",", f.equals)
      } == {
      "eventCategory"  = "Data"
      "resources.type" = "AWS::S3::Object"
      "resources.ARN"  = join(",", [for n in ["bronze", "controle", "gold", "landing", "silver"] : "arn:aws:s3:::saldo-contrato-hml-${n}-111122223333/"])
    }
    error_message = "A trilha deve registrar só eventos de dados dos objetos dos buckets de dados."
  }

  # --- Bucket de auditoria ---
  assert {
    condition     = aws_s3_bucket.auditoria[0].bucket == "saldo-contrato-hml-auditoria-111122223333" && output.bucket_auditoria == "saldo-contrato-hml-auditoria-111122223333"
    error_message = "Nome do bucket de auditoria."
  }

  assert {
    condition = alltrue([
      aws_s3_bucket_public_access_block.auditoria[0].block_public_acls,
      aws_s3_bucket_public_access_block.auditoria[0].block_public_policy,
      aws_s3_bucket_public_access_block.auditoria[0].ignore_public_acls,
      aws_s3_bucket_public_access_block.auditoria[0].restrict_public_buckets,
    ])
    error_message = "O bucket de auditoria não pode ter acesso público."
  }

  assert {
    condition     = aws_s3_bucket_versioning.auditoria[0].versioning_configuration[0].status == "Enabled"
    error_message = "O bucket de auditoria é versionado."
  }

  assert {
    condition     = one(aws_s3_bucket_server_side_encryption_configuration.auditoria[0].rule).apply_server_side_encryption_by_default[0].sse_algorithm == "AES256"
    error_message = "O bucket de auditoria é criptografado."
  }

  assert {
    condition     = aws_s3_bucket_lifecycle_configuration.auditoria[0].rule[0].expiration[0].days == 365
    error_message = "Os registros de auditoria expiram no prazo padrão (365 dias)."
  }

  # A política do bucket: só TLS, e o CloudTrail só grava em nome desta trilha.
  assert {
    condition     = [for s in data.aws_iam_policy_document.auditoria.statement : s.sid] == ["NegarSemTLS", "CloudTrailConfereOBucket", "CloudTrailGravaOsRegistros"]
    error_message = "A política do bucket de auditoria tem os três statements esperados."
  }

  assert {
    condition = alltrue([
      for s in data.aws_iam_policy_document.auditoria.statement :
      contains([for c in s.condition : join(",", c.values) if c.variable == "aws:SourceArn"], "arn:aws:cloudtrail:sa-east-1:111122223333:trail/saldo-contrato-hml-dados")
      if s.sid != "NegarSemTLS"
    ])
    error_message = "O CloudTrail só pode gravar em nome da trilha do pipeline (aws:SourceArn)."
  }

  assert {
    condition = one([
      for s in data.aws_iam_policy_document.auditoria.statement : s.resources
      if s.sid == "CloudTrailGravaOsRegistros"
    ]) == toset(["arn:aws:s3:::saldo-contrato-hml-auditoria-111122223333/AWSLogs/111122223333/*"])
    error_message = "O CloudTrail só grava na pasta de registros desta conta."
  }

  # --- GuardDuty ---
  assert {
    condition     = aws_guardduty_detector.conta[0].enable == true
    error_message = "O detector do GuardDuty deve estar ligado."
  }

  assert {
    condition     = aws_guardduty_detector_feature.s3[0].name == "S3_DATA_EVENTS" && aws_guardduty_detector_feature.s3[0].status == "ENABLED"
    error_message = "A proteção do S3 do GuardDuty deve estar ligada."
  }

  # --- Achados vão para o tópico de alertas ---
  assert {
    condition     = jsondecode(aws_cloudwatch_event_rule.achado_de_seguranca[0].event_pattern).source == ["aws.macie", "aws.guardduty"]
    error_message = "A regra de achados escuta o Macie e o GuardDuty."
  }

  # O painel não muda com os serviços de segurança.
  assert {
    condition     = aws_cloudwatch_dashboard.fechamento.dashboard_name == "saldo-contrato-hml-fechamento"
    error_message = "O painel continua existindo."
  }
}

# Cada serviço tem a própria chave: ligar um não liga os outros.
run "so_a_trilha_ligada" {
  command = plan

  variables {
    habilitar_trilha_dados = true
  }

  assert {
    condition     = length(aws_cloudtrail.dados) == 1 && length(aws_s3_bucket.auditoria) == 1
    error_message = "A trilha e o bucket de auditoria devem ser criados."
  }

  assert {
    condition     = length(aws_macie2_account.conta) == 0 && length(aws_guardduty_detector.conta) == 0 && length(aws_cloudwatch_event_rule.achado_de_seguranca) == 0
    error_message = "Ligar a trilha não pode ligar o Macie nem o GuardDuty."
  }
}

run "amostragem_fora_da_faixa_e_recusada" {
  command = plan

  variables {
    habilitar_macie             = true
    macie_amostragem_percentual = 0
  }

  expect_failures = [var.macie_amostragem_percentual]
}

# Logs dos jobs. A partir do Glue 5.0 (confirmado no 6.1, em homologação), a saída padrão do script (onde vai o log JSON dos jobs) cai em
# "<prefixo>/output", e os logs do Spark e do sistema em "<prefixo>/error". O prefixo é passado
# ao job em --custom-logGroup-prefix (jobs.tf). Criados aqui para terem retenção e criptografia.
locals {
  prefixo_logs = "/aws-glue/jobs/${local.prefixo}"
}

resource "aws_cloudwatch_log_group" "jobs" {
  for_each          = toset(["output", "error"])
  name              = "${local.prefixo_logs}/${each.key}"
  retention_in_days = 90
  kms_key_id        = aws_kms_key.dominio.arn
}

resource "aws_sns_topic" "alertas" {
  name              = "${local.prefixo}-alertas"
  kms_master_key_id = aws_kms_key.dominio.id
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.email_alerta == "" ? 0 : 1
  topic_arn = aws_sns_topic.alertas.arn
  protocol  = "email"
  endpoint  = var.email_alerta
}

data "aws_iam_policy_document" "publicar_alertas" {
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alertas.arn]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com", "cloudwatch.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.conta]
    }
  }
}

resource "aws_sns_topic_policy" "alertas" {
  arn    = aws_sns_topic.alertas.arn
  policy = data.aws_iam_policy_document.publicar_alertas.json
}

# 1) Qualquer job do pipeline que termine em falha, timeout ou seja interrompido.
#    O motivo está no evento "job_falhou" do log (campo "motivo"), consultável no Logs Insights.
resource "aws_cloudwatch_event_rule" "job_falhou" {
  name        = "${local.prefixo}-job-falhou"
  description = "Job Glue do pipeline terminou sem sucesso"
  event_pattern = jsonencode({
    source      = ["aws.glue"]
    detail-type = ["Glue Job State Change"]
    detail = {
      jobName = [for j in aws_glue_job.job : j.name]
      state   = ["FAILED", "TIMEOUT", "STOPPED"]
    }
  })
}

resource "aws_cloudwatch_event_target" "job_falhou" {
  rule = aws_cloudwatch_event_rule.job_falhou.name
  arn  = aws_sns_topic.alertas.arn
}

# 2) SLA: o dia fecha quando a avaliação de qualidade da gold aprova; o job da gold
#    registra então o evento "dia_fechado" no log. O filtro conta esses
#    eventos por hora; o alarme dispara com 26 horas seguidas sem nenhum dia fechado (um dia
#    mais duas horas de tolerância para variação do horário de término).
#    A métrica só tem ponto quando um dia fecha: FILL preenche as horas vazias com zero, para
#    o alarme contar horas de verdade em vez de depender do tratamento de dado ausente.
resource "aws_cloudwatch_log_metric_filter" "dia_fechado" {
  name           = "${local.prefixo}-dia-fechado"
  log_group_name = aws_cloudwatch_log_group.jobs["output"].name
  pattern        = "{ $.evento = \"dia_fechado\" }"
  metric_transformation {
    name      = "DiaFechado"
    namespace = "SaldoContrato/${var.ambiente}"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "sem_fechamento" {
  alarm_name          = "${local.prefixo}-sem-fechamento"
  alarm_description   = "Nenhum dia fechado nas ultimas 26 horas"
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  evaluation_periods  = 26
  datapoints_to_alarm = 26
  alarm_actions       = [aws_sns_topic.alertas.arn]
  # Sem execução agendada (o caso desta entrega, nos dois ambientes), o alarme existe mas não
  # notifica: ficaria sempre disparado.
  actions_enabled = var.execucao_diaria

  metric_query {
    id          = "fechamentos"
    expression  = "FILL(m1, 0)"
    label       = "Dias fechados por hora"
    return_data = true
  }

  metric_query {
    id = "m1"
    metric {
      namespace   = aws_cloudwatch_log_metric_filter.dia_fechado.metric_transformation[0].namespace
      metric_name = aws_cloudwatch_log_metric_filter.dia_fechado.metric_transformation[0].name
      period      = 3600
      stat        = "Sum"
    }
  }
}

# 3) Volume de quarentena: a silver registra a fração de linhas reprovadas do dia no evento
#    "qualidade_avaliada". Acima de var.alerta_quarentena, avisa (o dia ainda é publicado);
#    acima de var.limite_quarentena o próprio job bloqueia e cai no alerta 1.
resource "aws_cloudwatch_log_metric_filter" "fracao_quarentena" {
  name           = "${local.prefixo}-fracao-quarentena"
  log_group_name = aws_cloudwatch_log_group.jobs["output"].name
  pattern        = "{ $.evento = \"qualidade_avaliada\" && $.job = \"silver_job\" }"
  metric_transformation {
    name      = "FracaoQuarentena"
    namespace = "SaldoContrato/${var.ambiente}"
    value     = "$.fracao_quarentena"
  }
}

resource "aws_cloudwatch_metric_alarm" "quarentena_alta" {
  alarm_name          = "${local.prefixo}-quarentena-alta"
  alarm_description   = "Fracao de linhas em quarentena acima do nivel de aviso"
  namespace           = aws_cloudwatch_log_metric_filter.fracao_quarentena.metric_transformation[0].namespace
  metric_name         = aws_cloudwatch_log_metric_filter.fracao_quarentena.metric_transformation[0].name
  statistic           = "Maximum"
  period              = 3600
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.alerta_quarentena
  treat_missing_data  = "notBreaching" # sem execução na hora não é problema de qualidade
  alarm_actions       = [aws_sns_topic.alertas.arn]
}

# 3b) Linhas rejeitadas na bronze: linha do arquivo sem a estrutura do contrato não é ingerida
#     (fica em bronze.lancamento_rejeitado) e, abaixo de var.limite_rejeitadas, o dia segue. O
#     saldo desse dia não tem essas linhas, então QUALQUER linha rejeitada avisa: alguém precisa
#     olhar a tabela de rejeitados e decidir com a origem. A contagem vem do evento
#     "job_concluido" da bronze.
resource "aws_cloudwatch_log_metric_filter" "linhas_rejeitadas" {
  name           = "${local.prefixo}-linhas-rejeitadas"
  log_group_name = aws_cloudwatch_log_group.jobs["output"].name
  pattern        = "{ $.evento = \"job_concluido\" && $.job = \"bronze_job\" }"
  metric_transformation {
    name      = "LinhasRejeitadasBronze"
    namespace = "SaldoContrato/${var.ambiente}"
    value     = "$.linhas_rejeitadas"
  }
}

resource "aws_cloudwatch_metric_alarm" "linhas_rejeitadas" {
  alarm_name          = "${local.prefixo}-linhas-rejeitadas"
  alarm_description   = "A bronze deixou linhas do arquivo fora da ingestao (sem a estrutura do contrato)"
  namespace           = aws_cloudwatch_log_metric_filter.linhas_rejeitadas.metric_transformation[0].namespace
  metric_name         = aws_cloudwatch_log_metric_filter.linhas_rejeitadas.metric_transformation[0].name
  statistic           = "Maximum"
  period              = 3600
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching" # sem execução na hora não há o que avisar
  alarm_actions       = [aws_sns_topic.alertas.arn]
}

# Qualidade em todas as camadas, pelo AWS Glue Data Quality: um conjunto de regras (DQDL) por
# camada, avaliado sobre a tabela principal dela DEPOIS que o job a publica. Nota e resultado de
# cada regra ficam no Glue Data Catalog. Cada avaliação é um portão:
#   - bronze (bronze.lancamento_raw): estrutura da ingestão. Reprovada, a silver não roda.
#   - silver (silver.lancamento): regras do contrato de dados. Reprovada, a gold não roda.
#   - gold (gold.saldo_contrato_diario): chave, completude e coerência do movimento. Reprovada, o
#     dia não fecha.
# Quem avalia e registra o portão na tabela de controle é o job de cada camada, no fim dele
# (quality_gate.portao_da_camada). O job "<prefixo>-qualidade" (jobs/quality_job.py) só reavalia
# uma camada à mão.
#
# As regras ficam em arquivos, dentro do pacote Python: são os mesmos arquivos que a
# demonstração local e os testes avaliam (src/saldo_contrato/dqdl.py). A separação entre
# válidos e quarentena continua sendo do job da silver (quality_rules.py); estas regras são uma
# conferência independente: numa camada correta, todas passam. Fica de fora a regra do domínio
# COSIF (precisaria de um segundo conjunto de dados); o job a aplica.
#
# A regra de data da silver é escrita em instantes, e não com to_date(): dt_lancamento é um
# instante, e to_date() o converteria para o fuso de quem avalia. Num avaliador em UTC, um
# lançamento das 22:00 de Brasília viraria "dia seguinte" e a regra reprovaria uma silver
# correta. A conta: o lançamento é futuro se cair na meia-noite de Brasília do dia seguinte ao
# processamento, ou depois; essa meia-noite é (dias desde 1970 + 1) * 86.400 s + 3 h (Brasília
# é UTC-3, sem horário de verão desde 2019; se voltar, a regra precisa ser revista). A conta é
# feita em inteiro longo: em 32 bits estouraria para datas a partir de 2038. Há teste que roda
# essa consulta em três fusos e com uma data de 2040.
#
# Os conjuntos não ficam presos às tabelas (elas só existem depois da primeira execução dos
# jobs): quem pede a avaliação informa a tabela.
locals {
  camadas_avaliadas = {
    bronze = "bronze.lancamento_raw: estrutura da ingestão"
    silver = "silver.lancamento: regras do contrato de dados fin_contabilidade_saldo_contrato"
    gold   = "gold.saldo_contrato_diario: chave, completude e coerência do movimento do dia"
  }
  # Regras de alerta: avaliadas junto com as da camada, avisam por e-mail e não bloqueiam o dia.
  camadas_com_alerta = {
    gold = "gold.saldo_conta_diario: contratos por conta (contas fora da curva e média fora de 3 a 5). Só alerta"
  }
}

resource "aws_glue_data_quality_ruleset" "camada" {
  for_each    = local.camadas_avaliadas
  name        = "${local.prefixo}-${each.key}"
  description = each.value
  ruleset     = file("${path.module}/../../src/saldo_contrato/rules/${each.key}.dqdl")
}

# O nome (<conjunto da camada>-alerta) é o que o job de qualidade pede junto com o da camada.
resource "aws_glue_data_quality_ruleset" "alerta" {
  for_each    = local.camadas_com_alerta
  name        = "${local.prefixo}-${each.key}-alerta"
  description = each.value
  ruleset     = file("${path.module}/../../src/saldo_contrato/rules/${each.key}_alerta.dqdl")
}

# Role que o Glue Data Quality assume para avaliar as tabelas: lê as regras, as três camadas e
# publica o resultado. Permissões da documentação da AWS ("Minimum permissions to run a data
# quality task"), mais a leitura dos arquivos das tabelas. Não grava em nenhuma tabela.
resource "aws_iam_role" "qualidade" {
  name                 = "${local.prefixo}-qualidade"
  assume_role_policy   = data.aws_iam_policy_document.confianca_glue.json
  permissions_boundary = local.limite_de_permissoes
}

data "aws_iam_policy_document" "qualidade" {
  statement {
    sid     = "LerAsRegras"
    actions = ["glue:GetDataQualityRuleset"]
    resources = concat(
      [for regras in aws_glue_data_quality_ruleset.camada : regras.arn],
      [for regras in aws_glue_data_quality_ruleset.alerta : regras.arn],
    )
  }
  statement {
    sid       = "AcompanharEPublicarAAvaliacao"
    actions   = ["glue:GetDataQualityRulesetEvaluationRun", "glue:PublishDataQuality"]
    resources = ["${local.arn_catalogo}:dataQualityRuleset/*"]
  }
  statement {
    sid     = "LerAsCamadasNoCatalogo"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"]
    resources = concat(
      ["${local.arn_catalogo}:catalog"],
      [for c in keys(local.camadas_avaliadas) : "${local.arn_catalogo}:database/${c}"],
      [for c in keys(local.camadas_avaliadas) : "${local.arn_catalogo}:table/${c}/*"],
    )
  }
  statement {
    sid       = "LerOsArquivosDasCamadas"
    actions   = ["s3:GetObject"]
    resources = [for c in keys(local.camadas_avaliadas) : "${local.bucket_da_camada[c].arn}/*"]
  }
  statement {
    sid       = "ListarOsBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for c in keys(local.camadas_avaliadas) : local.bucket_da_camada[c].arn]
  }
  statement {
    sid       = "Descriptografar"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [aws_kms_key.dominio.arn]
  }
  statement {
    sid       = "BibliotecasDoGlue"
    actions   = ["s3:GetObject"]
    resources = ["arn:${local.particao}:s3:::aws-glue-*"]
  }
  statement {
    sid       = "LogsDaAvaliacao"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["arn:${local.particao}:logs:${var.regiao}:${local.conta}:log-group:/aws-glue/*"]
  }
  statement {
    sid       = "MetricasDaAvaliacao"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Glue Data Quality"]
    }
  }
}

resource "aws_iam_role_policy" "qualidade" {
  name   = "avaliar-as-camadas"
  role   = aws_iam_role.qualidade.id
  policy = data.aws_iam_policy_document.qualidade.json
}

# 4) Avaliação do Glue Data Quality com alguma regra reprovada, ou que terminou em falha: o
#    serviço publica o resultado no EventBridge ("Data Quality Evaluation Results Available") e a
#    regra abaixo notifica.
resource "aws_cloudwatch_event_rule" "qualidade_reprovada" {
  name        = "${local.prefixo}-qualidade-reprovada"
  description = "Avaliacao do Glue Data Quality (bronze, silver ou gold) com regra reprovada"
  event_pattern = jsonencode({
    source      = ["aws.glue-dataquality"]
    detail-type = ["Data Quality Evaluation Results Available"]
    detail = {
      # Os conjuntos de alerta entram aqui: é este aviso que faz deles um alerta.
      rulesetNames = concat(
        [for regras in aws_glue_data_quality_ruleset.camada : regras.name],
        [for regras in aws_glue_data_quality_ruleset.alerta : regras.name],
      )
      "$or" = [
        { rulesFailed = [{ numeric = [">", 0] }] },
        { state = ["FAILED"] },
      ]
    }
  })
}

# O mesmo aviso para a avaliação feita pelo transform, dentro do job de cada camada (e do job de
# reavaliação avulsa): o evento vem com o job de origem no contexto, e não com o nome de um
# conjunto de regras registrado.
resource "aws_cloudwatch_event_rule" "qualidade_reprovada_no_job" {
  name        = "${local.prefixo}-qualidade-reprovada-no-job"
  description = "Avaliacao do Glue Data Quality feita dentro de um job do pipeline, com regra reprovada"
  event_pattern = jsonencode({
    source      = ["aws.glue-dataquality"]
    detail-type = ["Data Quality Evaluation Results Available"]
    detail = {
      context     = { jobName = [for job in aws_glue_job.job : job.name] }
      rulesFailed = [{ numeric = [">", 0] }]
    }
  })
}

resource "aws_cloudwatch_event_target" "qualidade_reprovada_no_job" {
  rule = aws_cloudwatch_event_rule.qualidade_reprovada_no_job.name
  arn  = aws_sns_topic.alertas.arn
}

resource "aws_cloudwatch_event_target" "qualidade_reprovada" {
  rule = aws_cloudwatch_event_rule.qualidade_reprovada.name
  arn  = aws_sns_topic.alertas.arn
}

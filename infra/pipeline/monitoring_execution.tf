# Monitores de execução: o que avisa quando o pipeline termina com SUCESSO e mesmo assim algo
# está errado. Um job em sucesso não prova que o arquivo veio inteiro nem que o próximo dia vai
# caber na janela. Fonte: AWS Well-Architected, Data Analytics Lens, "Best practice 1.2 – Monitor
# operational metrics of data processing jobs and the availability of source data" ("the pipeline
# may still appear healthy because it runs without failures").
#
# Tudo sai do log JSON que os jobs já escrevem; não há código novo rodando na conta.
#   - Volume do dia: linhas na bronze e na silver e contratos na gold (painel), e a variação do
#     volume da silver contra o dia anterior (alarme).
#   - Duração de cada job perto do limite de tempo (alarme): o job passou, mas o próximo dia maior
#     pode não passar.
# Os alertas de FALHA (job, avaliação de qualidade, execução do fechamento) estão em
# observability.tf e orchestration.tf.

variable "alerta_variacao_volume" {
  description = "Variação do volume do dia em relação ao dia anterior (fração, para mais ou para menos) a partir da qual sai alerta. 0.5 = 50%."
  type        = number
  default     = 0.5
  validation {
    condition     = var.alerta_variacao_volume > 0
    error_message = "alerta_variacao_volume deve ser maior que zero."
  }
}

variable "alerta_duracao_fracao" {
  description = "Fração do limite de tempo de um job a partir da qual a duração gera alerta. 0.8 = 80% do timeout."
  type        = number
  default     = 0.8
  validation {
    condition     = var.alerta_duracao_fracao > 0 && var.alerta_duracao_fracao < 1
    error_message = "alerta_duracao_fracao deve estar entre 0 e 1."
  }
}

locals {
  namespace_do_pipeline = "SaldoContrato/${var.ambiente}"
  # Volume por camada: evento do log e o campo que traz a contagem.
  volumes = {
    LinhasBronze   = { padrao = "{ $.evento = \"job_concluido\" && $.job = \"bronze_job\" }", campo = "$.linhas_gravadas" }
    LinhasSilver   = { padrao = "{ $.evento = \"job_concluido\" && $.job = \"silver_job\" }", campo = "$.linhas_silver" }
    ContratosGold  = { padrao = "{ $.evento = \"job_concluido\" && $.job = \"gold_job\" }", campo = "$.contratos" }
    VariacaoVolume = { padrao = "{ $.evento = \"qualidade_avaliada\" && $.job = \"silver_job\" && $.variacao_volume = * }", campo = "$.variacao_volume" }
  }
}

resource "aws_cloudwatch_log_metric_filter" "volume" {
  for_each       = local.volumes
  name           = "${local.prefixo}-${lower(each.key)}"
  log_group_name = aws_cloudwatch_log_group.jobs["output"].name
  pattern        = each.value.padrao
  metric_transformation {
    name      = each.key
    namespace = local.namespace_do_pipeline
    value     = each.value.campo
  }
}

# Volume do dia muito diferente do dia anterior, para mais ou para menos. Não bloqueia: avisa.
resource "aws_cloudwatch_metric_alarm" "variacao_de_volume" {
  alarm_name          = "${local.prefixo}-variacao-de-volume"
  alarm_description   = "O volume do dia na silver mudou muito em relacao ao dia anterior (arquivo incompleto ou em dobro?)"
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.alerta_variacao_volume
  evaluation_periods  = 1
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alertas.arn]

  metric_query {
    id          = "variacao_absoluta"
    expression  = "ABS(variacao)"
    label       = "Variação do volume, em módulo"
    return_data = true
  }
  metric_query {
    id = "variacao"
    metric {
      namespace   = local.namespace_do_pipeline
      metric_name = aws_cloudwatch_log_metric_filter.volume["VariacaoVolume"].metric_transformation[0].name
      period      = 3600
      stat        = "Maximum"
    }
  }
}

# Duração do script de cada job (o que o job mede e registra ao terminar), por job.
resource "aws_cloudwatch_log_metric_filter" "duracao" {
  name           = "${local.prefixo}-duracao-do-job"
  log_group_name = aws_cloudwatch_log_group.jobs["output"].name
  pattern        = "{ $.evento = \"job_concluido\" }"
  metric_transformation {
    name       = "DuracaoDoJob"
    namespace  = local.namespace_do_pipeline
    value      = "$.duracao_s"
    unit       = "Seconds"
    dimensions = { Job = "$.job" }
  }
}

resource "aws_cloudwatch_metric_alarm" "duracao_perto_do_limite" {
  for_each            = var.jobs
  alarm_name          = "${local.prefixo}-${each.key}-perto-do-limite-de-tempo"
  alarm_description   = "O job ${each.key} terminou, mas usou mais de ${floor(var.alerta_duracao_fracao * 100)}% do limite de tempo (${each.value.timeout_minutos} min)"
  namespace           = local.namespace_do_pipeline
  metric_name         = aws_cloudwatch_log_metric_filter.duracao.metric_transformation[0].name
  dimensions          = { Job = "${each.key}_job" }
  statistic           = "Maximum"
  period              = 3600
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = each.value.timeout_minutos * 60 * var.alerta_duracao_fracao
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alertas.arn]
}

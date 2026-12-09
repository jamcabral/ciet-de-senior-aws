# Painel do CloudWatch: a saúde do fechamento diário numa tela só. Sempre criado.
#
# Não cria métrica nenhuma: só mostra as que já existem (as dos jobs Glue, ligadas em jobs.tf por
# --enable-metrics e --enable-observability-metrics; as do Step Functions, publicadas pelo
# serviço; as dos filtros de métrica de observability.tf e monitoring_execution.tf; as do Glue Data Quality).
#
# Custo: a camada gratuita do CloudWatch cobre 3 painéis com até 50 métricas cada; este usa
# menos de 20 (página "Amazon CloudWatch Pricing", "Free tier", "Dashboards").
#
# Nomes de métricas e dimensões, conferidos na documentação:
#   - Glue Developer Guide, "Monitoring with AWS Glue Observability metrics": glue.succeed.ALL e
#     glue.error.ALL, dimensões JobName, JobRunId (ALL), Type (count), ObservabilityGroup (error).
#   - Glue Developer Guide, "Monitoring AWS Glue using Amazon CloudWatch metrics":
#     glue.driver.aggregate.elapsedTime (milissegundos), dimensões JobName, JobRunId (ALL), Type (count).
#   - Step Functions Developer Guide, "Monitoring Step Functions metrics using Amazon CloudWatch":
#     namespace AWS/States, dimensão StateMachineArn, soma para contagens e média para tempo.
#   - Glue Developer Guide, "Setting up alerts, deployments, and scheduling" (integração com o
#     CloudWatch): glue.data.quality.rules.passed e .failed, no namespace "Glue Data Quality".
locals {
  # Nomes montados pelo que está na configuração (e não por atributos que só existem depois do
  # apply) para o corpo do painel ser conhecido já no plano e o teste poder lê-lo.
  arn_maquina_de_estados = "arn:${local.particao}:states:${var.regiao}:${local.conta}:stateMachine:${aws_sfn_state_machine.fechamento.name}"
  metrica_quarentena     = aws_cloudwatch_log_metric_filter.fracao_quarentena.metric_transformation[0]
  metrica_dia_fechado    = aws_cloudwatch_log_metric_filter.dia_fechado.metric_transformation[0]
  camadas_do_painel      = ["bronze", "silver", "gold", "qualidade"] # ordem do pipeline; "qualidade" é o job dos portões

  # Uma hora por ponto: o pipeline roda uma vez por dia; mais fino que isso só espalha o ponto.
  periodo_do_painel = 3600
}

resource "aws_cloudwatch_dashboard" "fechamento" {
  dashboard_name = "${local.prefixo}-fechamento"

  dashboard_body = jsonencode({
    widgets = [
      # --- Linha 1: jobs Glue ---
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Jobs Glue: execuções com sucesso e com erro"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Sum"
          period = local.periodo_do_painel
          metrics = concat(
            [for camada in local.camadas_do_painel : [
              "Glue", "glue.succeed.ALL", "JobName", aws_glue_job.job[camada].name,
              "JobRunId", "ALL", "Type", "count", "ObservabilityGroup", "error",
              { label = "${camada}: sucesso" },
            ]],
            [for camada in local.camadas_do_painel : [
              "Glue", "glue.error.ALL", "JobName", aws_glue_job.job[camada].name,
              "JobRunId", "ALL", "Type", "count", "ObservabilityGroup", "error",
              { label = "${camada}: erro" },
            ]],
          )
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Jobs Glue: duração do processamento (minutos)"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Sum"
          period = local.periodo_do_painel
          # A métrica vem em milissegundos e não conta a inicialização do job; a expressão
          # converte para minutos. A métrica original fica oculta.
          metrics = concat(
            [for camada in local.camadas_do_painel : [
              "Glue", "glue.driver.aggregate.elapsedTime", "JobName", aws_glue_job.job[camada].name,
              "JobRunId", "ALL", "Type", "count",
              { id = "ms_${camada}", visible = false },
            ]],
            [for camada in local.camadas_do_painel : [
              { expression = "ms_${camada} / 60000", label = camada, id = "min_${camada}" },
            ]],
          )
        }
      },

      # --- Linha 2: qualidade e fechamento (métricas dos filtros de observability.tf) ---
      {
        type   = "metric"
        x      = 0
        y      = 6
        width  = 12
        height = 6
        properties = {
          title  = "Silver: fração de linhas em quarentena"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Maximum"
          period = local.periodo_do_painel
          metrics = [
            [local.metrica_quarentena.namespace, local.metrica_quarentena.name, { label = "fração em quarentena" }],
          ]
          # As duas linhas de referência são os mesmos limites do alarme e do job.
          annotations = {
            horizontal = [
              { label = "aviso (alarme)", value = var.alerta_quarentena },
              { label = "bloqueio (a silver não publica)", value = tonumber(var.limite_quarentena) },
            ]
          }
          yAxis = { left = { min = 0 } }
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 6
        width  = 12
        height = 6
        properties = {
          title  = "Gold: dias fechados"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Sum"
          period = local.periodo_do_painel
          metrics = [
            [local.metrica_dia_fechado.namespace, local.metrica_dia_fechado.name, { label = "dias fechados" }],
          ]
          yAxis = { left = { min = 0 } }
        }
      },

      # --- Linha 3: máquina de estados do fechamento (Step Functions) ---
      {
        type   = "metric"
        x      = 0
        y      = 12
        width  = 12
        height = 6
        properties = {
          title  = "Fechamento diário (Step Functions): execuções por resultado"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Sum" # a documentação recomenda soma para métricas de contagem
          period = local.periodo_do_painel
          metrics = [
            ["AWS/States", "ExecutionsSucceeded", "StateMachineArn", local.arn_maquina_de_estados, { label = "com sucesso" }],
            ["AWS/States", "ExecutionsFailed", "StateMachineArn", local.arn_maquina_de_estados, { label = "com falha" }],
            ["AWS/States", "ExecutionsTimedOut", "StateMachineArn", local.arn_maquina_de_estados, { label = "tempo esgotado" }],
            ["AWS/States", "ExecutionsAborted", "StateMachineArn", local.arn_maquina_de_estados, { label = "interrompidas" }],
          ]
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 12
        width  = 12
        height = 6
        properties = {
          title  = "Fechamento diário (Step Functions): tempo da execução (minutos)"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Average" # a documentação recomenda média para métricas de tempo
          period = local.periodo_do_painel
          metrics = [
            ["AWS/States", "ExecutionTime", "StateMachineArn", local.arn_maquina_de_estados, { id = "ms_execucao", visible = false }],
            [{ expression = "ms_execucao / 60000", label = "tempo da execução", id = "min_execucao" }],
          ]
        }
      },

      # --- Linha 4: Glue Data Quality (portão de cada camada) ---
      # A documentação confirma os nomes das métricas e o namespace, mas não lista os nomes das
      # dimensões ("per table, per ruleset"). Por isso a busca é pelo nome da métrica, sem citar
      # dimensão: o nome só existe no namespace "Glue Data Quality", e os conjuntos
      # de regras da conta (bronze, silver, gold e o de alerta da gold) são deste pipeline. As métricas só são publicadas se a avaliação for iniciada com a opção
      # CloudWatchMetricsEnabled; sem ela, este gráfico fica vazio.
      {
        type   = "metric"
        x      = 0
        y      = 18
        width  = 24
        height = 6
        properties = {
          title  = "Glue Data Quality: regras aprovadas e reprovadas por avaliação"
          region = var.regiao
          view   = "timeSeries"
          metrics = [
            [{ expression = "SEARCH('MetricName=\"glue.data.quality.rules.passed\"', 'Sum', ${local.periodo_do_painel})", label = "aprovadas", id = "aprovadas" }],
            [{ expression = "SEARCH('MetricName=\"glue.data.quality.rules.failed\"', 'Sum', ${local.periodo_do_painel})", label = "reprovadas", id = "reprovadas" }],
          ]
        }
      },

      # --- Linha 5: monitores de execução (monitoring_execution.tf) ---
      {
        type   = "metric"
        x      = 0
        y      = 24
        width  = 12
        height = 6
        properties = {
          title  = "Volume do dia por camada"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Maximum"
          period = local.periodo_do_painel
          metrics = [
            [local.namespace_do_pipeline, "LinhasBronze", { label = "linhas na bronze" }],
            [local.namespace_do_pipeline, "LinhasSilver", { label = "linhas válidas na silver" }],
            [local.namespace_do_pipeline, "ContratosGold", { label = "contratos na gold" }],
          ]
          yAxis = { left = { min = 0 } }
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 24
        width  = 12
        height = 6
        properties = {
          title  = "Duração de cada job (segundos, medida pelo próprio job)"
          region = var.regiao
          view   = "timeSeries"
          stat   = "Maximum"
          period = local.periodo_do_painel
          metrics = [for camada in local.camadas_do_painel : [
            local.namespace_do_pipeline, "DuracaoDoJob", "Job", "${camada}_job", { label = camada },
          ]]
          yAxis = { left = { min = 0 } }
        }
      },
    ]
  })
}

output "painel" {
  description = "Nome do painel do CloudWatch com a saúde do fechamento diário."
  value       = aws_cloudwatch_dashboard.fechamento.dashboard_name
}

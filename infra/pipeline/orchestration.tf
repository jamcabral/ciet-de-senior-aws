# Orquestração na AWS, por AWS Step Functions: a mesma sequência da DAG do Airflow
# (dags/fin_saldo_contrato_diario.py), para rodar o fechamento de um dia sem um ambiente MWAA.
#
#   bronze -> qualidade da bronze -> silver -> qualidade da silver -> gold -> qualidade da gold
#
# Sem agendamento: a execução é disparada à mão (console ou CLI), com o dia na entrada:
#   {"dt_processamento": "2026-08-20"}
# A definição está em orchestration.asl.json (Amazon States Language). O que ela faz:
#   - cada job roda pela integração "startJobRun.sync", que espera o job terminar;
#   - se o job falha, espera a nova tentativa que o próprio Glue faz (max_retries = 1) e segue
#     só se ela der certo;
#   - depois de cada camada roda o job de qualidade (o mesmo job, com a camada a avaliar), que
#     pede a avaliação ao AWS Glue Data Quality e registra a aprovação na tabela de controle.
#     É um portão: se ele não termina bem, a etapa seguinte não roda, e o dia só fecha com a
#     gold aprovada. Esse job não tem nova tentativa.
# A regra de negócio, a quarentena, o portão e a ordem entre os dias continuam nos jobs: a
# máquina de estados só os dispara em sequência.
resource "aws_sfn_state_machine" "fechamento" {
  name     = "${local.prefixo}-fechamento-diario"
  role_arn = aws_iam_role.orquestracao.arn
  # Os nomes são montados por convenção (e não lidos dos recursos) para a definição ser
  # conhecida já no plano: é o que deixa o teste do Terraform ler o JSON gerado.
  definition = templatefile("${path.module}/orchestration.asl.json", {
    prefixo = local.prefixo
  })

  depends_on = [aws_iam_role_policy.orquestracao]
}

data "aws_iam_policy_document" "confianca_step_functions" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.conta]
    }
  }
}

resource "aws_iam_role" "orquestracao" {
  name                 = "${local.prefixo}-orquestracao"
  assume_role_policy   = data.aws_iam_policy_document.confianca_step_functions.json
  permissions_boundary = local.limite_de_permissoes
}

# Só o que a máquina de estados chama: rodar e acompanhar os jobs do pipeline. As ações são as
# que a documentação do Step Functions lista para a integração "Run a Job (.sync)" com o Glue.
# Quem fala com o Glue Data Quality é o job de qualidade, com a role dele.
data "aws_iam_policy_document" "orquestracao" {
  statement {
    sid       = "RodarOsJobsDoPipeline"
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [for j in aws_glue_job.job : j.arn]
  }
}

resource "aws_iam_role_policy" "orquestracao" {
  name   = "fechamento-diario"
  role   = aws_iam_role.orquestracao.id
  policy = data.aws_iam_policy_document.orquestracao.json
}

# 5) Execução do fechamento que não termina bem (job falhou, qualidade não aprovada, tempo
#    esgotado): o Step Functions publica a mudança de estado e a regra notifica.
resource "aws_cloudwatch_event_rule" "fechamento_sem_sucesso" {
  name        = "${local.prefixo}-fechamento-sem-sucesso"
  description = "Execucao do fechamento diario (Step Functions) terminou sem sucesso"
  event_pattern = jsonencode({
    source      = ["aws.states"]
    detail-type = ["Step Functions Execution Status Change"]
    detail = {
      stateMachineArn = [aws_sfn_state_machine.fechamento.arn]
      status          = ["FAILED", "TIMED_OUT", "ABORTED"]
    }
  })
}

resource "aws_cloudwatch_event_target" "fechamento_sem_sucesso" {
  rule = aws_cloudwatch_event_rule.fechamento_sem_sucesso.name
  arn  = aws_sns_topic.alertas.arn
}

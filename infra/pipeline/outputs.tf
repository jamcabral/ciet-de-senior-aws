output "bucket_dados" {
  description = "Bucket com landing/ e warehouse/."
  value       = aws_s3_bucket.dados.bucket
}

output "bucket_artefatos" {
  description = "Bucket com os scripts dos jobs, o pacote Python e o registro do conteúdo validado pela esteira."
  value       = aws_s3_bucket.artefatos.bucket
}

output "warehouse" {
  description = "Local das tabelas Iceberg."
  value       = local.warehouse
}

output "landing" {
  description = "Onde colocar os arquivos de origem."
  value       = local.landing
}

output "jobs" {
  description = "Nome dos jobs Glue, por camada."
  value       = { for camada, job in aws_glue_job.job : camada => job.name }
}

output "regras_de_qualidade" {
  description = "Nome do conjunto de regras do Glue Data Quality de cada camada."
  value       = { for camada, regras in aws_glue_data_quality_ruleset.camada : camada => regras.name }
}

output "role_de_qualidade" {
  description = "Role que o Glue Data Quality assume para avaliar as tabelas."
  value       = aws_iam_role.qualidade.arn
}

output "grupo_de_logs" {
  description = "Grupo de logs com a saída dos jobs (eventos JSON)."
  value       = aws_cloudwatch_log_group.jobs["output"].name
}

output "maquina_de_estados" {
  description = "Máquina de estados do fechamento diário (Step Functions), disparada à mão."
  value       = aws_sfn_state_machine.fechamento.arn
}

output "topico_alertas" {
  description = "Tópico SNS dos alertas."
  value       = aws_sns_topic.alertas.arn
}

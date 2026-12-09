output "bucket_landing" {
  description = "Bucket do landing: onde a origem entrega os arquivos."
  value       = aws_s3_bucket.landing.bucket
}

output "buckets_das_camadas" {
  description = "Bucket de cada camada (bronze, silver, gold e controle), com as tabelas Iceberg dela."
  value       = { for camada, bucket in local.bucket_da_camada : camada => bucket.bucket }
}

output "bucket_artefatos" {
  description = "Bucket com os scripts dos jobs e o pacote Python."
  value       = aws_s3_bucket.artefatos.bucket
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

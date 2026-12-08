output "bucket_do_estado" {
  description = "Valor da variável TF_STATE_BUCKET do ambiente no GitHub."
  value       = aws_s3_bucket.estado.bucket
}

output "limite_de_permissoes" {
  description = "Política que limita as roles do pipeline (aplicada pelo módulo principal)."
  value       = aws_iam_policy.limite.arn
}

output "role_de_deploy" {
  description = "Valor da variável AWS_ROLE_ARN do ambiente no GitHub."
  value       = aws_iam_role.deploy.arn
}

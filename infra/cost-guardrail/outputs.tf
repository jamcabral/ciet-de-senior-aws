output "politica_do_freio" {
  description = "ID da SCP do freio de gasto. Para retirar o freio à mão: Organizations > Policies, ou reverter a ação no orçamento."
  value       = aws_organizations_policy.freio.id
}

output "orcamentos" {
  description = "Orçamentos que disparam o freio, por conta."
  value       = { for nome, orcamento in aws_budgets_budget.conta : nome => orcamento.name }
}

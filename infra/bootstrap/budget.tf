# Alerta de orçamento da conta: avisa por e-mail quando o gasto do mês passa de 80% do limite
# e quando a previsão do mês passa do limite. Não bloqueia gasto; só avisa.
resource "aws_budgets_budget" "mensal" {
  name         = "${local.prefixo}-mensal"
  budget_type  = "COST"
  limit_amount = tostring(var.orcamento_mensal_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.email_orcamento]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.email_orcamento]
  }
}

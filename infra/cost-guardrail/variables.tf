# Nenhuma variável de conta, e-mail ou valor tem padrão: quem aplica informa.

variable "conta_gerenciamento_id" {
  description = "ID (12 dígitos) da conta de gerenciamento da organização. O Terraform recusa aplicar em outra conta."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[0-9]{12}$", var.conta_gerenciamento_id))
    error_message = "Informe os 12 dígitos da conta."
  }
}

variable "contas" {
  description = "Contas do projeto que recebem o freio de gasto: nome do ambiente => ID da conta."
  type        = map(string)
  nullable    = false

  validation {
    condition     = length(var.contas) > 0 && alltrue([for id in values(var.contas) : can(regex("^[0-9]{12}$", id))])
    error_message = "Informe ao menos uma conta, com os 12 dígitos."
  }

  # O preço do AWS Budgets inclui dois orçamentos com ação por mês; a partir do terceiro há
  # cobrança diária. Mais contas que isso pedem uma decisão de custo.
  validation {
    condition     = length(var.contas) <= 2
    error_message = "Só dois orçamentos com ação são gratuitos por mês: mais de duas contas passam a ter custo."
  }
}

variable "orcamento_mensal_usd" {
  description = "Limite mensal de gasto de cada conta, em dólares. Ao atingir 100% do gasto real, o freio é aplicado."
  type        = number
  nullable    = false

  validation {
    condition     = var.orcamento_mensal_usd > 0
    error_message = "Informe um valor maior que zero."
  }
}

variable "email" {
  description = "E-mail avisado quando o freio é aplicado."
  type        = string
  nullable    = false
}

variable "projeto" {
  description = "Prefixo dos nomes dos recursos."
  type        = string
  default     = "saldo-contrato"
}

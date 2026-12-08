# Nenhuma variável de conta, repositório ou valor tem padrão: quem aplica informa.

variable "ambiente" {
  description = "Ambiente desta conta (hml ou prd). Um ambiente por conta AWS."
  type        = string
  nullable    = false

  validation {
    condition     = contains(["hml", "prd"], var.ambiente)
    error_message = "Use hml ou prd."
  }
}

variable "conta_id" {
  description = "ID (12 dígitos) da conta AWS deste ambiente. O Terraform recusa aplicar em outra conta."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[0-9]{12}$", var.conta_id))
    error_message = "Informe os 12 dígitos da conta."
  }
}

variable "repositorio_github" {
  description = "Repositório que pode implantar, como o GitHub o identifica no token: dono/nome ou, com a identificação imutável ativa, dono@id/nome@id (README.md, passo 1)."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[^/ ]+/[^/ ]+$", var.repositorio_github))
    error_message = "Use o formato dono/nome."
  }
}

variable "orcamento_mensal_usd" {
  description = "Limite mensal de gasto da conta, em dólares, para o alerta de orçamento."
  type        = number
  nullable    = false

  validation {
    condition     = var.orcamento_mensal_usd > 0
    error_message = "Informe um valor maior que zero."
  }
}

variable "email_orcamento" {
  description = "E-mail que recebe o alerta de orçamento."
  type        = string
  nullable    = false
}

variable "regiao" {
  description = "Região AWS dos recursos do pipeline."
  type        = string
  default     = "sa-east-1"
}

variable "branch_de_deploy" {
  description = "Única branch do repositório que pode assumir a role de deploy: hml na conta de homologação, main na de produção."
  type        = string
  default     = "main"
}

variable "criar_provedor_oidc" {
  description = "Criar o provedor OIDC do GitHub na conta. Só existe um por conta: use false se já houver."
  type        = bool
  default     = true
}

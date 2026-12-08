terraform {
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }

  # Sem bloco de backend: o estado fica local, fora do controle de versão. São poucos recursos,
  # sem custo, na conta de gerenciamento, que não tem bucket de estado do projeto (README.md).
}

# AWS Budgets e AWS Organizations são serviços globais, atendidos por us-east-1.
provider "aws" {
  region = "us-east-1"

  # Trava contra aplicar na conta errada: só a conta de gerenciamento aplica SCP.
  allowed_account_ids = [var.conta_gerenciamento_id]

  default_tags {
    tags = {
      projeto    = var.projeto
      gerenciado = "terraform"
      camada     = "freio-de-gasto"
    }
  }
}

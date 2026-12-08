terraform {
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }

  # Sem bloco de backend: a primeira aplicação usa estado local, porque o bucket do estado é
  # criado aqui. Depois, o estado é migrado para esse bucket (passo 3 do README.md).
}

provider "aws" {
  region = var.regiao

  # Trava contra aplicar na conta errada: o perfil usado tem de ser o da conta informada.
  allowed_account_ids = [var.conta_id]

  default_tags {
    tags = {
      projeto    = "saldo-contrato"
      ambiente   = var.ambiente
      gerenciado = "terraform"
      camada     = "base-da-conta"
    }
  }
}

data "aws_partition" "atual" {}

locals {
  prefixo  = "saldo-contrato-${var.ambiente}"
  particao = data.aws_partition.atual.partition
  # ARNs dos recursos que o módulo principal (infra/pipeline) cria, todos com o mesmo prefixo.
  arn = "arn:${local.particao}"
}

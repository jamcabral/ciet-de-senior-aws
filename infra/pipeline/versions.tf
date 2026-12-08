terraform {
  required_version = ">= 1.11" # use_lockfile no backend S3 (bloqueio do estado sem DynamoDB)

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.6"
    }
  }

  # Estado remoto. O bucket, a chave (uma por ambiente) e a região são informados no init:
  #   terraform init -backend-config="bucket=..." -backend-config="key=saldo-contrato/<ambiente>/terraform.tfstate" \
  #                  -backend-config="region=..." -backend-config="use_lockfile=true"
  # Para validar sem conta AWS: terraform init -backend=false (é o que faz "make tf-validate").
  backend "s3" {}
}

provider "aws" {
  region = var.regiao

  default_tags {
    tags = {
      projeto       = "saldo-contrato"
      dominio       = "financas-contabilidade"
      classificacao = "confidencial"
      ambiente      = var.ambiente
      gerenciado    = "terraform"
    }
  }
}

data "aws_caller_identity" "atual" {}
data "aws_partition" "atual" {}

locals {
  prefixo   = "saldo-contrato-${var.ambiente}"
  conta     = data.aws_caller_identity.atual.account_id
  particao  = data.aws_partition.atual.partition
  warehouse = "s3://${aws_s3_bucket.dados.bucket}/warehouse"
  landing   = "s3://${aws_s3_bucket.dados.bucket}/landing"
  camadas   = ["bronze", "silver", "gold", "controle"]
  # Camadas de consumo: as que recebem estatísticas de coluna para os motores de consulta.
  camadas_com_estatisticas = ["silver", "gold"]
}

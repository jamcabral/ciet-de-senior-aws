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
  prefixo  = "saldo-contrato-${var.ambiente}"
  conta    = data.aws_caller_identity.atual.account_id
  particao = data.aws_partition.atual.partition
  camadas  = ["bronze", "silver", "gold", "controle"]
  # Um bucket por camada do lakehouse: o landing e um para cada database do catálogo. Os nomes
  # são montados aqui (e não lidos dos recursos) para serem conhecidos já no plano.
  nomes_dos_buckets = { for n in concat(["landing"], local.camadas) : n => "${local.prefixo}-${n}-${local.conta}" }
  landing           = "s3://${local.nomes_dos_buckets["landing"]}"
  # Onde ficam as tabelas de cada camada: a raiz do bucket dela. É o local do database no
  # catálogo, e o Iceberg cria cada tabela em <local do database>/<tabela>.
  local_da_camada = { for c in local.camadas : c => "s3://${local.nomes_dos_buckets[c]}" }
  # O local padrão (warehouse) do catálogo Iceberg: só vale para um database sem local próprio.
  # Todos os databases do pipeline têm o seu, então na prática ele não é usado; o parâmetro
  # continua porque o código dos jobs o exige (é o que localiza as tabelas no catálogo local).
  # Aponta para o bucket de controle, que todas as roles de job alcançam.
  warehouse = local.local_da_camada["controle"]
  # Camadas de consumo: as que recebem estatísticas de coluna para os motores de consulta.
  camadas_com_estatisticas = ["silver", "gold"]
}

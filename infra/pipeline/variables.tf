variable "regiao" {
  description = "Região AWS."
  type        = string
  default     = "sa-east-1"
}

# Sem valor padrão: o ambiente é sempre informado (envs/<ambiente>/terraform.tfvars).
variable "ambiente" {
  description = "Nome do ambiente (hml ou prd). Um ambiente por conta AWS."
  type        = string
  nullable    = false

  validation {
    condition     = contains(["hml", "prd"], var.ambiente)
    error_message = "Use hml ou prd."
  }
}

variable "warehouse_expiracao_dias" {
  description = "Dias até apagar o que os jobs gravam no warehouse. 0 = não expira (produção). Em hml, 7."
  type        = number
  default     = 0

  validation {
    condition     = var.warehouse_expiracao_dias >= 0 && floor(var.warehouse_expiracao_dias) == var.warehouse_expiracao_dias
    error_message = "Informe um número inteiro de dias, zero ou maior."
  }
}

variable "classe_de_execucao" {
  description = "Classe de execução dos jobs Glue. STANDARD: máquinas dedicadas e início imediato (produção, que tem janela de fechamento). FLEX: capacidade ociosa da AWS, com tarifa menor; o job pode demorar a começar e pode ser interrompido e retomado. Serve a homologação e a teste, não a quem tem horário para terminar."
  type        = string
  default     = "STANDARD"

  validation {
    condition     = contains(["STANDARD", "FLEX"], var.classe_de_execucao)
    error_message = "classe_de_execucao deve ser STANDARD ou FLEX."
  }
}

variable "glue_version" {
  description = "Versão do Glue. A 6.1 traz Spark 4.1.3, Python 3.14 e Iceberg 1.11.0 (formato V3), e envia a linhagem ao Glue Data Catalog por padrão."
  type        = string
  default     = "6.1"

  validation {
    # A linhagem no Glue Data Catalog só existe do 6.1 em diante (e o código usa try_cast, do Spark 4).
    condition     = tonumber(var.glue_version) >= 6.1
    error_message = "O pipeline exige o Glue 6.1 ou mais novo (linhagem no Glue Data Catalog)."
  }
}

variable "execucao_diaria" {
  description = "Há uma execução agendada todo dia neste ambiente? Liga a notificação do alarme de 26 horas sem fechamento. Nesta entrega não há agendamento em nenhum ambiente (execução à mão)."
  type        = bool
  default     = false
}

variable "email_alerta" {
  description = "E-mail que recebe os alertas de falha. Vazio = não cria a assinatura."
  type        = string
  default     = ""
}

variable "limite_quarentena" {
  description = "Fração de linhas reprovadas acima da qual a silver não publica o dia."
  type        = string
  default     = "0.15"
}

variable "limite_rejeitadas" {
  description = "Fração máxima de linhas do arquivo sem a estrutura do contrato (número de colunas diferente de 12). Abaixo dela, as linhas vão para bronze.lancamento_rejeitado; acima, a bronze bloqueia o dia."
  type        = string
  default     = "0.15"
}

variable "workers_avaliacao" {
  description = "Workers G.1X de cada avaliação do Glue Data Quality (o padrão do serviço é 5). A avaliação lê só o dia processado."
  type        = number
  default     = 5
  validation {
    condition     = var.workers_avaliacao >= 2
    error_message = "workers_avaliacao deve ser pelo menos 2."
  }
}

variable "registrar_eventos_spark" {
  description = "Grava o registro de eventos do Spark de cada execução no bucket de artefatos (spark-logs/), para abrir a interface do Spark no console do Glue e medir cada etapa: tempo, tarefas e volume embaralhado. Para investigar desempenho; em produção, ligar só enquanto se mede."
  type        = bool
  default     = false
}

variable "motor_qualidade" {
  description = "Como o job de reavaliação avulsa (qualidade) chama o Glue Data Quality; os jobs de camada usam sempre o transform, dentro do próprio job. transform: o transform EvaluateDataQuality roda dentro do job de qualidade, sobre o dia já lido (o modo que a AWS indica para pipelines; sem segundo cluster). catalogo: o job pede ao serviço uma avaliação da tabela do Data Catalog e espera (o serviço sobe um cluster próprio)."
  type        = string
  default     = "catalogo"

  validation {
    condition     = contains(["catalogo", "transform"], var.motor_qualidade)
    error_message = "motor_qualidade deve ser catalogo ou transform."
  }
}

variable "formato_origem" {
  description = "Formato do arquivo de origem no landing: csv (amostra do desafio) ou parquet (o do contrato de dados)."
  type        = string
  default     = "csv"
}

variable "alerta_quarentena" {
  description = "Fração de linhas reprovadas que gera AVISO (o dia é publicado). Abaixo do limite que bloqueia."
  type        = number
  default     = 0.10
}

variable "landing_dias_ate_arquivar" {
  description = "Dias sem nenhum acesso depois dos quais um arquivo do landing vai para a camada de arquivamento do S3 Intelligent-Tiering (Archive Access); com o dobro, vai para a Deep Archive Access. O serviço exige no mínimo 90. Arquivo arquivado tem de ser restaurado antes de ser lido de novo."
  type        = number
  default     = 90

  validation {
    condition     = var.landing_dias_ate_arquivar >= 90 && var.landing_dias_ate_arquivar <= 365
    error_message = "landing_dias_ate_arquivar deve estar entre 90 e 365 (a segunda camada usa o dobro, e o serviço aceita até 730)."
  }
}

variable "baldes_de_id" {
  description = "Em quantos baldes a tabela de ids publicados (silver.id_publicado) é dividida. A unicidade de id_transacao é global, contra todos os dias anteriores; a tabela de ids, dividida pelo próprio id, deixa o Spark cruzar os ids do dia com o histórico balde a balde, sem embaralhar o histórico. Vale na criação da tabela: mudar depois exige recriá-la. Dimensionar pelo acumulado: cada balde é lido por uma tarefa, com todos os ids já publicados nele (em produção, 512 baldes dão cerca de 20 MB por balde por dia e alguns GB por balde em um ano)."
  type        = number
  default     = 16

  validation {
    condition     = var.baldes_de_id >= 1
    error_message = "baldes_de_id deve ser pelo menos 1."
  }
}

# Dimensionamento por job. O padrão é o da amostra do desafio (200 mil linhas).
# O de produção (300 milhões de linhas por dia) está em envs/prd/terraform.tfvars, com a conta feita em
# docs/architecture.md.
variable "jobs" {
  description = "Configuração de cada job Glue."
  type = map(object({
    worker_type        = string # G.1X = 4 vCPU / 16 GB; G.2X = 8 vCPU / 32 GB (mesmo custo por vCPU, mais memória por executor). Os tipos Graviton (arm64, tarifa menor, padrão do Glue 6.1 para job sem tipo definido) ainda não são aceitos pelo provedor AWS do Terraform: ficam como evolução
    number_of_workers  = number # teto: com auto scaling, o Glue só sobe até aqui se precisar
    timeout_minutos    = number # derruba o job antes de estourar a janela de fechamento
    max_retries        = number # uma nova tentativa pelo próprio Glue; seguro porque todo job é idempotente (a DAG não repete)
    shuffle_partitions = number # o AQE só junta partições, nunca cria: o valor tem de comportar o volume
  }))
  default = {
    bronze = { worker_type = "G.1X", number_of_workers = 2, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 8 }
    silver = { worker_type = "G.1X", number_of_workers = 2, timeout_minutos = 40, max_retries = 1, shuffle_partitions = 8 }
    gold   = { worker_type = "G.1X", number_of_workers = 2, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 8 }
    # Reavaliação avulsa de uma camada (fora do fechamento): o job só pede a avaliação ao Glue Data
    # Quality, espera e registra a etapa. Sem nova tentativa: é disparado à mão, e quem dispara vê
    # o resultado.
    qualidade = { worker_type = "G.1X", number_of_workers = 2, timeout_minutos = 12, max_retries = 0, shuffle_partitions = 8 }
  }
  validation {
    condition     = toset(keys(var.jobs)) == toset(["bronze", "silver", "gold", "qualidade"])
    error_message = "jobs deve ter exatamente as chaves bronze, silver, gold e qualidade."
  }
}

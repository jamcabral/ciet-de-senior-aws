# Homologação: a mesma infraestrutura de produção, na conta de hml, rodando sob demanda (os jobs
# são disparados à mão; não há agendamento).
# Uso: terraform plan -var-file=envs/hml/terraform.tfvars
ambiente = "hml"

# hml não guarda histórico: o que os jobs gravam no warehouse expira em 7 dias, e a versão antiga
# é apagada 7 dias depois de expirar ou de ser excluída. É a rede de segurança de custo.
warehouse_expiracao_dias = 7

# Homologação não tem horário para terminar: os jobs usam a capacidade ociosa da AWS (FLEX), com
# tarifa menor. Produção fica em STANDARD (o padrão), por causa da janela de fechamento.
classe_de_execucao = "FLEX"

# Modo do job de reavaliação avulsa (qualidade): pelo transform do Glue Data Quality, dentro do
# job. Os jobs de camada usam sempre o transform, no fim do próprio job.
motor_qualidade = "transform"

# Dimensionamento para o teste de 32 milhões de linhas por dia (32 arquivos, ~5 GB de CSV).
# number_of_workers é o teto do auto scaling. Partições de shuffle: o AQE só junta, nunca cria;
# com 8 (o padrão da amostra), a silver teria mais de 1 GB por partição. Timeouts iguais aos do
# padrão. Para a amostra do desafio (66 mil linhas por dia) isto sobra, e o auto scaling não sobe.
jobs = {
  bronze    = { worker_type = "G.1X", number_of_workers = 4, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 32 }
  silver    = { worker_type = "G.1X", number_of_workers = 4, timeout_minutos = 40, max_retries = 1, shuffle_partitions = 96 }
  gold      = { worker_type = "G.1X", number_of_workers = 4, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 32 }
  qualidade = { worker_type = "G.1X", number_of_workers = 4, timeout_minutos = 12, max_retries = 0, shuffle_partitions = 32 }
}

# Mede cada etapa dos jobs (interface do Spark no console do Glue). Os registros ficam em
# spark-logs/ no bucket de artefatos.
registrar_eventos_spark = true

# Workers da avaliação pedida ao serviço no modo catalogo (sem efeito no modo transform, o de
# hml): o mínimo basta. O padrão do serviço (5) pagaria mais que o dobro.
workers_avaliacao = 2

# Consumo por SQL: Redshift Serverless com capacidade fixa de 4 RPUs, no máximo 750 s por consulta
# (teto de US$ 0,50 por consulta em São Paulo) e 8 RPU-hora por mês (US$ 4,78). Parado, não cobra
# computação. Os esquemas externos gold e controle são criados no deploy.
habilitar_redshift = true

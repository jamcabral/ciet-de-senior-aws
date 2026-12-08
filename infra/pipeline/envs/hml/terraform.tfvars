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

# Portão de qualidade pelo transform do Glue Data Quality, dentro do job (em medição: comparar
# custo e tempo com o modo catalogo antes de levar a produção).
motor_qualidade = "transform"

# Dimensionamento: o padrão de variables.tf (amostra do desafio, 2 workers G.1X por job).
# Para um teste de carga, repetir aqui o bloco "jobs" de envs/prd/terraform.tfvars.

# Avaliação do Glue Data Quality sobre a amostra (66 mil linhas por dia): o mínimo de workers
# basta. O padrão do serviço (5) pagaria mais que o dobro.
workers_avaliacao = 2

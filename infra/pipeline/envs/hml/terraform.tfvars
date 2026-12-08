# Homologação: a mesma infraestrutura de produção, na conta de hml, rodando sob demanda (a esteira
# dispara os jobs depois de cada merge; não há agendamento).
# Uso: terraform plan -var-file=envs/hml/terraform.tfvars
ambiente = "hml"

# hml não guarda histórico: o que os jobs gravam no warehouse expira em 7 dias, e a versão antiga
# é apagada 7 dias depois de expirar ou de ser excluída. É a rede de segurança de custo; a limpeza
# normal é feita pela esteira antes de cada validação.
warehouse_expiracao_dias = 7

# Dimensionamento: o padrão de variables.tf (amostra do desafio, 2 workers G.1X por job).
# Para um teste de carga, repetir aqui o bloco "jobs" de envs/prd/terraform.tfvars.

# Avaliação do Glue Data Quality sobre a amostra (66 mil linhas por dia): o mínimo de workers
# basta. São nove avaliações por validação; o padrão do serviço (5) pagaria mais que o dobro.
workers_avaliacao = 2

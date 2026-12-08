# Dimensionamento para a volumetria do enunciado (~300 milhões de lançamentos por dia).
# Estimativa de ordem de grandeza, a calibrar com teste de carga. A conta está em docs/architecture.md.
# Uso: terraform plan -var-file=envs/prd/terraform.tfvars
ambiente = "prd"

# Produção guarda o histórico: sem expiração no warehouse (0 = desligada). A retenção de
# 5 + 10 anos está em storage.tf.
warehouse_expiracao_dias = 0

# O fechamento é disparado à mão (Step Functions ou Airflow local): sem execução agendada, o
# alarme de "nenhum dia fechado em 26 horas" ficaria sempre disparado. Com agendamento, passar a true.
execucao_diaria = false

# Unicidade global de id_transacao, como o contrato pede: 0 = confere contra todo o histórico.
# Com anos de histórico, essa leitura cresce todo dia; a evolução para manter a regra global em
# escala é uma tabela só de ids, com bucket por id_transacao (docs/architecture.md, seção 7).
janela_unicidade_dias = "0"

jobs = {
  # 2 passadas em ~47 GB de CSV + shuffle de escrita; sem sort nem cache: G.1X basta.
  bronze = { worker_type = "G.1X", number_of_workers = 20, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 400 }
  # Join com o histórico (sort-merge), janela de deduplicação e cache: executor com mais memória.
  silver = { worker_type = "G.2X", number_of_workers = 20, timeout_minutos = 40, max_retries = 1, shuffle_partitions = 2000 }
  # Full outer join do saldo e quatro agregações sobre o dia em cache.
  gold = { worker_type = "G.2X", number_of_workers = 10, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 800 }
  # Reavaliação avulsa do portão de uma camada, à mão (o fechamento do dia não chama este job). No modo catalogo ele não processa os dados: pede a avaliação ao Glue Data Quality e espera.
  qualidade = { worker_type = "G.1X", number_of_workers = 2, timeout_minutos = 12, max_retries = 0, shuffle_partitions = 8 }
}

# Avaliação do Glue Data Quality sobre o dia (cerca de 300 milhões de linhas): estimativa, a
# calibrar no teste de carga junto com o prazo de 8 minutos da avaliação.
workers_avaliacao = 20

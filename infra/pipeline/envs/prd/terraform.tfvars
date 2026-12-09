# Dimensionamento para a volumetria do enunciado (~300 milhões de lançamentos por dia).
# Estimativa a partir de medições em homologação (até 32 milhões de linhas por dia), a confirmar
# com teste de carga. A conta está em docs/architecture.md, seção 7.
# Uso: terraform plan -var-file=envs/prd/terraform.tfvars
ambiente = "prd"

# Produção guarda o histórico: sem expiração no warehouse (0 = desligada). O ciclo de vida do
# landing (esfria sem acesso, expira em 15 anos) está em storage.tf; a camada fria das tabelas é
# desenho (docs/architecture.md, seção 8).
warehouse_expiracao_dias = 0

# O fechamento é disparado à mão (Step Functions ou Airflow local): sem execução agendada, o
# alarme de "nenhum dia fechado em 26 horas" ficaria sempre disparado. Com agendamento, passar a true.
execucao_diaria = false

# Unicidade global de id_transacao, como o contrato pede: contra todos os dias anteriores, sem
# janela. Os ids publicados ficam numa tabela só deles, dividida em baldes pelo id, e o cruzamento
# com os ids do dia não embaralha o histórico. 512 baldes: ~300 milhões de ids por dia dão cerca
# de 600 mil ids por balde e por dia (estimativa, a calibrar com teste de carga).
baldes_de_id = 512

jobs = {
  # 2 passadas em ~47 GB de CSV + shuffle de escrita; sem sort nem cache: G.1X basta.
  bronze = { worker_type = "G.1X", number_of_workers = 20, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 400 }
  # Cruzamento com a tabela de ids (balde a balde), janela de deduplicação e cache: executor com
  # mais memória.
  silver = { worker_type = "G.2X", number_of_workers = 20, timeout_minutos = 40, max_retries = 1, shuffle_partitions = 2000 }
  # Full outer join do saldo de todos os contratos e quatro agregações sobre o dia em cache. No
  # intervalo medido, a gold é dominada pelo número de contratos com saldo (240 a 400 milhões em
  # produção), não pelas linhas do dia: medido em homologação com 27,8 milhões de contratos, custou 2.172 DPU-s no dia de 32
  # milhões de lançamentos e 1.663 a 2.172 nos dias de 200 mil. A estimativa pede até 21 DPUs médios
  # para caber em 25 minutos; com 10 workers (20 DPUs) não havia folga. Com auto scaling, o número
  # é o teto.
  gold = { worker_type = "G.2X", number_of_workers = 20, timeout_minutos = 25, max_retries = 1, shuffle_partitions = 800 }
  # Reavaliação avulsa do portão de uma camada, à mão (o fechamento do dia não chama este job). No modo catalogo ele não processa os dados: pede a avaliação ao Glue Data Quality e espera.
  qualidade = { worker_type = "G.1X", number_of_workers = 2, timeout_minutos = 12, max_retries = 0, shuffle_partitions = 8 }
}

# Avaliação do Glue Data Quality sobre o dia (cerca de 300 milhões de linhas): estimativa, a
# calibrar no teste de carga junto com o prazo de 8 minutos da avaliação.
workers_avaliacao = 20

# Consumo por SQL: Redshift Serverless com capacidade fixa de 4 RPUs, no máximo 750 s por consulta
# (teto de US$ 0,50 por consulta em São Paulo) e 8 RPU-hora por mês (US$ 4,78). Parado, não cobra
# computação. Os esquemas externos gold e controle são criados no deploy.
habilitar_redshift = true
# Corte por linhas lidas: um dia do saldo por contrato em produção tem 240 a 400 milhões de linhas
# (80 milhões de contas x 3 a 5 contratos); o corte foi pensado para deixar passar a consulta de
# um dia inteiro e derrubar a que varre vários dias. Nas provas em homologação ele NÃO interrompeu
# leitura do lake (tabela externa): quem protege o custo é o tempo máximo e o limite mensal.
redshift_linhas_lidas_por_consulta = 500000000

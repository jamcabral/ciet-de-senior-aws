# Observabilidade: o que é registrado, onde ver e como mostrar

Tudo aqui usa serviço da AWS; o pipeline não mantém tabela ou painel próprio para isso. As imagens são do ambiente de homologação, em 2026-12-08, depois das execuções de teste com 1 milhão e 10 milhões de linhas fictícias.

| O que se quer saber | Serviço da AWS | Onde ver |
|---|---|---|
| O dia fechou? Em que etapa parou? | Tabela Iceberg `controle.fechamento_diario` no Glue Data Catalog | Notebook de consumo, bloco 1 e bloco 8 |
| Quanto tempo o fechamento levou | Step Functions (métrica `ExecutionTime`) | Painel, "Fechamento diário: tempo da execução" |
| Cada execução de job: situação, duração, DPU, erro | Tabela de sistema `job_runs` do AWS Glue (Glue 6.1) | SQL em `"s3tablescatalog/aws-glue"."metadata"."job_runs"`; console do Glue, *Job run monitoring* |
| Linhas por camada, quarentena | Log estruturado dos jobs no CloudWatch Logs, com filtros de métrica | Painel, "Volume do dia por camada" e "fração de linhas em quarentena" |
| Regras de qualidade aprovadas e reprovadas | AWS Glue Data Quality | Painel; aba *Data quality* de cada tabela |
| De onde veio cada tabela e cada coluna | Linhagem do AWS Glue Data Catalog (OpenLineage, nativa do Glue 6.1) | Aba *Lineage* da tabela; `scripts/aws/show_lineage.py` |
| Um número fugiu do padrão dos dias anteriores | Detecção de anomalias do AWS Glue Data Quality (estatísticas do bloco `Analyzers` de cada arquivo de regras) | Aba *Data quality* da tabela, gráfico de cada estatística; precisa de pelo menos três execuções |
| Algo saiu do normal | CloudWatch Alarms e EventBridge, com aviso por e-mail (SNS) | Lista de alarmes abaixo |

## Painel do CloudWatch (`saldo-contrato-<ambiente>-fechamento`)

Volume por camada: bronze, silver e gold andam juntas; a distância entre a bronze e a silver é a quarentena.

![Volume do dia por camada](img/observability/volume-by-layer.png)

Tempo de cada fechamento na máquina de estados (a latência do dia, do início da bronze ao dia fechado):

![Tempo do fechamento](img/observability/closing-duration.png)

Execuções do fechamento por resultado:

![Execuções do fechamento](img/observability/closing-runs.png)

Regras do Glue Data Quality por avaliação:

![Regras de qualidade](img/observability/data-quality-rules.png)

Duração de cada job, medida pelo próprio job:

![Duração dos jobs](img/observability/job-duration.png)

## Alarmes e avisos (SLA)

| Alarme ou regra | Dispara quando | Serviço |
|---|---|---|
| `sem-fechamento` | Nenhum dia fechado nas últimas 26 horas | CloudWatch Alarm sobre a métrica `DiaFechado` |
| `<job>-perto-do-limite-de-tempo` (um por job) | O job terminou, mas usou mais de 80% do limite de tempo | CloudWatch Alarm |
| `variacao-de-volume` | O volume do dia na silver mudou muito em relação ao dia anterior | CloudWatch Alarm |
| `quarentena-alta` | Fração em quarentena acima do nível de aviso | CloudWatch Alarm |
| `linhas-rejeitadas` | A bronze deixou linhas do arquivo fora da ingestão | CloudWatch Alarm |
| `job-falhou` | Job em FAILED, TIMEOUT ou STOPPED | EventBridge |
| `qualidade-reprovada` e `qualidade-reprovada-no-job` | Resultado do Glue Data Quality com regra reprovada | EventBridge |
| `fechamento-sem-sucesso` | Execução da máquina de estados que não terminou bem | EventBridge |

Além deles, a máquina de estados tem limite de 4 horas (a janela do fechamento) e cada job tem o próprio limite de tempo.

Visto disparando: em 2026-12-08 o alarme `variacao-de-volume` entrou em ALARM quando o volume passou de 1 milhão para 10 milhões de linhas entre dois dias seguidos. É o comportamento esperado do alarme.

Para listar o estado atual:

```bash
aws cloudwatch describe-alarms --alarm-name-prefix saldo-contrato-<ambiente> \
  --query 'MetricAlarms[].[AlarmName,StateValue]' --output table
```

## Linhagem

No Glue 6.1 os jobs enviam ao Glue Data Catalog o que leram e o que gravaram, sem código no script. Para ver:

```bash
python3 scripts/aws/show_lineage.py gold.saldo_contrato_diario --perfil <perfil da conta>
```

O script sobe pelos nós de origem e imprime o caminho em texto e em Mermaid. No console, é a aba *Lineage* de cada tabela.

## Execuções dos jobs por SQL (`job_runs`)

A tabela de sistema é ligada uma vez por conta e região (`infra/bootstrap/README.md`). Uma linha por execução de job que chegou ao estado final; a AWS gerencia a tabela e ninguém na conta altera uma linha.

```sql
SELECT * FROM "s3tablescatalog/aws-glue"."metadata"."job_runs" LIMIT 100
```

## Estado e retomada

- **Última sincronização:** o maior dia com a etapa `qualidade_gold` em `controle.fechamento_diario`.
- **Progresso de um dia:** as etapas já concluídas desse dia na mesma tabela.
- **Retomada:** reexecutar o dia. Cada job substitui o dia inteiro, então rodar de novo não duplica nada.
- **Job bookmarks do Glue:** ligados nos jobs. Hoje não mudam o que é lido, porque só acompanham leituras feitas pela API do Glue (DynamicFrame), e os jobs leem por DataFrame do Spark. Passam a fazer sentido com mais de uma entrega por dia.

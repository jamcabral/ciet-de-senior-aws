# Observabilidade: o que é registrado, onde ver e como mostrar

Tudo aqui usa serviço da AWS; o pipeline não mantém tabela ou painel próprio para isso. As imagens são do ambiente de homologação, em 2026-12-08, depois das execuções de teste com 1 milhão e 10 milhões de linhas fictícias; as execuções de 32 milhões de linhas e com origem em Parquet vieram depois e não aparecem nelas.

| O que se quer saber | Serviço da AWS | Onde ver |
|---|---|---|
| O dia fechou? Em que etapa parou? | Tabela Iceberg `controle.fechamento_diario` no Glue Data Catalog | Notebook de consumo, bloco 1 e bloco 8 |
| Quanto tempo o fechamento levou | Step Functions (métrica `ExecutionTime`) | Painel, "Fechamento diário: tempo da execução" |
| Cada execução de job: situação, duração, DPU, erro | Tabela de sistema `job_runs` do AWS Glue (Glue 6.1) | SQL em `"s3tablescatalog/aws-glue"."metadata"."job_runs"`; console do Glue, *Job run monitoring* |
| Linhas por camada, quarentena | Log estruturado dos jobs no CloudWatch Logs, com filtros de métrica | Painel, "Volume do dia por camada" e "fração de linhas em quarentena" |
| Regras de qualidade aprovadas e reprovadas | AWS Glue Data Quality | Painel; aba *Data quality* de cada tabela |
| De onde veio cada tabela e cada coluna | Linhagem do AWS Glue Data Catalog (OpenLineage, nativa do Glue 6.1) | Aba *Lineage* da tabela; `scripts/aws/show_lineage.py` |
| Um número fugiu do padrão dos dias anteriores | Detecção de anomalias do AWS Glue Data Quality (estatísticas do bloco `Analyzers` de cada arquivo de regras) | Aba *Data quality* da tabela, gráfico de cada estatística; precisa de pelo menos três execuções. Em homologação apontou a queda de 32 milhões para 200 mil linhas entre dois dias (`aws glue get-data-quality-result`, campo `Observations`) |
| Algo saiu do normal | CloudWatch Alarms e EventBridge, com aviso por e-mail (SNS) | Lista de alarmes abaixo |

## Painel do CloudWatch (`saldo-contrato-<ambiente>-fechamento`)

Volume por camada: bronze, silver e gold andam juntas; a distância entre a bronze e a silver é a quarentena.

![Volume do dia por camada](img/observability/volume-by-layer.png)

Tempo de cada fechamento na máquina de estados (a latência do dia, do início da bronze ao dia fechado):

![Tempo do fechamento](img/observability/closing-duration.png)

Execuções do fechamento por resultado:

![Execuções do fechamento](img/observability/closing-runs.png)

Regras do Glue Data Quality por avaliação (o número da conta foi ocultado na legenda):

![Regras de qualidade](img/observability/data-quality-rules.png)

Duração de cada job, medida pelo próprio job:

![Duração dos jobs](img/observability/job-duration.png)

## Alarmes e avisos (SLA)

| Alarme ou regra | Dispara quando | Serviço |
|---|---|---|
| `sem-fechamento` | Nenhum dia fechado nas últimas 26 horas. Existe, mas não notifica em nenhum ambiente enquanto não houver execução agendada (`execucao_diaria`) | CloudWatch Alarm sobre a métrica `DiaFechado` |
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

### Limitação conhecida: ponto de métrica que se perde

As métricas do pipeline (linhas por camada, quarentena, rejeitadas, duração do job, dia fechado) são extraídas do log por filtros de métrica do CloudWatch Logs. O filtro com padrão JSON só reconhece um evento de log que seja **um** objeto JSON. Quando o job escreve duas linhas no mesmo instante, a entrega de log do Glue às vezes as junta num único evento, e o filtro não conta nenhuma das duas.

- **Medido em homologação:** 4 de 155 eventos em 30 horas, sempre no fim do job (o último evento do job e o da linhagem saem juntos). Faltaram os pontos de `ContratosGold` e `DuracaoDoJob` das duas últimas execuções da gold e, uma vez, o `DiaFechado`.
- **O que não é afetado:** o evento continua no log, com todos os campos; o fechamento do dia está na tabela de controle; os avisos de job com falha, de regra de qualidade reprovada e de fechamento sem sucesso vêm de eventos dos serviços no EventBridge, não do log.
- **O que é afetado:** os gráficos do painel e os alarmes que leem essas métricas (`sem-fechamento`, `variacao-de-volume`, `quarentena-alta`, `linhas-rejeitadas`, `perto-do-limite-de-tempo`) podem não ver uma execução.
- **Correção prevista, não implementada:** o job publicar essas métricas direto no CloudWatch (`PutMetricData`), sem depender do formato do evento de log. Conferir um evento contra o filtro: `aws logs test-metric-filter`.

## Linhagem

A linhagem chega ao Glue Data Catalog por dois caminhos, que se somam no mesmo grafo:

1. **Captura automática do Glue 6.1:** a cada escrita, o Spark envia o que deduz do plano de execução (tabelas lidas, tabela gravada e, quando consegue, de quais colunas cada coluna saiu). Sem código no script.
2. **Declaração do próprio job** (`src/saldo_contrato/lineage.py`): ao terminar bem, cada job publica um evento com tudo o que leu e tudo o que gravou, pela API `PostLineageEvent`, que a AWS oferece para o código publicar a própria linhagem. As tabelas vão identificadas do jeito que o catálogo espera, para os dois caminhos formarem um grafo só.

O segundo caminho existe porque o primeiro não é completo. Em homologação, a captura automática registrou silver → gold, mas não a bronze como origem da silver nem a origem do saldo por contrato: nesses pontos o DataFrame gravado vem de um cache, ou a tabela lida é a mesma que será gravada. Com a declaração do job, o caminho inteiro fica registrado, independentemente do que o Spark deduz:

```mermaid
flowchart LR
  arquivo[("landing: fin_contabilidade_saldo_contrato")] --> jb(["bronze_job"])
  jb --> bronze[("bronze.lancamento_raw")]
  jb --> rej[("bronze.lancamento_rejeitado")]
  bronze --> js(["silver_job"])
  dominio[("landing: cosif_dominio")] --> js
  js --> silver[("silver.lancamento")]
  js --> quar[("silver.lancamento_quarentena")]
  js --> met[("silver.dq_metricas")]
  js --> cosif[("silver.cosif_dominio")]
  js --> ids[("silver.id_publicado")]
  silver --> jg(["gold_job"])
  cosif --> jg
  jg --> g1[("gold.saldo_contrato_diario")]
  jg --> g2[("gold.saldo_conta_diario")]
  jg --> g3[("gold.classificacao_cosif")]
  jg --> g4[("gold.reconciliacao_agencia")]
  jb & js & jg --> ctl[("controle.fechamento_diario")]
```

Para ver o que está registrado na conta:

```bash
python3 scripts/aws/show_lineage.py gold.saldo_conta_diario --perfil <perfil da conta>
```

O script sobe pelos nós de origem e imprime o caminho em texto e em Mermaid. No console, é a aba *Lineage* de cada tabela. Além do catálogo, toda linha carrega `_run_id` (a execução que a gravou) e `_arquivo_origem`.

Dois cuidados que a experiência em homologação deixou:

- As roles dos jobs e o limite de permissões precisam de `glue:PostLineageEvent` com recurso `*`. Com um ARN no limite, o Glue nega o envio e descarta os eventos sem derrubar o job (`docs/architecture.md`, seção 8).
- Falha ao publicar a linhagem vira aviso no log (`linhagem_nao_publicada`) e não derruba o job; o evento `linhagem_publicada` confirma o envio.

## Execuções dos jobs por SQL (`job_runs`)

A tabela de sistema é ligada uma vez por conta e região (`infra/bootstrap/README.md`). Em homologação ela está ligada e é atualizada minutos depois de cada execução (vista pela API do S3 Tables), mas ainda não foi consultada por SQL: falta integrar o S3 Tables ao Glue Data Catalog, outro passo único por conta, para o catálogo `s3tablescatalog/aws-glue` existir. Uma linha por execução de job que chegou ao estado final; a AWS gerencia a tabela e ninguém na conta altera uma linha.

```sql
SELECT * FROM "s3tablescatalog/aws-glue"."metadata"."job_runs" LIMIT 100
```

## Estado e retomada

- **Última sincronização:** o maior dia com a etapa `qualidade_gold` em `controle.fechamento_diario`.
- **Progresso de um dia:** as etapas já concluídas desse dia na mesma tabela.
- **Retomada:** reexecutar o dia. Cada job substitui o dia inteiro, então rodar de novo não duplica nada.
- **Job bookmarks do Glue:** ligados nos jobs. Hoje não mudam o que é lido, porque só acompanham leituras feitas pela API do Glue (DynamicFrame), e os jobs leem por DataFrame do Spark. Passam a fazer sentido com mais de uma entrega por dia.

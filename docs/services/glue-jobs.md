# AWS Glue (jobs)

## Responsabilidade neste projeto

O AWS Glue 6.1 (Spark 4.1.3, Python 3.14, Iceberg 1.11.0, modo ANSI ligado) executa o processamento. São três jobs por dia, em sequência: `bronze` (arquivo de origem para a tabela fiel), `silver` (tipos, regras de qualidade, quarentena e unicidade) e `gold` (saldos, classificação COSIF e reconciliação). Cada job termina no portão de qualidade da sua camada, no mesmo cluster ([glue-data-quality.md](glue-data-quality.md)).

Um quarto job, `qualidade`, existe só para reavaliar uma camada à mão, sem regravá-la. O fechamento do dia não o chama.

A regra de negócio, a idempotência (cada job substitui o dia inteiro num commit) e a ordem entre os dias ficam nos jobs e na tabela `controle.fechamento_diario`. Quem dispara os jobs em sequência é o orquestrador ([step-functions.md](step-functions.md), [airflow-mwaa.md](airflow-mwaa.md)) ou uma pessoa.

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Jobs `saldo-contrato-<ambiente>-bronze`, `-silver`, `-gold`, `-qualidade` | `infra/pipeline/jobs.tf` (recurso `aws_glue_job.job`), valores em `variables.tf` e `envs/<ambiente>/terraform.tfvars` | Comando `glueetl`, Python 3, Glue 6.1 (o Terraform recusa versão menor) |
| Scripts | `jobs/bronze_job.py`, `silver_job.py`, `gold_job.py`, `quality_job.py` | Pontos de entrada. Enviados ao bucket de artefatos com o hash no nome |
| Pacote `saldo_contrato` (zip) | `src/saldo_contrato/`, `jobs.tf` (`--extra-py-files`) | Lógica das camadas, importada pelos scripts |
| `--datalake-formats iceberg` e `--conf` do catálogo | `jobs.tf` (`conf_iceberg`), `src/saldo_contrato/config.py` | Carrega as bibliotecas do Iceberg e aponta o catálogo `glue_catalog` para o Glue Data Catalog e o S3 |
| `max_concurrent_runs = 1` | `jobs.tf` | Um dia de cada vez: saldo acumulado e unicidade dependem da ordem |
| `max_retries` | `variables.tf` | 1 nos jobs de camada (todo job é idempotente); 0 no de reavaliação |
| `timeout` | `variables.tf` | 25 min (bronze), 40 (silver), 25 (gold), 12 (qualidade) |
| `execution_class` | variável `classe_de_execucao` | FLEX em homologação, STANDARD em produção |
| `--enable-auto-scaling true` | `jobs.tf` | `number_of_workers` vira o teto |
| `--job-bookmark-option job-bookmark-enable` | `jobs.tf` | Bookmarks ligados (ver abaixo) |
| `--enable-spark-ui` e `--spark-event-logs-path` | `jobs.tf`, variável `registrar_eventos_spark` | Registro de eventos do Spark em `spark-logs/` no bucket de artefatos. Ligado em homologação, desligado por padrão |
| `--enable-metrics`, `--enable-observability-metrics`, `--custom-logGroup-prefix` | `jobs.tf` | Métricas e logs: ver [cloudwatch.md](cloudwatch.md) |
| Parâmetros por job | `jobs.tf` (`argumentos_comuns`, `argumentos_do_job`) | Todos: `--ambiente aws`, `--warehouse` (o local padrão que o catálogo Iceberg do Glue exige: aponta para o bucket de controle e só valeria para um database sem local próprio, o que não existe; `versions.tf`, `local.warehouse`), `--prefixo_regras` (nome sob o qual o portão publica o resultado). bronze: `--caminho_origem`, `--formato_origem` (`csv` por padrão nos dois ambientes), `--limite_rejeitadas`; silver: `--caminho_cosif`, `--limite_quarentena`, `--baldes_de_id`; qualidade: `--role_qualidade`, `--workers_avaliacao`, `--motor_qualidade`. `--dt_processamento` é passado a cada execução (e `--camada`, no job de reavaliação) |
| `spark.sql.shuffle.partitions`, alvo de 128 MB por partição no AQE | `jobs.tf` | O AQE só junta partições; o valor por job tem de comportar o volume |
| Tabela de sistema `job_runs` | `infra/bootstrap/README.md` (passo 7, comando manual, uma vez por conta) | Histórico das execuções consultável por SQL |

Dimensionamento por ambiente:

| Job | Homologação | Produção |
|---|---|---|
| bronze | G.1X, teto de 4 workers, 32 partições de shuffle | G.1X, teto de 20, 400 partições |
| silver | G.1X, teto de 4, 96 partições | G.2X, teto de 20, 2.000 partições |
| gold | G.1X, teto de 4, 32 partições | G.2X, teto de 20, 800 partições |
| qualidade | G.1X, teto de 4, 32 partições | G.1X, 2 workers, 8 partições |

A tabela mostra o que está no código. Produção recebe estes valores na promoção para a `main`.

O dimensionamento de produção é estimativa para cerca de 300 milhões de lançamentos por dia, feita a partir das medições de homologação (até 32 milhões de linhas num dia) e a confirmar com teste de carga. O teto da gold em produção é 20 workers porque ela cresce com o número de contratos com saldo, não com as linhas do dia. O de homologação foi escolhido para o teste de 32 milhões de linhas.

**FLEX e STANDARD.** STANDARD usa máquinas dedicadas e começa na hora: é o de produção, que tem janela de fechamento. FLEX usa capacidade ociosa, com tarifa menor; pode demorar a começar e ser interrompido e retomado. Tarifas de São Paulo (API de preços da AWS, 2026-12-08): US$ 0,483 por DPU-hora (padrão, Glue 6.0 em diante) e US$ 0,315 (FLEX).

**Bookmarks.** Ficam ligados por decisão (usar o recurso nativo do serviço), mas hoje não registram nem alteram nada: os jobs não chamam `job.init` nem `job.commit`. Não mudam o que os jobs leem: o bookmark só acompanha leituras feitas pela API do Glue (DynamicFrame com `transformation_ctx`, entre `job.init` e `job.commit`), e os jobs leem por DataFrame do Spark e por tabela Iceberg. A carga é um conjunto de arquivos por dia, e reprocessar um dia tem de reler o arquivo, o que um bookmark ativo impediria. Passam a fazer sentido com mais de uma entrega por dia.

**Nova tentativa.** O Glue repete o job de camada uma vez, em outra execução (`PreviousRunId` aponta para a primeira). Como o portão está dentro do job, uma regra reprovada também custa a reexecução antes de a falha ser definitiva. O orquestrador não repete; só acompanha a nova tentativa.

**Tipos de worker Graviton.** Ficaram de fora: o provedor AWS do Terraform usado ainda recusa esses tipos.

## Como ver e operar

Rodar um job para um dia e acompanhar:

```bash
aws glue start-job-run --job-name saldo-contrato-<ambiente>-bronze \
  --arguments '{"--dt_processamento":"AAAA-MM-DD"}' --profile <perfil>
aws glue get-job-runs --job-name saldo-contrato-<ambiente>-bronze --max-results 5 \
  --query 'JobRuns[].[Id,JobRunState,ExecutionTime,DPUSeconds,ErrorMessage]' --output table --profile <perfil>
```

Reavaliar uma camada à mão (reabre o portão do dia; ver [`../runbook.md`](../runbook.md)):

```bash
aws glue start-job-run --job-name saldo-contrato-<ambiente>-qualidade \
  --arguments '{"--dt_processamento":"AAAA-MM-DD","--camada":"silver"}' --profile <perfil>
```

Parar uma execução:

```bash
aws glue batch-stop-job-run --job-name saldo-contrato-<ambiente>-silver --job-run-ids <id da execução> --profile <perfil>
```

Ver a definição implantada (script, argumentos, workers):

```bash
aws glue get-job --job-name saldo-contrato-<ambiente>-silver --profile <perfil>
```

No console: AWS Glue > ETL jobs > *Job run monitoring* (situação, duração e DPU de cada execução). Com o registro de eventos ligado, a aba *Spark UI* da execução mostra etapas, tarefas e volume embaralhado.

Tabela de sistema `job_runs` (uma linha por execução que chegou ao estado final):

```bash
aws glue get-system-table --system-table-type GLUE_JOB_RUNS --profile <perfil>   # Status = ACTIVE
```

```sql
SELECT * FROM "s3tablescatalog/aws-glue"."metadata"."job_runs" LIMIT 100
```

O catálogo `s3tablescatalog/aws-glue` só aparece depois da integração do S3 Tables com o Glue Data Catalog (`infra/bootstrap/README.md`, passo 7). Esta consulta ainda não foi executada em nenhuma conta.

Antes de redisparar um job que falhou, confira se a nova tentativa do Glue ainda está rodando: um disparo novo falha por limite de execuções simultâneas.

## Situação

Executado em homologação, no Glue 6.1, com dados fictícios (`scripts/generate_synthetic_data.py`). As linhas da tabela até a de 2026-12-12 pela máquina de estados são de quando as camadas eram pastas de um bucket único (seis dias fechados, de 2026-12-07 a 2026-12-12); na troca para um bucket por camada as tabelas foram recriadas, e os dias fechados hoje são 2026-12-12 e 2026-12-13 (as duas últimas linhas). Da quarta linha em diante, o desenho é o atual (três jobs com o portão dentro), em FLEX, com teto de 4 workers G.1X. As medições de volume citadas foram feitas quando as camadas eram pastas de um bucket único; a divisão em um bucket por camada foi aplicada em homologação em 2026-12-09 e exercitada com dois dias fictícios de 200 mil linhas (2026-12-12 e 2026-12-13).

| Execução | Resultado medido |
|---|---|
| 1 milhão de linhas, portão por catálogo, STANDARD, 2 workers | 553 DPU-s nos jobs de dados; 1.077 DPU-s nos portões, mais três avaliações externas (0,17 DPU-hora) |
| 10 milhões, portão em job separado pelo transform, FLEX, 2 workers | 1.314 DPU-s nos jobs de dados; 1.285 DPU-s nos portões |
| 10 milhões, FLEX, teto de 4 workers, portão ainda em job separado | 1.794 DPU-s nos jobs de dados; 1.070 DPU-s nos portões. O teto de 4 encareceu sem acelerar |
| 10 milhões, três jobs com o portão dentro (desenho atual), teto de 4 | Sucesso em 19 min 14 s. bronze 208 s / 611 DPU-s; silver 476 s / 1.448; gold 334 s / 1.092. Total 3.151 DPU-s. Mais rápido que o desenho anterior (26 min), não mais barato |
| 32 milhões, primeira execução, antes da correção de desempenho | Sucesso em 54 min. bronze 329 s / 1.102 DPU-s; silver 1.693 s / 6.145; gold 1.043 s / 2.954. Total 10.201 DPU-s (2,83 DPU-hora; US$ 0,89 em FLEX). 32.000.000 lidas, 29.468.031 válidas, 2.531.969 em quarentena (7,9%). Dia fechado |
| 32 milhões (dia 2026-12-09, reprocesso de um dia já fechado), depois da correção | Execução em cerca de 29 min (26 min somando os três jobs). bronze 209 s / 661 DPU-s (portão: 43 s); silver 695 s / 2.214 (portão: 204 s); gold 654 s / 2.172 (portão: 267 s). Total 5.047 DPU-s (US$ 0,44 em FLEX). Regras aprovadas: 6, 15 e 12. Mesmos números da primeira execução |
| 200 mil linhas, origem em Parquet particionado (dia 2026-12-10) | Dia fechado. bronze 157 s / 230 DPU-s; silver 227 s / 509; gold 616 s / 2.172 |
| 200 mil linhas, CSV, disparado pela DAG no Airflow local (dia 2026-12-11) | Dia fechado em 14 min 28 s. bronze 121 s / 262 DPU-s; silver 159 s / 322; gold 525 s / 1.663. Total 2.247 DPU-s |
| 200 mil linhas, CSV, pela máquina de estados, com a conferência de cabeçalho pelo critério do Spark (dia 2026-12-12) | Dia fechado; execução em 20 min 43 s (15 min somando os três jobs). bronze 132 s / 317 DPU-s; silver 202 s / 469; gold 563 s / 1.931. Total 2.717 DPU-s. 200.000 lidas, 184.436 válidas, 15.564 em quarentena. Regras aprovadas: 6, 15 e 12 |
| 200 mil linhas, um bucket por camada, tabelas recriadas (dia 2026-12-12, o primeiro) | Dia fechado em 10 min 16 s. bronze 147 s / 352 DPU-s; silver 210 s / 451; gold 131 s / 350. Total 1.153 DPU-s. 184.436 válidas, 15.564 em quarentena; 184.436 contratos na gold |
| 200 mil linhas, um bucket por camada (dia 2026-12-13, o segundo) | Dia fechado em 11 min 54 s. bronze 119 s / 239 DPU-s; silver 244 s / 415; gold 196 s / 422. Total 1.076 DPU-s. 184.306 válidas, 15.694 em quarentena; 300.900 contratos na gold, o mesmo número lido pelo Redshift |

O que essas execuções confirmaram:

- Jobs gravando e lendo Iceberg V3 pelo Glue Data Catalog; leitura do landing por dia e por agência; execução FLEX.
- **Unicidade global na AWS:** a tabela de ids em baldes rodou na conta (carga inicial, cruzamento, exclusão e acréscimo). A configuração do cruzamento por baldes vale só durante o cruzamento.
- **Correção de desempenho.** Na primeira execução de 32 milhões, os portões somaram 1.739 s contra 1.326 s de trabalho. Causa vista no registro de eventos do Spark: a configuração de *storage-partitioned join*, ligada na sessão inteira, fazia cada partição de tabela Iceberg ser lida por uma tarefa só. Com a configuração só no cruzamento dos ids, os mesmos 32 milhões caíram de 10.201 para 5.047 DPU-s e de 54 para cerca de 29 minutos.
- **Idempotência na AWS.** A repetição reprocessou um dia já fechado e deu os mesmos números: 29.468.031 linhas válidas, 2.531.969 em quarentena, 484.621 ids duplicados; totais de controle sem divergência.
- **Origem em Parquet na AWS:** pasta `dt_processamento=AAAA-MM-DD/`, dia fechado.
- **No intervalo medido, a gold custa pelo número de contratos, não pelas linhas do dia.** Com os mesmos 27,8 milhões de contratos, foram 2.172 DPU-s no dia de 32 milhões de transações e 2.172 e 1.663 DPU-s nos dois dias de 200 mil, porque a partição diária do saldo traz todos os contratos com saldo. A diferença entre 1.663 e 2.172 é a variação entre execuções.
- **Linhagem declarada pelos jobs:** os três registraram `linhagem_publicada` ([glue-data-catalog.md](glue-data-catalog.md)).

O que ainda está pendente ou nunca foi exercitado:

| Item | Situação |
|---|---|
| Produção | Jobs implantados pela esteira; **nenhum rodou** |
| Nova tentativa do Glue (`max_retries = 1`) | Configurada. Não há registro de uma execução em que ela tenha ocorrido na conta |
| Bookmarks | Ligados; por desenho não alteram a leitura. Não há comportamento a validar |
| Tabela de sistema `job_runs` | Ligada e ACTIVE em homologação; **ainda não consultada por SQL**. Segundo o guia da base (`infra/bootstrap/README.md`, passo 7), a consulta por SQL exige antes integrar o S3 Tables ao Glue Data Catalog, uma vez por conta e região, e essa integração não foi feita em homologação. Não ligada em produção |
| Formato de origem no Terraform | `formato_origem` é `csv` nos dois ambientes. A execução em Parquet de homologação está medida acima; como o formato foi informado nela não foi conferido nesta revisão |
| Dimensionamento de produção e volume do enunciado | Estimativa. O maior volume medido é 32 milhões de linhas num dia |
| Classe STANDARD | É a de produção. O desenho atual (portão dentro do job) só foi medido em FLEX |
| Métricas extraídas do log no fim do job | Pontos de `ContratosGold` e `DuracaoDoJob` da gold se perderam em duas execuções. É a limitação conhecida dos filtros de métrica, não corrigida; o evento continua no log ([cloudwatch.md](cloudwatch.md)) |
| Notebook de consumo | Nunca executado na AWS; as estatísticas de coluna foram geradas para uma tabela da gold ([glue-data-catalog.md](glue-data-catalog.md), [consumo-redshift-athena.md](consumo-redshift-athena.md)) |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Workers Graviton:** tarifa menor; fora por limitação do provedor do Terraform.
- **Leitura por DynamicFrame com bookmarks efetivos:** só faria sentido com carga incremental dentro do dia.
- **Glue Workflows e Triggers:** orquestração e agendamento do próprio Glue. A sequência fica no Step Functions e na DAG.
- **Configuração de segurança do Glue (security configuration):** criptografia de logs, bookmarks e dados por configuração do job. A criptografia aqui vem do bucket e dos grupos de log; a análise estática aponta essa ausência como exceção conhecida.
- **Conexões e execução em VPC:** os jobs só acessam S3 e o catálogo, sem rede privada.
- **Glue Streaming:** a carga é diária, em lote.
- **Crawlers:** as tabelas são criadas pelos jobs, com schema explícito; não há o que descobrir.
- **Sessões interativas para desenvolvimento:** o desenvolvimento é em Docker local. A sessão interativa só aparece no notebook de consumo ([consumo-redshift-athena.md](consumo-redshift-athena.md)).
- **Job run insights:** diagnóstico automático de falhas do Spark; não ligado.

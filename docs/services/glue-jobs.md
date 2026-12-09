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
| Parâmetros por job | `jobs.tf` (`argumentos_do_job`) | bronze: `--caminho_origem`, `--formato_origem`, `--limite_rejeitadas`; silver: `--caminho_cosif`, `--limite_quarentena`, `--baldes_de_id`; qualidade: `--role_qualidade`, `--workers_avaliacao`, `--motor_qualidade`. `--dt_processamento` é passado a cada execução |
| `spark.sql.shuffle.partitions`, alvo de 128 MB por partição no AQE | `jobs.tf` | O AQE só junta partições; o valor por job tem de comportar o volume |
| Tabela de sistema `job_runs` | `infra/bootstrap/README.md` (passo 7, comando manual, uma vez por conta) | Histórico das execuções consultável por SQL |

Dimensionamento por ambiente:

| Job | Homologação | Produção |
|---|---|---|
| bronze | G.1X, teto de 4 workers, 32 partições de shuffle | G.1X, teto de 20, 400 partições |
| silver | G.1X, teto de 4, 96 partições | G.2X, teto de 20, 2.000 partições |
| gold | G.1X, teto de 4, 32 partições | G.2X, teto de 10, 800 partições |
| qualidade | G.1X, teto de 4, 32 partições | G.1X, 2 workers, 8 partições |

O dimensionamento de produção é estimativa para cerca de 300 milhões de lançamentos por dia, a calibrar com teste de carga. O de homologação foi escolhido para o teste de 32 milhões de linhas.

**FLEX e STANDARD.** STANDARD usa máquinas dedicadas e começa na hora: é o de produção, que tem janela de fechamento. FLEX usa capacidade ociosa, com tarifa menor; pode demorar a começar e ser interrompido e retomado. Tarifas de São Paulo (API de preços da AWS, 2026-12-08): US$ 0,483 por DPU-hora (padrão, Glue 6.0 em diante) e US$ 0,315 (FLEX).

**Bookmarks.** Ficam ligados para o estado de cada execução ficar registrado no serviço. Não mudam o que os jobs leem: o bookmark só acompanha leituras feitas pela API do Glue (DynamicFrame com `transformation_ctx`, entre `job.init` e `job.commit`), e os jobs leem por DataFrame do Spark e por tabela Iceberg. A carga é um conjunto de arquivos por dia, e reprocessar um dia tem de reler o arquivo, o que um bookmark ativo impediria. Passam a fazer sentido com mais de uma entrega por dia.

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

Antes de redisparar um job que falhou, confira se a nova tentativa do Glue ainda está rodando: um disparo novo falha por limite de execuções simultâneas.

## Situação

Executado em homologação, no Glue 6.1, FLEX, com dados fictícios (`scripts/generate_synthetic_data.py`):

| Execução | Resultado medido |
|---|---|
| 1 milhão de linhas, portão por catálogo, STANDARD, 2 workers | 553 DPU-s nos jobs de dados; 1.077 DPU-s nos portões, mais três avaliações externas (0,17 DPU-hora) |
| 10 milhões, portão em job separado pelo transform, FLEX, 2 workers | 1.314 DPU-s nos jobs de dados; 1.285 DPU-s nos portões |
| 10 milhões, FLEX, teto de 4 workers, portão ainda em job separado | 1.794 DPU-s nos jobs de dados; 1.070 DPU-s nos portões. O teto de 4 encareceu sem acelerar |
| 10 milhões, três jobs com o portão dentro (desenho atual), teto de 4 | Sucesso em 19 min 14 s. bronze 208 s / 611 DPU-s; silver 476 s / 1.448; gold 334 s / 1.092. Total 3.151 DPU-s. Mais rápido que o desenho anterior (26 min), não mais barato |
| 32 milhões, três jobs, teto de 4 | Sucesso em 54 min. bronze 329 s / 1.102 DPU-s; silver 1.693 s / 6.145; gold 1.043 s / 2.954. Total 10.201 DPU-s (2,83 DPU-hora; US$ 0,89 em FLEX). 32.000.000 lidas, 29.468.031 válidas, 2.531.969 em quarentena (7,9%). Dia fechado |

O que essas execuções confirmaram: jobs gravando e lendo Iceberg V3 pelo Glue Data Catalog; leitura do landing por dia e por agência; execução FLEX; a tabela de ids em baldes rodando na AWS (carga inicial, cruzamento, exclusão e acréscimo).

O que ainda está pendente ou nunca foi exercitado:

| Item | Situação |
|---|---|
| Produção | Jobs implantados; **nenhum rodou**. Produção está atrás de homologação: as mudanças mais recentes ainda não foram promovidas |
| Correção de desempenho medida no teste de 32 milhões | No teste, os portões somaram 1.739 s contra 1.326 s de trabalho. Causa vista no registro de eventos do Spark: a configuração de *storage-partitioned join*, ligada na sessão inteira, fazia cada partição de tabela Iceberg ser lida por uma tarefa só. A configuração passou a valer só durante o cruzamento dos ids, com teste local. **Falta medir de novo na conta** |
| Nova tentativa do Glue (`max_retries = 1`) | Configurada. As fontes não registram uma execução em que ela tenha ocorrido na conta |
| Bookmarks | Ligados; por desenho não alteram a leitura. Não há comportamento a validar |
| Tabela de sistema `job_runs` | Ligada e ACTIVE em homologação; **ainda não consultada por SQL**. Não ligada em produção |
| Origem em Parquet (`--formato_origem parquet`) | Escrita e testada localmente; não exercitada na conta |
| Dimensionamento de produção e volume do enunciado | Estimativa. O maior volume medido é 32 milhões de linhas num dia |
| Classe STANDARD | É a de produção. O desenho atual (portão dentro do job) só foi medido em FLEX |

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

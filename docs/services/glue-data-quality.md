# AWS Glue Data Quality

## Responsabilidade neste projeto

O Glue Data Quality é o portão de cada camada. Depois de gravar, o job da camada avalia as linhas do dia na tabela principal com regras em DQDL. Se todas passam, o job grava no controle a etapa `qualidade_<camada>`. Se alguma reprova ou dá erro, o job falha, a etapa não é gravada e a camada seguinte não roda. O dia só está fechado com `qualidade_gold`.

O portão está na tabela de controle, não só no orquestrador: a silver exige `qualidade_bronze`, a gold exige `qualidade_silver`. Quem dispara um job à mão, fora de ordem, é barrado pelo próprio job.

O serviço não separa linhas válidas de inválidas: isso é do job da silver (`quality_rules.py`, quarentena). As regras do portão são uma conferência independente: numa camada correta, todas passam, e uma reprovação indica defeito no job. A avaliação olha só o dia processado, para o tempo não crescer com o histórico.

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Regras por camada | `src/saldo_contrato/rules/bronze.dqdl`, `silver.dqdl`, `gold.dqdl` | Uma fonte só: os mesmos arquivos vão no pacote dos jobs e são registrados no serviço |
| Conjuntos de regras `saldo-contrato-<ambiente>-bronze`, `-silver`, `-gold` | `infra/pipeline/observability.tf` (`aws_glue_data_quality_ruleset.camada`) | Registro no serviço. Não ficam presos às tabelas, que só existem depois da primeira execução |
| Regras de alerta | `src/saldo_contrato/rules/gold_alerta.dqdl`; conjunto `saldo-contrato-<ambiente>-gold-alerta` em `observability.tf` | Avisam e não bloqueiam |
| Portão dentro do job | `src/saldo_contrato/quality_gate.py` (`portao_da_camada`, `avaliar_no_job`), chamado em `jobs/bronze_job.py`, `silver_job.py`, `gold_job.py` | Transform `EvaluateDataQuality` sobre as linhas do dia, no mesmo cluster do job |
| Opções do transform | `quality_gate.py` | `dataQualityEvaluationContext` = nome do conjunto; publicação de resultados e de métricas no CloudWatch ligadas; `observations.scope = ALL`; `performanceTuning.caching = CACHE_NOTHING` |
| Bloco `Analyzers` em cada arquivo de regras | `src/saldo_contrato/rules/*.dqdl` | Estatísticas guardadas a cada execução para a detecção de anomalias |
| Job de reavaliação `saldo-contrato-<ambiente>-qualidade` | `jobs/quality_job.py`, `infra/pipeline/jobs.tf` | Reavaliar uma camada à mão, sem regravá-la |
| Variável `motor_qualidade` | `infra/pipeline/variables.tf`, `envs/hml/terraform.tfvars` | Motor do job de reavaliação: `transform` em homologação, `catalogo` (o padrão) em produção |
| Variável `workers_avaliacao` | `variables.tf`, `envs/*/terraform.tfvars` | Workers da avaliação no motor `catalogo`: 2 em homologação, 20 em produção (estimativa) |
| Role `saldo-contrato-<ambiente>-qualidade` | `infra/pipeline/observability.tf` | A que o serviço assume no motor `catalogo`: lê as regras, as três camadas e publica o resultado. Não grava em tabela |
| Permissão `glue:PublishDataQuality` nas roles dos jobs | `infra/pipeline/iam.tf` | O próprio job publica o resultado da avaliação feita pelo transform |
| Regras de evento para regra reprovada | `infra/pipeline/observability.tf` | Ver [eventbridge-sns.md](eventbridge-sns.md) |
| Avaliador local | `src/saldo_contrato/dqdl.py` | Fora da AWS o serviço não existe. Avalia o subconjunto de DQDL que os arquivos usam, para a demonstração e os testes. Não calcula nota, não guarda histórico, não detecta anomalia |

Regras por camada:

| Camada | Tabela avaliada | Regras | O que conferem |
|---|---|---|---|
| Bronze | `bronze.lancamento_raw` | 6 | O dia tem linhas, 16 colunas, partição e colunas de linhagem preenchidas |
| Silver | `silver.lancamento` | 15 | Chave `id_transacao` no dia, completude, valor positivo, domínios de tipo de contrato e de lançamento, data do lançamento não posterior ao processamento |
| Gold | `gold.saldo_contrato_diario` | 12 | Chave `dt_referencia` + `id_contrato`, completude, créditos e débitos não negativos, movimento = créditos − débitos |
| Gold (alerta) | `gold.saldo_conta_diario` | 2 | Contas com mais contratos que Q3 + 1,5 × (Q3 − Q1); média de contratos por conta fora de 3 a 5 |

Analisadores: bronze `RowCount`; silver `RowCount`, `Mean "valor_lancamento"`, `DistinctValuesCount "cod_agencia"`; gold `RowCount`, `Sum "vl_movimento_dia"`, `Sum "vl_saldo_acumulado"`; alerta `RowCount`, `Mean` e `StandardDeviation` de `qt_contratos`.

**Regras de alerta.** São avaliadas pelo job da gold, logo depois das regras da camada. Uma reprovação fica no log (`alerta_de_qualidade`) e o resultado publicado dispara o aviso por e-mail. É alerta e não quarentena porque a regra é sobre a conta, não sobre o lançamento: retirar os lançamentos de uma conta deixaria errados o saldo dela e a reconciliação.

**Detecção de anomalias.** Com `observations.scope = ALL`, o serviço guarda as estatísticas das regras e dos analisadores a cada execução e, com pelo menos três pontos, passa a apontar o valor que foge do previsto. Anomalia é observação: não reprova regra nem bloqueia o dia.

**Os dois motores do job de reavaliação.**

| Motor | Como funciona | Onde |
|---|---|---|
| `transform` | O transform `EvaluateDataQuality` roda dentro do job, sobre as linhas do dia já lidas. Sem segundo cluster | Homologação |
| `catalogo` | O job pede ao serviço uma avaliação da tabela do Data Catalog (`StartDataQualityRulesetEvaluationRun`, com `PreProcessingQuery` limitando ao dia), espera e lê o resultado. O serviço sobe um cluster próprio. Prazo de 8 minutos na avaliação, 12 no job. Um conjunto de regras por pedido: as regras de alerta são uma segunda avaliação | Produção |

O portão do fechamento usa sempre o transform, nos dois ambientes. As regras DQDL são as mesmas nos dois motores.

O job de reavaliação reabre o portão do dia enquanto avalia e invalida as etapas seguintes desse dia e dos dias posteriores. Só deve ser usado quando a intenção é reprocessar.

## Como ver e operar

Ver os conjuntos registrados e os resultados recentes:

```bash
aws glue list-data-quality-rulesets --query 'Rulesets[].Name' --profile <perfil>
aws glue get-data-quality-ruleset --name saldo-contrato-<ambiente>-silver --profile <perfil>
aws glue list-data-quality-results --max-results 10 --profile <perfil>
aws glue get-data-quality-result --result-id <id do resultado> --profile <perfil>
```

No console: AWS Glue > Data Catalog > Tables > a tabela (`bronze.lancamento_raw`, `silver.lancamento` ou `gold.saldo_contrato_diario`) > aba *Data quality*: nota, histórico e, com três execuções ou mais, o gráfico de cada estatística.

No log do job (grupo `/aws-glue/jobs/saldo-contrato-<ambiente>/output`), o evento `portao_de_qualidade` traz o número de regras e de reprovadas; `job_falhou` lista as regras reprovadas. Consultas prontas em [cloudwatch.md](cloudwatch.md).

Reavaliar uma camada:

```bash
aws glue start-job-run --job-name saldo-contrato-<ambiente>-qualidade \
  --arguments '{"--dt_processamento":"AAAA-MM-DD","--camada":"gold"}' --profile <perfil>
```

Localmente: `make qualidade CAMADA=gold DIA=AAAA-MM-DD`.

Regra nova: entra no arquivo DQDL da camada, com teste. Só use tipos de regra e de analisador que constem na referência do DQDL: o serviço recusa o arquivo inteiro por um nome inválido.

## Situação

| Item | Situação |
|---|---|
| Conjuntos de regras das três camadas e role de avaliação | Implantados em homologação e em produção |
| Conjunto de regras de alerta e regra de evento `qualidade-reprovada-no-job` | Em homologação. Produção os recebe na promoção desta versão para a `main` |
| Portão dentro do job, pelo transform | Executado em homologação nas três camadas, em tabelas Iceberg V3, com 10 milhões e com 32 milhões de linhas fictícias e com origem em Parquet (200 mil linhas): 6, 15 e 12 regras aprovadas; resultados publicados no serviço; `dia_fechado` emitido pelo job da gold. Cinco dias fechados: 2026-12-07 a 2026-12-11 |
| Regras de alerta | Avaliadas em homologação; nos dados fictícios as duas passaram. Na amostra do desafio (só local) a média por dia é 1,38, 1,72 e 2,06 e o alerta da média dispara nos três dias; o da cerca dispara nos dias 20 e 21 (383 e 1.039 contas) |
| Detecção de anomalias | Vista apontando desvios em homologação: no dia de 200 mil linhas que veio depois dos dias de 32 milhões, as observações registraram a contagem de linhas abaixo do limite inferior aprendido na bronze e na silver (200.000 contra 23,3 milhões), o número de agências distintas (1 contra o mínimo de 23), a média do valor do lançamento e a soma do movimento na gold. A observação não bloqueia o dia; fica no resultado (`aws glue get-data-quality-result`, campo `Observations`) |
| Uma reprovação de verdade na conta | **Nunca aconteceu.** Os passos do runbook para regra reprovada são os esperados, não os conferidos |
| E-mail de alerta de qualidade | Nenhuma regra reprovou depois da assinatura, então não houve o que enviar. Assinatura do tópico confirmada |
| Motor `catalogo` | Rodou em homologação numa medição anterior, com o portão ainda em job separado. Num desses testes o portão da gold falhou por enviar dois conjuntos de regras no mesmo pedido (o serviço aceita um); corrigido. Um analisador inválido (`Maximum`) também foi recusado pelo serviço; corrigido |
| Custo do portão | Na primeira execução de 32 milhões de linhas, os portões somaram 1.739 s contra 1.326 s de trabalho dos jobs. Causa encontrada e corrigida no código ([glue-jobs.md](glue-jobs.md)). **Medido de novo depois da correção**, com os mesmos 32 milhões: 43 s na bronze (job de 209 s), 204 s na silver (695 s) e 267 s na gold (654 s) |
| Produção | Nenhuma avaliação rodou. `workers_avaliacao = 20` e o prazo de 8 minutos são estimativa não medida |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Regras dinâmicas** (comparar com a média das últimas execuções): só existem no transform; substituiriam as faixas fixas das regras de alerta. Está na lista de evoluções.
- **Resultado por linha** (`rowLevelOutcomes`): o transform marca cada linha como aprovada ou reprovada. A separação linha a linha aqui é do job da silver, que também roda fora do Glue.
- **Recomendação de regras:** o serviço sugere regras a partir do dado. As regras vêm do contrato de dados.
- **Avaliação por catálogo ou database, agendada:** monitora todas as tabelas, inclusive as futuras. É monitoramento, não portão; listada como evolução.
- **Regras sobre mais de um conjunto de dados** (`ReferentialIntegrity`, `DatasetMatch`): permitiriam conferir o domínio COSIF no portão. Hoje essa regra é do job da silver.

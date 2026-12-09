# Requisitos do desafio: o que foi pedido, onde está e por que atende

Cada linha do enunciado que pede alguma coisa (regras de qualidade, saídas da gold, requisitos técnicos e entregáveis) está aqui, com o lugar do repositório que a atende, o motivo e a evidência. Os números são os medidos na amostra do desafio (199.998 linhas, três dias), rodando em Docker local com as versões do AWS Glue 6.1.

![Entregas do desafio e onde cada uma foi implementada](img/requirements-map.png)

Fonte editável: [`architecture.drawio`](architecture.drawio), página "Requisitos do desafio".

## 1. Regras de qualidade (enunciado, seção 2.3)

As cinco regras são aplicadas na silver, linha a linha, em `src/saldo_contrato/quality_rules.py` (`classificar`). A linha que viola uma regra não é descartada: vai para `silver.lancamento_quarentena` com **todos** os motivos, e a soma fecha em todo dia (bronze = silver + quarentena). Depois da gravação, o portão do AWS Glue Data Quality reavalia o que foi publicado (`src/saldo_contrato/rules/silver.dqdl`) e, se alguma regra reprovar, o dia não fecha.

| Regra do enunciado | Onde está | Por que atende | Evidência |
|---|---|---|---|
| `id_transacao` deve ser único globalmente | `quality_rules.py` (`_marcar_duplicados`), `src/saldo_contrato/published_ids.py`, `jobs/silver_job.py`; no portão, `IsPrimaryKey "id_transacao"` | O id é conferido contra todos os dias já publicados, e não só contra o dia: uma tabela só de ids, em baldes, guarda o que a silver já tem. Entre repetidos, fica o lançamento mais antigo; os demais vão para a quarentena | 3.080 duplicatas na quarentena; 183.952 lançamentos válidos, todos com id distinto. Testes: `tests/unit/test_quality_rules.py` (duplicata no dia, id já publicado em dia anterior, desempate determinístico) e `tests/integration/test_silver_job.py` |
| `valor_lancamento > 0` (estornos usam `flag_estorno = true`) | `quality_rules.py` (`valor_nao_positivo`); no portão, `ColumnValues "valor_lancamento" > 0` | Valor zero ou negativo vai para a quarentena. O estorno é um lançamento de valor positivo com `flag_estorno = true`; quem inverte o sinal é a gold (`gold.valor_assinado`) | 3.989 linhas na quarentena. Testes: `test_valor_nao_positivo`, `test_estorno_com_valor_positivo_e_valido`, `test_convencao_de_sinal` |
| `dt_lancamento <= dt_processamento` | `quality_rules.py` (`data_lancamento_futura`); no portão, uma regra `CustomSql` | Compara a **data** do lançamento com a data de processamento: um lançamento às 23h59 do próprio dia é válido. Comparar o instante com a data rejeitaria quase todas as linhas válidas | 3.257 linhas na quarentena, nenhuma válida rejeitada. Testes: `test_lancamento_no_fim_do_proprio_dia_e_valido`, `test_lancamento_com_data_posterior_ao_processamento` |
| `cod_cosif` deve existir na tabela de domínio COSIF | `quality_rules.py` (`cosif_fora_do_dominio`), com o domínio em `broadcast`; `jobs/silver_job.py` recusa domínio vazio ou sem as colunas | Cada lançamento é cruzado com o domínio; código fora dele vai para a quarentena. Sem domínio carregado, o job falha em vez de aprovar tudo | 3.309 linhas na quarentena (código `9.9.9.99.9`). Teste: `test_cosif_fora_do_dominio`. Esta regra é aplicada no job; o portão da silver confere só a completude do campo |
| Completude: campos NOT NULL não podem conter valores vazios ou nulos | `quality_rules.py` (`campo_obrigatorio_ausente`); no portão, dez regras `IsComplete` | Vale para os doze campos do contrato; texto vazio e texto só com espaços contam como ausentes | 2.411 linhas na quarentena (`id_conta` vazio). Teste: `test_completude_campo_nulo_vazio_ou_so_espacos` |

Além do pedido: valores fora do tipo ou do domínio enumerado (`tipo_contrato`, `tipo_lancamento`) também vão para a quarentena; na amostra, nenhuma linha. O tratamento de cada camada está em [`quarantine.md`](quarantine.md).

## 2. Saídas esperadas na gold (enunciado, seção 2.3)

As quatro tabelas são calculadas em `src/saldo_contrato/gold.py` e gravadas por `jobs/gold_job.py`, num dia por execução. Antes de fechar o dia, o job confere que o movimento da silver bate com o das quatro tabelas, e o portão avalia `src/saldo_contrato/rules/gold.dqdl` (12 regras).

| Saída do enunciado | Tabela | Onde está | Por que atende | Evidência |
|---|---|---|---|---|
| Saldo consolidado por contrato (`id_contrato`) com data de referência | `gold.saldo_contrato_diario` | `gold.saldo_por_contrato` | Uma linha por contrato e por dia (`dt_referencia`), com créditos, débitos, movimento do dia e saldo acumulado (saldo do dia anterior + movimento) | 95.200 contratos ao fim do terceiro dia. Teste: `test_saldo_acumulado_soma_anterior_mantem_parado_e_inicia_novo` |
| Saldo consolidado por conta (`id_conta`) agregando todos os contratos | `gold.saldo_conta_diario` | `gold.saldo_por_conta` | Soma dos contratos de cada conta, a partir da tabela por contrato | 46.287 contas. Teste: `test_saldo_por_conta_agrega_os_contratos` |
| Classificação contábil COSIF por tipo de contrato | `gold.classificacao_cosif` | `gold.classificacao_cosif` | Uma linha por dia, tipo de contrato e código COSIF, com a descrição e a natureza do domínio, o valor bruto, o valor líquido (com sinal) e a quantidade de lançamentos | 48 linhas por dia. Teste: `test_classificacao_cosif_por_tipo_de_contrato` |
| Métricas de reconciliação: total de débitos vs. créditos por agência | `gold.reconciliacao_agencia` | `gold.reconciliacao_por_agencia` | Uma linha por dia e agência, com total de créditos, total de débitos, diferença e quantidade de estornos | 46 agências por dia. Teste: `test_reconciliacao_por_agencia` |
| Todo o dado deve ser escrito com Apache Iceberg V3 | todas as tabelas, das três camadas e do controle | `src/saldo_contrato/iceberg_io.py` (`'format-version' = '3'`) | Toda tabela é criada por uma única função, que fixa a versão 3 e confere a propriedade depois de criar. Os jobs não gravam em outro formato | Teste: `test_tabela_e_criada_em_iceberg_v3`; o log do job da bronze registra `versao_iceberg: 3`; na AWS, conferido no Glue Data Catalog |

## 3. Requisitos técnicos (enunciado, seção 3)

| Requisito do enunciado | Onde está | Por que atende | Evidência |
|---|---|---|---|
| Pipeline em Apache Spark, executado no AWS Glue | `jobs/` (três jobs), `src/saldo_contrato/`, `infra/pipeline/jobs.tf` | Os jobs são scripts no formato do Glue 6.1 (Spark 4.1.3); o mesmo código roda em Docker local e no Glue | Executado em homologação, com dados fictícios ([`services/glue-jobs.md`](services/glue-jobs.md)) |
| PySpark ou Scala, com a escolha justificada | [`../README.md`](../README.md), "Decisões principais" | PySpark: o código usa só a API DataFrame e funções nativas, que viram o mesmo plano de execução nas duas linguagens; não há UDF | Texto da decisão no README |
| Jobs Glue com configuração adequada de workers, timeout e retries | `infra/pipeline/envs/hml/terraform.tfvars` e `envs/prd/terraform.tfvars`; `infra/pipeline/jobs.tf` | Tipo e teto de workers, tempo máximo e número de tentativas definidos por job e por ambiente, com escalonamento automático | Dimensionamento e medições em [`architecture.md`](architecture.md), seção 7; testes de plano em `infra/pipeline/tests/` |
| Otimizações Spark: partitioning, caching, broadcast joins | Particionamento: `iceberg_io.py` (tabelas por dia) e `published_ids.py` (baldes por id). Cache: `jobs/silver_job.py` e `jobs/gold_job.py` (`persist`). Broadcast: `quality_rules.py` e `gold.py` (domínio COSIF) | Cada uma está onde tem efeito: leitura só da partição do dia; o resultado classificado alimenta várias saídas e fica em cache; o domínio COSIF, pequeno, vai em broadcast | [`architecture.md`](architecture.md), seção 7, com o motivo de cada uma e quando ela atrapalha |
| Tratamento de erros e logging estruturado | `src/saldo_contrato/logging_utils.py`; os blocos de erro de cada job em `jobs/` | Uma linha JSON por evento, com job, execução, dia e contagens. Erro de origem ou de qualidade encerra o job com falha e mensagem que diz o que fazer; nada é publicado pela metade | [`observability.md`](observability.md) e [`runbook.md`](runbook.md) (mensagens e ação para cada uma) |
| Glue Data Catalog para gerenciamento de metadados | `src/saldo_contrato/config.py` (catálogo Iceberg do Glue), `infra/pipeline/storage.tf` (databases), `src/saldo_contrato/data_dictionary.py` (descrições) | As tabelas das três camadas e do controle são registradas no Glue Data Catalog, com descrição de tabela e de coluna; local, o catálogo tem o mesmo nome | [`services/glue-data-catalog.md`](services/glue-data-catalog.md) |
| Estratégias de reprocessamento (idempotência) | `iceberg_io.py` (troca da partição do dia), `src/saldo_contrato/control.py` (etapas concluídas) | Rodar de novo um dia substitui a partição inteira dele, num único commit: o resultado é o mesmo, sem duplicar. A tabela de controle diz o que já foi concluído e impede rodar fora de ordem | Testes: `test_reexecutar_o_mesmo_dia_nao_duplica`, `test_sobrescrever_um_dia_preserva_os_outros`; em homologação, o reprocesso de um dia fechado deu os mesmos números. [`architecture.md`](architecture.md), seção 5 |
| Desenho de arquitetura da solução | [`architecture.md`](architecture.md), [`architecture.drawio`](architecture.drawio), `img/` | Um desenho resumido em camadas, um detalhado, um das camadas e tabelas e um da esteira e dos ambientes | Os desenhos e o documento |

## 4. Dados e escala (enunciado, seções 2.2, 2.3 e 6)

| Pedido do enunciado | Onde está | Por que atende |
|---|---|---|
| Usar o contrato de dados como base das camadas da arquitetura medallion | `src/saldo_contrato/schemas.py`; [`architecture.md`](architecture.md), seção 2 | Bronze guarda os doze campos como vieram; a silver aplica os tipos do contrato; a gold agrega |
| Ingerir o CSV, particionar por `dt_processamento` e escrever no formato de tabela adequado | `src/saldo_contrato/bronze.py`, `jobs/bronze_job.py`, `iceberg_io.py` | O arquivo é lido como texto, sem inferir tipos, e gravado em tabela Iceberg particionada por dia. A origem em Parquet particionado, que é o formato do contrato, também é aceita |
| Tipagem e validação (os campos chegam como texto) | `quality_rules.py` (`tipar` e as regras) | A silver converte para os tipos do contrato e manda para a quarentena o que não converte |
| Tratar os registros que violam as regras | seção 1 deste documento; [`quarantine.md`](quarantine.md) | Cada camada tem a sua quarentena e nada é descartado |
| Descrever como a solução escala para a volumetria de produção (300 milhões de transações por dia) | [`architecture.md`](architecture.md), seção 7 | Medições em homologação com 1, 10 e 32 milhões de linhas e estimativa para 300 milhões, com as ressalvas |

## 5. Entrega e defesa (enunciado, seções 4 e 5)

| Pedido do enunciado | Onde está |
|---|---|
| Entrega em arquivo ZIP | O conteúdo versionado do repositório, sem a amostra do desafio |
| Demonstrar a execução do pipeline (local com Docker ou em conta AWS) | Local: `make demo` ([`../README.md`](../README.md), "Como rodar"). AWS: a máquina de estados ou a DAG do Airflow ([`runbook.md`](runbook.md)) |
| Apresentar arquitetura, pipeline e infraestrutura | [`architecture.md`](architecture.md); `infra/` (Terraform) e [`../infra/bootstrap/README.md`](../infra/bootstrap/README.md) |
| Explicar cada decisão, os trade-offs e as alternativas; entender o código gerado com IA | [`../README.md`](../README.md), "Decisões principais", "Inconsistências do enunciado e premissas adotadas" e "Uso de IA"; [`architecture.md`](architecture.md) |

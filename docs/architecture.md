# Arquitetura — Saldo consolidado por contrato

Pipeline diário em Apache Spark no AWS Glue 6.1, com arquitetura medallion em tabelas Apache Iceberg V3 registradas no Glue Data Catalog. Cada camada tem quarentena e um portão do AWS Glue Data Quality; a linhagem fica no Glue Data Catalog; o acesso de consumo é governado pelo AWS Lake Formation. O mapa completo de práticas × serviços da AWS está na seção 11.

## 1. Visão geral

![Arquitetura na AWS](img/architecture-aws.png)

Fonte editável: [`architecture.drawio`](architecture.drawio) (abre no draw.io ou em app.diagrams.net), com três páginas: "Arquitetura AWS" (este desenho), "Camadas e tabelas" (seção 2) e "Esteira e ambientes" (seção 10). O desenho é organizado pelas zonas da arquitetura de dados:

| Zona | O que tem |
|---|---|
| **Ingestão** | Landing no Amazon S3 e o job bronze (AWS Glue) |
| **Lakehouse medallion** | Tabelas bronze, silver e gold em Apache Iceberg V3 no S3, os jobs silver e gold, o portão do AWS Glue Data Quality depois de cada camada e a tabela de controle que fecha o dia |
| **Consumo** | Notebook Spark do Glue e Amazon Redshift Serverless (SQL, com travas de custo), lendo dias fechados |
| **Orquestração** | AWS Step Functions na conta e a mesma sequência numa DAG do Apache Airflow (local; Amazon MWAA em produção) |
| **Governança** | Glue Data Catalog (dicionário e linhagem), AWS Lake Formation e o otimizador de tabelas |
| **Segurança** | AWS KMS e IAM; Amazon Macie, AWS CloudTrail e Amazon GuardDuty, opcionais |
| **Monitoramento e alertas** | Amazon CloudWatch, Amazon EventBridge, Amazon SNS e AWS Budgets |
| **DataOps** | GitHub Actions, Terraform e uma conta por ambiente |

O detalhe das contas e da esteira está no diagrama da seção 10.

| Componente | Papel | Situação na entrega |
|---|---|---|
| S3 | Landing (arquivo de origem, em `ano/mês/dia/<agência>/`) e warehouse Iceberg | Implantado em hml e prd; local usa pasta do contêiner |
| AWS Glue 6.1 | Engine Spark dos jobs bronze, silver e gold (cada um termina no portão de qualidade da sua camada) e do job de reavaliação; envia a linhagem ao Glue Data Catalog; tabela de sistema `job_runs` com as execuções | Rodou em hml com 1 milhão e 10 milhões de linhas fictícias; testado em Docker com as mesmas versões (Spark 4.1.3, Python 3.14, Iceberg 1.11.0). FLEX em hml, STANDARD em prd |
| Glue Data Catalog | Catálogo das tabelas Iceberg, com a descrição de cada tabela e coluna, a linhagem, o resultado das avaliações de qualidade e as estatísticas de coluna | Implantado; local usa catálogo de arquivos com o mesmo nome (`glue_catalog`). Estatísticas de coluna: role e comando prontos, não executados |
| Glue Data Quality | Portão de cada camada, dentro do job dela (transform `EvaluateDataQuality`): avalia o dia gravado com regras em DQDL. Reprovada, o passo seguinte não roda (na gold, o dia não fecha) e sai alerta. Regras de alerta e detecção de anomalias avisam sem bloquear | Rodou em hml nas três camadas (6, 15 e 12 regras aprovadas). A detecção de anomalias precisa de três execuções para começar a apontar |
| AWS Lake Formation | Governança do acesso de consumo: modo híbrido, classificação por LF-Tags, perfis de leitura | Aplicado em hml e prd (`governance.tf`), com interruptor. A leitura por um perfil governado não foi exercitada |
| Otimizador de tabelas do Glue Data Catalog | Compactação, retenção de snapshots e remoção de órfãos das tabelas Iceberg | Terraform, ligado numa segunda etapa (depois que as tabelas existem). Ainda desligado nos dois ambientes |
| Airflow 3.3.1 (Amazon MWAA) | Orquestração de referência: os três jobs em sequência | DAG escrita e validada na imagem do Airflow 3.3.1, a versão mais recente do MWAA; roda num Airflow local em Docker (`make airflow-local`), que dispara os jobs na AWS. O ambiente MWAA não é provisionado (custo fixo) |
| AWS Step Functions | A mesma sequência de três jobs, implantada na conta, disparada à mão, sem agendamento | Rodou em hml (`orchestration.tf` e `orchestration.asl.json`); fluxo também testado localmente com o Glue simulado |
| CloudWatch, EventBridge, SNS | Logs, métricas, alarmes, painel e alertas | Implantado; um alarme (variação de volume) foi visto disparando em hml. Ver `docs/observability.md` |
| Macie, CloudTrail (eventos de dados), GuardDuty | Descoberta de dado sensível, trilha de auditoria de quem leu ou alterou cada objeto, detecção de uso indevido do dado | Terraform (`security.tf`), **desligados por variável** por causa do custo |
| AWS Budgets, IAM (OIDC) | Alerta de gasto por conta; entrada do GitHub Actions sem chave de acesso | Terraform (`infra/bootstrap`), aplicado uma vez em cada conta |
| AWS Budgets (ação), AWS Organizations (SCP) | Freio de gasto: ao atingir o limite do mês, o orçamento aplica na conta uma política que nega iniciar gasto novo. Atua com horas de atraso e não apaga o que já existe | Terraform (`infra/cost-guardrail`), escrito e não aplicado |
| Redshift Serverless | Consumo analítico em SQL: lê as tabelas Iceberg V3 da gold e do controle pelo Glue Data Catalog, sem cópia, por esquemas externos que usam um perfil de leitura do Lake Formation. Travas de custo: capacidade fixa de 4 RPUs, tempo máximo e corte de linhas por consulta (teto de US$ 0,50 por consulta) e limite mensal de uso | Terraform (`consumption.tf`). Criado em homologação pela esteira; a primeira consulta ainda não foi feita. Detalhes em `docs/services/consumo-redshift-athena.md` |
| Athena | — | **Não usado:** o motor atual (versão 3, Trino) não lê Iceberg V3; o Athena com DuckDB, que lê, está em prévia e fora de São Paulo |

O que foi executado de verdade: em Docker local, os 299 testes e os três dias da amostra do desafio; na AWS, a infraestrutura dos dois ambientes foi implantada pela esteira, e o pipeline rodou em homologação com 1 milhão e 10 milhões de linhas fictícias. Em produção nenhum job rodou. A amostra do desafio não foi enviada à AWS.

## 2. Camadas

| Camada | O que faz | O que não faz |
|---|---|---|
| **Bronze** | Tabela Iceberg que guarda os 12 campos do contrato em texto, exatamente como vieram (sem tipagem), mais a partição `dt_processamento` (dia da execução) e a linhagem (`_run_id`, `_arquivo_origem`, `_ingerido_em`). Tem histórico de versões e consulta a uma versão anterior (time travel) desde a ingestão. A linha sem a estrutura do contrato vai para a tabela de rejeitados | Não aplica regra de negócio nem corrige nada |
| **Silver** | Aplica os tipos do contrato, as regras de qualidade e a unicidade; separa válidos e reprovados | Não tem regra de negócio: só o que o contrato de dados define |
| **Gold** | Aplica a convenção de sinal e agrega nos grãos pedidos pelo enunciado | Não revalida o dado |
| **Controle** | Registra a etapa concluída por dia, inclusive os portões de qualidade; define ordem e fechamento | — |

Cada camada tem a sua quarentena e o seu portão:

| Camada | O que bloqueia o dia | O que vai para a quarentena | Portão (Glue Data Quality) |
|---|---|---|---|
| Bronze | Cabeçalho fora do contrato; nenhuma linha do dia; linhas sem estrutura acima de `--limite_rejeitadas` (variável `limite_rejeitadas` do Terraform, padrão 0,15) | Linha com número de colunas diferente de 12: vai inteira, como texto, para `bronze.lancamento_rejeitado`, com o motivo e o primeiro campo lido | 6 regras de estrutura da ingestão. Reprovada, a silver não roda |
| Silver | Quarentena acima de `--limite_quarentena` (padrão 15%); domínio COSIF inválido | Linha com estrutura e valor inválido: `silver.lancamento_quarentena`, com todos os motivos | 15 regras do contrato de dados. Reprovada, a gold não roda |
| Gold | Conferências de totais entre silver e gold | Não há linha a rejeitar: a gold só agrega o que a silver aprovou | 12 regras (chave, completude, coerência do movimento do dia). Reprovada, **o dia não fecha** |

A fronteira entre bronze e silver: **cabeçalho fora do contrato** derruba a ingestão do dia, porque o arquivo não é o dataset do contrato. **Linha com número de colunas diferente de 12** não derruba: não dá para saber qual valor é de qual campo, então ela é guardada inteira na tabela de rejeitados e as demais seguem; acima do limite, o dia é bloqueado (costuma ser mudança de layout ou delimitador quebrado na origem; o limite de 15% repete o da quarentena da silver e deve ser calibrado com o histórico). **Linha com estrutura e valor inválido** entra na bronze como veio e vai para a quarentena na silver; isso inclui `dt_processamento` vazio ou fora do formato, que fica na partição do dia da execução com o texto original preservado em `dt_processamento_origem`.

A origem pode ser CSV (a amostra) ou Parquet particionado por data de processamento (o formato do contrato), por parâmetro (`--formato_origem`); nos dois casos a bronze fica igual, em texto. No CSV, um campo vazio entra como nulo. No Parquet, os tipos da origem são escritos como texto, a estrutura é validada pela presença das 12 colunas, e um TIMESTAMP gravado como instante sai no fuso de Brasília (a origem deve gravar nesse fuso ou sem fuso). No Terraform, o landing por dia em Parquet usa pastas `dt_processamento=AAAA-MM-DD/`.

Time travel na bronze, por exemplo depois de reingerir um dia:

```
make sql Q="SELECT snapshot_id, committed_at, operation FROM glue_catalog.bronze.lancamento_raw.snapshots ORDER BY committed_at"
make sql Q="SELECT count(*) FROM glue_catalog.bronze.lancamento_raw VERSION AS OF <snapshot_id>"
```

### Tabelas

| Tabela | Grão | Partição |
|---|---|---|
| `bronze.lancamento_raw` | lançamento | `dt_processamento` |
| `bronze.lancamento_rejeitado` | linha do arquivo sem a estrutura do contrato: texto original, primeiro campo e motivo | `dt_processamento` |
| `silver.lancamento` | lançamento válido, tipado, `id_transacao` único | `dt_processamento` |
| `silver.lancamento_quarentena` | lançamento reprovado, com o texto original e `motivos_rejeicao` | `dt_processamento` |
| `silver.dq_metricas` | dia × regra | `dt_processamento` |
| `silver.cosif_dominio` | código COSIF (referência) | — |
| `gold.saldo_contrato_diario` | contrato × dia (todos os contratos, com ou sem movimento) | `dt_referencia` |
| `gold.saldo_conta_diario` | conta × dia | `dt_referencia` |
| `gold.classificacao_cosif` | tipo de contrato × código COSIF × dia | `dt_referencia` |
| `gold.reconciliacao_agencia` | agência × dia | `dt_referencia` |
| `controle.fechamento_diario` | dia × etapa (`qualidade_bronze`, `silver`, `qualidade_silver`, `gold`, `qualidade_gold`) | `dt_referencia` |

Toda tabela é criada com a descrição dela e de cada coluna, que ficam no catálogo (dicionário de dados em `src/saldo_contrato/data_dictionary.py`; há teste que recusa tabela ou coluna sem descrição). A exceção é `silver.cosif_dominio`, recriada a cada execução: só a tabela é descrita.

### Colunas das tabelas gold

| Tabela | Colunas |
|---|---|
| `saldo_contrato_diario` | `dt_referencia`, `id_contrato`, `id_conta`, `vl_creditos`, `vl_debitos`, `vl_movimento_dia`, `vl_saldo_acumulado`, `qt_lancamentos` |
| `saldo_conta_diario` | `dt_referencia`, `id_conta`, `qt_contratos` (contratos que a conta já teve até o dia), `vl_creditos`, `vl_debitos`, `vl_movimento_dia`, `vl_saldo_acumulado`, `qt_lancamentos` |
| `classificacao_cosif` | `dt_referencia`, `tipo_contrato`, `cod_cosif`, `descricao_cosif`, `natureza`, `tipo_contrato_associado`, `flag_aderente_dominio`, `vl_bruto`, `vl_liquido`, `qt_lancamentos` |
| `reconciliacao_agencia` | `dt_referencia`, `cod_agencia`, `vl_total_creditos`, `vl_total_debitos`, `vl_diferenca`, `qt_lancamentos`, `qt_estornos` |

Todas levam também `_run_id` e `_processado_em`. Valores em `DECIMAL(18,2)`.

### Modelo

![Camadas e tabelas](img/layers-and-tables.png)

O desenho mostra, por camada, as tabelas (as de quarentena em vermelho) e o portão de qualidade; embaixo, para onde vai o que é rejeitado em cada camada e o ciclo de vida do dado (retenção do landing, manutenção das tabelas, janela de snapshots, expiração em homologação).

Fonte editável: [`architecture.drawio`](architecture.drawio), página "Camadas e tabelas".

O fato é o lançamento (silver). Não há dimensão de contrato nem de agência: na amostra, `tipo_contrato` e `cod_agencia` variam dentro do mesmo contrato (28,6% dos contratos do arquivo têm mais de um tipo), então são atributos do lançamento. A única dimensão real é o domínio COSIF, hoje sobrescrito a cada execução (SCD1).

## 3. Qualidade de dados

A qualidade tem duas partes: as regras que **separam** válidos de reprovados, dentro do job da silver, e os **portões** do AWS Glue Data Quality, depois de cada camada (seção 3.1).

Regras da silver em `src/saldo_contrato/quality_rules.py`, uma função por regra. Cada linha reprovada vai para a quarentena com a lista de **todas** as regras violadas.

| Regra | Reprova quando | Na amostra |
|---|---|---|
| `campo_obrigatorio_ausente` | Algum campo nulo ou só com espaços | 2.411 |
| `tipo_ou_dominio_invalido` | Valor não é decimal com até 2 casas; `dt_lancamento` fora de `yyyy-MM-dd HH:mm:ss` (fração de segundo aceita); `dt_processamento` fora de `AAAA-MM-DD`; flag fora de `true`/`false`; tipo fora dos enumerados do contrato | 0 |
| `valor_nao_positivo` | `valor_lancamento` ≤ 0 | 3.989 |
| `data_lancamento_futura` | Data do lançamento (sem a hora) > `dt_processamento` | 3.257 |
| `cosif_fora_do_dominio` | `cod_cosif` não existe no domínio | 3.309 |
| `id_transacao_duplicado` | Entre as aprovadas acima: id já publicado em dia anterior, ou não é o lançamento mais antigo do dia | 3.080 |
| **Total em quarentena** | | **16.046 de 199.998 (8,02%)** |

Silver: 183.952 linhas (61.289 / 61.281 / 61.382 por dia), todas com `id_transacao` distinto. Em cada dia, bronze = silver + quarentena.

Pontos que merecem explicação:

- **Data:** `dt_lancamento` tem hora e `dt_processamento` não. Comparar direto trataria o dia de processamento como meia-noite e reprovaria 196.622 linhas que cumprem a regra. A regra compara datas.
- **Duplicata:** os 2.736 ids repetidos não são reenvios: nenhuma ocorrência é cópia de outra (valor e data sempre diferem), e 71% dos grupos atravessam dias. Vence a primeira: um id já publicado não é desfeito (dia contábil fechado). Linha inválida por outra regra não "ocupa" o id. A escolha é determinística (dia anterior; depois o lançamento mais antigo; depois a ordem dos campos da linha) e não depende de como o Spark divide os dados: há teste com os dados embaralhados e em 1, 3 e 8 partições.
- **O que bloqueia o dia** (nada é gravado): quarentena acima do limite (`--limite_quarentena`, padrão 15%; a amostra tem 8%); domínio COSIF vazio, incompleto ou com código repetido; classificação com número de linhas diferente da bronze. Depois de gravar, o job confere de novo bronze = silver + quarentena; se não bater, a etapa não é marcada como concluída.
- **Por que a separação é feita no job e não no Glue Data Quality:** separar válidos de inválidos linha a linha é transformação; o serviço, mesmo com resultado por linha, só marca as linhas, e não roda fora do Glue (nem no Docker nem nos testes).

### 3.1 Portão de qualidade em todas as camadas (AWS Glue Data Quality)

O portão de cada camada roda **dentro do job dela**, como último passo (`quality_gate.portao_da_camada`). Depois de gravar, o job:

1. avalia as linhas do dia na tabela principal da camada com o AWS Glue Data Quality (transform `EvaluateDataQuality`, no mesmo cluster do job), com as regras DQDL da camada;
2. publica o resultado no serviço (nota e resultado de cada regra) e registra no log o evento `portao_de_qualidade`;
3. se todas as regras passaram, grava no controle a etapa `qualidade_<camada>`. Qualquer regra reprovada ou com erro falha o job e a etapa não é gravada.

São três execuções de job por dia, não seis. Na medição com 10 milhões de linhas em homologação, o portão como job separado custava 1.285 dos 2.599 DPU-segundos do dia (49%): cada portão subia um cluster só para reler do S3 o que o job da camada tinha acabado de gravar. O job `<prefixo>-qualidade` (`jobs/quality_job.py`) continua existindo para **reavaliar uma camada à mão**, sem regravá-la (depois de mudar uma regra, por exemplo); o fechamento do dia não o chama.

Uma consequência: os jobs de camada têm uma nova tentativa no Glue (`max_retries = 1`), então uma regra reprovada custa a reexecução do job antes de a falha ser definitiva.

O portão está na tabela de controle, não só no orquestrador: a silver exige `qualidade_bronze` do dia; a gold exige `qualidade_silver`; o dia só está fechado com `qualidade_gold`. Quem dispara um job à mão, fora de ordem, é barrado pelo próprio job.

| Camada | Tabela avaliada | Regras (arquivo) | O que conferem |
|---|---|---|---|
| Bronze | `bronze.lancamento_raw` | 6 (`rules/bronze.dqdl`) | O dia tem linhas, 16 colunas, partição e colunas de linhagem preenchidas |
| Silver | `silver.lancamento` | 15 (`rules/silver.dqdl`) | Chave única `id_transacao` no dia (a unicidade contra os dias anteriores é do job da silver), completude dos campos, valor positivo, domínios de tipo de contrato e de lançamento, data do lançamento não posterior ao processamento |
| Gold | `gold.saldo_contrato_diario` | 12 (`rules/gold.dqdl`) | Chave `dt_referencia` + `id_contrato`, completude, créditos e débitos não negativos, movimento = créditos − débitos |

- **Uma fonte só para as regras:** os arquivos DQDL ficam em `src/saldo_contrato/rules/`. O Terraform registra esses mesmos arquivos como três conjuntos de regras do Glue Data Quality (`<prefixo>-bronze`, `-silver`, `-gold`); há teste de plano que confere que não existe cópia.
- **Regras de alerta, que avisam e não bloqueiam** (`rules/gold_alerta.dqdl`, conjunto `<prefixo>-gold-alerta`): avaliadas pelo job da gold, logo depois das regras da camada, sobre `gold.saldo_conta_diario`, que já tem uma linha por conta com a quantidade de contratos (`qt_contratos`). São duas, sobre contratos por conta (o enunciado espera de 3 a 5 em média): contas fora da curva, com mais contratos que Q3 + 1,5 × (Q3 − Q1) calculado sobre as contas do próprio dia (a cerca de Tukey, que não depende de número fixo nem de distribuição normal); e média de contratos por conta fora da faixa de 3 a 5. É alerta e não quarentena porque a regra é sobre a conta, não sobre o lançamento: retirar os lançamentos de uma conta deixaria errados o saldo dela e a reconciliação por agência. Na amostra do desafio a média é 2,13 (Q1 = 1, mediana = 2, Q3 = 3, máximo = 5): o alerta da média dispara, e nenhuma conta passa da cerca (6). Nos dados fictícios de homologação as duas regras passaram.
- **Dois modos de chamar o serviço na reavaliação avulsa** (`motor_qualidade`, por ambiente; o portão do fechamento usa sempre o transform): `catalogo`, em que o job pede ao Glue Data Quality uma avaliação da tabela do Data Catalog e espera (o serviço sobe um cluster próprio e lê a tabela de novo); e `transform`, em que o transform `EvaluateDataQuality` roda dentro do job de qualidade, sobre as linhas do dia que ele já leu. A AWS indica o transform para pipelines, porque o dado já está na memória e não há segundo cluster; só nele existem regras dinâmicas (comparar com execuções anteriores) e resultado por linha. As regras DQDL são as mesmas nos dois. Homologação usa `transform`; produção, `catalogo`.
- **Detecção de anomalias** (Glue Data Quality, `observations.scope = ALL` no transform): cada arquivo de regras tem um bloco `Analyzers` com as estatísticas que o serviço guarda a cada execução (linhas, média de contratos por conta, somas de movimento e de saldo, agências distintas). Com pelo menos três execuções, o serviço prevê a faixa esperada e aponta o valor que foge dela, sem regra fixa. Anomalia é observação: não muda a nota nem bloqueia o dia. É o complemento das regras de alerta de faixa fixa; fonte: Glue Developer Guide, *Anomaly detection in AWS Glue Data Quality*.
- **Na AWS quem avalia é o serviço.** A nota e o resultado de cada regra ficam no Glue Data Catalog; a avaliação reprovada vira evento no EventBridge e notifica; as contagens de regras aprovadas e reprovadas vão para o CloudWatch (painel).
- **Fora da AWS** o serviço não existe. Para a demonstração em Docker e para os testes das regras, `src/saldo_contrato/dqdl.py` avalia o subconjunto de DQDL que os arquivos usam. Não é o serviço: não calcula nota, não guarda histórico, não detecta anomalia, e pode divergir dele em casos de borda. Um tipo de regra fora do subconjunto faz a leitura falhar, para o arquivo e o avaliador local não se afastarem em silêncio.
- **São conferências independentes:** numa camada correta, todas as regras passam; uma reprovação indica defeito no job. Fica de fora a regra do domínio COSIF (precisaria de um segundo conjunto de dados); o job da silver a aplica. A regra de data da silver é escrita em instantes, para dar o mesmo resultado em qualquer fuso de quem avalia (há teste em três fusos).
- **Escala:** a avaliação olha só as linhas do dia processado (consulta de pré-processamento do serviço, `PreProcessingQuery`), para o tempo dela não crescer com o histórico. A regra de chave única confere o dia; a unicidade contra os dias anteriores é do job da silver, que já a garante. Em produção são cerca de 300 milhões de linhas por dia: o número de workers da avaliação (`workers_avaliacao`, 20 em produção) e o prazo (8 minutos na avaliação, 12 no job) são estimativa não medida, a calibrar no teste de carga. Se a avaliação estourar o prazo, o dia não fecha. O custo das avaliações não está na conta de DPU da seção 7.
- **Evolução:** configuração de avaliação por catálogo ou database do Glue Data Quality, que avalia todas as tabelas (inclusive as futuras) por agenda ou mudança de metadado e alimenta a detecção de anomalias. É monitoramento, não portão: a documentação diz que ela não bloqueia os jobs que gravam.

Executado em homologação: o transform avaliou as três camadas em tabelas Iceberg V3 e publicou os resultados no serviço.

Tudo sobre a quarentena (colunas, limite, alertas, onde consultar, como uma linha sai dela) está em [`quarantine.md`](quarantine.md).

## 4. Regras de negócio da gold

- **Sinal** (`gold.SINAL_LANCAMENTO`): CREDITO e JUROS somam; DEBITO, TARIFA e IOF subtraem. **Estorno inverte**: o estorno de um débito devolve o valor; o de um crédito o retira.
- **Créditos e débitos:** crédito é tudo que aumentou o saldo; débito, tudo que diminuiu (em valor positivo). Assim, créditos − débitos = movimento do dia, em qualquer agregação.
- **Saldo acumulado:** saldo do último dia fechado + movimento do dia, por *full outer join*. Contrato sem movimento mantém o saldo; contrato novo parte de zero. Saldo inicial zero na primeira carga.
- **Classificação COSIF:** valor bruto e valor líquido por tipo de contrato × código COSIF, com descrição e natureza do domínio. O valor líquido usa o sinal do saldo do contrato, não o do balanço do banco: por isso uma conta de receita como "Rendas de Tarifas" aparece negativa (a tarifa reduz o saldo do cliente). `flag_aderente_dominio` diz se o tipo de contrato é o que o domínio associa ao código; é informativo (na amostra só 16,6% dos lançamentos válidos coincidem).

O saldo total da amostra é negativo (−83.299.995,14 ao fim do dia 22) porque os cinco tipos de lançamento têm volume parecido, dois somam e três subtraem, e o saldo inicial é zero.

### Como se sabe que o saldo está certo

1. **Testes com valores conferíveis à mão** para cada combinação de tipo × estorno e para o acúmulo entre dias.
2. **Verificações bloqueantes no job**, antes de gravar: o movimento e o número de lançamentos da silver batem com cada uma das quatro tabelas; saldo de hoje = saldo anterior + movimento; saldo por conta = saldo por contrato; um contrato por linha no dia. São verificações estruturais (linha perdida ou multiplicada num join); não validam a convenção de sinal. Estouro de `decimal(18,2)` numa soma falha o job antes, pelo modo ANSI.
3. **Conferência independente** durante o desenvolvimento: um cálculo à parte, em Python puro e sem usar o código da solução, feito a partir dos CSVs e comparado linha a linha com todas as tabelas. Ele não faz parte do pacote entregue.

## 5. Idempotência, ordem e atomicidade

- **Reexecutar um dia:** cada job substitui tudo que a tabela tem para o dia num único commit Iceberg (`writeTo(tabela).overwrite(coluna == dia)`). Rodar duas vezes deixa o mesmo resultado.
- **Por que sobrescrita por filtro, e não dinâmica de partição:** a dinâmica só troca partições presentes nos dados novos; se a reexecução produzir zero linhas para o dia, as antigas ficariam. **MERGE** serve para correção pontual ou dado atrasado por chave; aqui a unidade de reprocessamento é o dia e não há chave confiável na origem.
- **Entre tabelas não há transação.** A bronze grava 2 tabelas, a silver 4 (3 do dia e o domínio COSIF) e a gold 4. O controle resolve, da silver em diante: a silver, a gold e cada portão de qualidade gravam sua linha de conclusão **por último**. Se o job cair no meio, a linha não existe, e a etapa seguinte bloqueia. A bronze não grava etapa própria: o que libera a silver é o portão da bronze (`qualidade_bronze`).
- **Sequência de um dia:** bronze → silver → gold, três jobs. Cada job termina no portão da sua camada e grava no controle a etapa `qualidade_<camada>` (a silver e a gold gravam antes a etapa da própria camada). Cada job exige a etapa de qualidade da camada anterior registrada no controle.
- **Ordem entre os dias:** a unicidade e o saldo acumulado dependem dos dias anteriores. A silver do dia D exige a silver concluída de todos os dias anteriores ingeridos; a gold de D exige todos os dias anteriores fechados.
- **Reprocessar um dia** invalida esse dia e os seguintes, que precisam ser refeitos em ordem. Refazer uma etapa invalida as etapas seguintes do mesmo dia (inclusive os portões) e, nos dias posteriores, essa mesma etapa e as seguintes. É o custo de ter saldo acumulado e unicidade global.
- **Dia fechado** = etapa `qualidade_gold` concluída: a gold foi gravada, avaliada pelo Glue Data Quality e aprovada. Consumidores devem ler apenas dias fechados.

Limitações: o marcador é convenção (nada obriga o consumidor a consultá-lo, e um dia invalidado mantém os dados antigos nas tabelas até ser refeito); não há trava entre execuções simultâneas (a serialização é do orquestrador e de `max_concurrent_runs = 1`); um dia barrado, por exemplo pelo limite de quarentena, trava os dias seguintes até alguém decidir sobre ele; a tabela de controle recebe vários commits pequenos por dia e depende da manutenção de snapshots e da compactação (feitas pelo otimizador da seção 8, que a inclui). Evoluções: visões que já filtrem dias fechados; `snapshot_id` de cada tabela no marcador, para leitura com `VERSION AS OF`; branch de auditoria do Iceberg (write-audit-publish).

## 6. Apache Iceberg: por que, e o que muda do V2 para o V3

**Iceberg em vez de Parquet puro:** commit atômico (o leitor nunca vê dia pela metade numa tabela), substituição do dia sem listar nem apagar arquivos à mão, snapshots (auditoria, `rollback_to_snapshot`, leitura de uma versão anterior), evolução de schema e de partição sem regravar, e poda por estatísticas de arquivo.

| | V2 | V3 |
|---|---|---|
| Exclusão em nível de linha | Arquivos de exclusão posicional | **Vetores de exclusão**: um bitmap compacto por arquivo de dados, sem acúmulo de arquivos pequenos |
| Rastreio de mudanças | Não tem | **Linhagem de linha**: identificador e número de sequência da última alteração de cada linha |
| Valores padrão de coluna | Não tem | Tem |
| Tipos | — | `variant`, geoespaciais, timestamp em nanossegundos |

Na solução, todas as tabelas são criadas com `format-version = 3` (conferido no metadado de cada uma). O pipeline sobrescreve dias inteiros, então **não depende de recurso exclusivo do V3**; ele foi adotado porque o enunciado exige. Onde o V3 passa a importar: correções pontuais por `MERGE` ou `DELETE` (vetores de exclusão) e extração incremental do que mudou (linhagem de linha).

Dificuldades encontradas:
- **Athena e V3:** o motor atual do Athena (versão 3, baseado em Trino) não lê nem escreve V3 (Prescriptive Guidance, *Working with Iceberg tables by using Athena SQL queries*). Em 1º de dezembro de 2026 a AWS lançou em prévia o Athena com DuckDB, que consulta tabelas Iceberg V3 (deletion vectors, row lineage, `VARIANT`, valores padrão) com arquivos Parquet, como os nossos; o anúncio lista Norte da Virgínia, Ohio, Oregon, Irlanda e Tóquio, sem São Paulo. Enquanto for prévia e não estiver em `sa-east-1`, o consumo é por Spark ou Redshift; quando chegar, basta um workgroup com DuckDB, sem mudar as tabelas.
- A demonstração usa imagem própria com as versões do Glue 6.1 (Spark 4.1.3, Python 3.14, Iceberg 1.11.0). A passagem do 6.0 para o 6.1 não exigiu mudança de código: a suíte e a demonstração deram os mesmos resultados.
- **Modo ANSI do Spark 4:** vem ligado desde o Glue 6.0, e um `cast` de valor inválido derruba o job em vez de devolver nulo. Com o código do Glue 5.1, 4 dos 154 testes falharam na imagem nova, todos em data que não existe (30 de fevereiro, mês 13). A validação passou a usar `try_cast`, que devolve nulo e manda a linha para a quarentena; o modo ANSI continua ligado, então estouro em soma de valores ainda interrompe o job.

## 7. Escala para a volumetria de produção

Volumetria do enunciado: ~300 milhões de lançamentos por dia, janela 22:00 → 02:00, fechamento até 06:00.

Os números abaixo são **estimativas extrapoladas da amostra**, a calibrar com teste de carga.

| Medida | Valor | Como |
|---|---|---|
| CSV por dia | ~47 GB | 157 bytes por linha na amostra × 300 milhões |
| Bronze e silver por dia | ~11 GB e ~10 GB | ~35 bytes por linha em Parquet zstd |
| Histórico em 5 anos | ~18 a 19 TB por camada | |
| Snapshot de saldo por dia | ~5,7 GB | ~320 milhões de contratos (80 milhões de contas × 4, do enunciado) × ~18 bytes por linha |

### Dimensionamento (em `infra/pipeline/envs/prd/terraform.tfvars`)

| Job | Workers (teto, com auto scaling) | Por quê | Partições de shuffle | Tempo estimado | Timeout | DPU-hora por dia |
|---|---|---|---|---|---|---|
| bronze | 20 × G.1X | Duas passadas no CSV e o shuffle da escrita; sem sort nem cache | 400 | ~10 min | 25 min | ~3,3 |
| silver | 20 × G.2X | Join com o histórico (sort-merge), janela de deduplicação e cache. A unicidade global usa a tabela de ids em baldes, que não embaralha o histórico | 2.000 | 15 a 20 min | 40 min | ~13 |
| gold | 10 × G.2X | Full outer join do saldo e quatro agregações sobre o dia em cache | 800 | 10 a 12 min | 25 min | ~4 |
| qualidade (reavaliação avulsa, fora do fechamento) | 2 × G.1X | No modo `catalogo` não processa o dado: pede a avaliação ao Glue Data Quality e espera | 8 | não estimado | 12 min | não entra no dia |

- **De onde vem a quantidade de workers:** o Spark lê o CSV em pedaços de 128 MB, então 47 GB são ~370 tarefas de leitura. Vinte workers G.1X dão ~76 núcleos para os executores (um worker é o driver): cada passada no arquivo são ~5 rodadas de tarefas. A bronze faz duas passadas (uma terceira só quando há linhas rejeitadas) e um shuffle de escrita, o que leva à estimativa de ~10 minutos. Na silver e na gold o que dimensiona é o shuffle: ~120 GB embaralhados na silver, com alvo de 128 MB por partição, pedem ~1.000 a 2.000 partições e memória por executor para ordenar e manter o cache. Com auto scaling, o número é o teto, não o consumo.
- **G.1X × G.2X:** 1 DPU = 4 vCPU e 16 GB. O G.2X tem o dobro por worker e custa o dobro: a memória por vCPU é a mesma. O ganho é a memória **por executor**, que tolera partição grande, sort-merge e cache, e mais disco local para o shuffle.
- **SLA:** ~45 minutos de ponta a ponta para os três jobs, contra a meta de 1 hora (estimativa); o portão de qualidade agora está dentro de cada job e do limite de tempo dele, e o tempo dele no volume de produção não foi medido. Os timeouts dos jobs somam 90 minutos (25 + 40 + 25). No pior caso, com as duas tentativas de cada job, a DAG dá 55, 85 e 55 minutos: 195 minutos, dentro da janela de 240. Há teste de plano do Terraform e validação da DAG que conferem essa conta.
- **Retry em um lugar só:** no job Glue (`max_retries = 1` nos jobs de camada); a DAG não repete (nos dois lugares seriam quatro tentativas). Como o portão está dentro do job, uma regra reprovada também passa pela nova tentativa antes de a falha ser definitiva. O operador padrão do Airflow acompanha só a execução que iniciou, e a nova tentativa do Glue é outra execução; por isso a DAG usa um operador próprio, pequeno, que localiza a nova tentativa (`PreviousRunId`) e espera por ela. Esse comportamento foi testado com um Glue simulado, não na AWS.
- **Custo de processamento (estimativa para produção):** ~20 DPU-hora por dia. A US$ 0,483 por DPU-hora (sa-east-1, Glue 6.0 em diante, execução padrão; API de preços da AWS, 2026-12-08), cerca de US$ 10 por dia. No Glue 5.1 a tarifa da mesma região é US$ 0,69: o 6.0 custa 30% menos. Um retry completo dobra o custo do dia. A conta não inclui o envio de linhagem (US$ 0,0000225 por chamada), o otimizador de tabelas e as estatísticas de coluna (US$ 0,44 por DPU-hora), nem armazenamento no S3 (bronze e silver somam ~37 TB ao fim de 5 anos, pelas linhas da tabela acima; a gold e o landing em CSV entram à parte) nem o custo fixo mensal do ambiente MWAA. A execução FLEX custa US$ 0,315 por DPU-hora (35% menos), mas não tem garantia de início e não serve a SLA: é a de homologação.
- **Medido em homologação (dados fictícios, um dia, FLEX):**

  | Execução | Jobs de dados | Portões de qualidade | Tempo do dia |
  |---|---|---|---|
  | 1 milhão de linhas, 2 workers por job, portão em job separado | 553 DPU-s | 1.077 DPU-s, mais três avaliações externas | 18 min |
  | 10 milhões, 2 workers, portão em job separado pelo transform | 1.314 DPU-s | 1.285 DPU-s | 29 min |
  | 10 milhões, teto de 4 workers | 1.794 DPU-s | 1.070 DPU-s | 26 min |
  | 10 milhões, teto de 4 workers, **portão dentro do job (desenho atual)** | 3.151 DPU-s no total (bronze 611, silver 1.448, gold 1.092) | incluídos nos jobs | 19 min |

  O que as medições mostram: dez vezes mais dado custou 2,2 a 2,4 vezes mais nos jobs de dados (boa parte do custo de 1 milhão é fixa); o portão como job separado custava tanto quanto processar o dado, e por isso foi para dentro do job de cada camada; subir o teto de workers com só 10 arquivos encareceu sem acelerar; e levar o portão para dentro do job encurtou o dia (de 26 para 19 minutos) sem baixar o consumo, porque a avaliação passou a rodar no cluster maior do job da camada. O custo desse dia de 10 milhões, na tarifa FLEX, ficou perto de US$ 0,28. São um ponto de 1 e um de 10 milhões, com 1 dia de histórico: não dão para extrapolar para os 300 milhões.
- **Partições de shuffle:** o AQE só junta partições, nunca cria. O valor por job comporta o volume, com alvo de 128 MB por partição.

### O que funciona na amostra e precisa mudar em escala

| Ponto | Problema em escala | Tratamento |
|---|---|---|
| Unicidade contra todo o histórico | A regra do contrato é global, sem janela de dias. Conferir contra a silver obrigaria a ler e embaralhar todos os ids já publicados a cada dia | Tabela só de ids (`silver.id_publicado`), dividida em baldes pelo id (`bucket(N, id_transacao)`). Os ids do dia vão para uma tabela de apoio com a mesma divisão, e o Spark cruza as duas balde a balde (storage-partitioned join): o histórico não é embaralhado, só os ids do dia. Há teste que confere o plano sem `Exchange`. Implementado e testado localmente; o ganho em escala depende de teste de carga com vários dias de histórico |
| Snapshot diário de saldo | Regrava todos os contratos todo dia; o full outer join embaralha tudo | `bucket(id_contrato)` nas duas pontas |
| CSV de origem | Gzip único não é divisível: uma tarefa leria tudo | Exigir arquivo divisível, vários arquivos ou o Parquet do contrato |
| Landing | Um prefixo único com todos os dias faria a bronze reler o histórico inteiro a cada execução | Landing organizado por dia: o job recebe `.../{ano}/{mes}/{dia}/` e lê só a pasta do dia, com as subpastas (uma por agência) (é como o Terraform configura). Na amostra, um CSV único traz três dias e o job filtra o dia |
| Escrita | Um shuffle do dia por tabela para dimensionar arquivos | Manter (`write.distribution-mode=hash` + AQE dão poucos arquivos grandes por dia; na amostra, um por partição); compactação pelo otimizador de tabelas do Glue Data Catalog (seção 8) |
| Reprocessar dia antigo | Refaz silver e gold de todos os dias seguintes | Custo documentado no runbook |

### Otimizações Spark no código

| Otimização | Onde | Por quê |
|---|---|---|
| Broadcast join | Domínio COSIF na silver e na gold | 8 linhas: evita o shuffle dos lançamentos. Deixa de servir quando a tabela pequena não cabe na memória; o histórico de ids é o exemplo: por isso ele fica numa tabela em baldes, cruzada balde a balde |
| Cache | `classificado` na silver; resultados da gold | Cada um alimenta conferência e escrita. Custa memória e disco; por isso só as colunas usadas, e `unpersist` ao final. Na bronze não há cache: não economizaria leitura |
| Particionamento | Tabelas por dia; filtros sempre na partição | Poda de partição em toda leitura |
| Skew | Agregações por contrato e conta | A agregação parcial reduz cada chave a uma linha por tarefa antes do shuffle; AQE ligado como rede de segurança. *Salting* não se justifica |
| Sem UDF Python | Todo o código | A execução fica na JVM |

## 8. Segurança e governança

Tudo abaixo está no Terraform e foi aplicado nas duas contas, salvo o que está marcado como desligado por variável.

### Proteção do dado
- **Criptografia:** SSE-KMS com chave do domínio (rotação ligada) em dados, artefatos, logs e tópico de alertas; TLS obrigatório por política de bucket; acesso público bloqueado; versionamento.
- **Menor privilégio:** uma role por job (`iam.tf`). A bronze lê sua pasta do landing e escreve na bronze e no controle; a silver lê a bronze e o domínio COSIF e escreve na silver e no controle; a gold lê a silver e escreve na gold e no controle; a de qualidade lê as três camadas, escreve só no controle e é a única que pede avaliação ao Glue Data Quality e entrega a ele a role de avaliação. Nenhum job apaga tabela.
- **Limite de permissões** (*permissions boundary*, `infra/bootstrap/permissions_boundary.tf`): toda role que a esteira cria leva um teto definido na base da conta.
- **Retenção (5 anos quente + 10 frio):** implementado para o arquivo de origem: o landing vai para arquivamento aos 5 anos e é apagado aos 15. Para as tabelas Iceberg, o Terraform aplica Intelligent-Tiering, que barateia sozinho o que não é lido, mas **não há hoje camada fria nem expiração por idade nas tabelas**. Não se arquiva arquivo por arquivo de uma tabela Iceberg sem torná-la ilegível; o desenho para cumprir os 5 + 10 anos nas tabelas é: (1) manter 5 anos de partições nas tabelas; (2) todo mês, copiar as partições com mais de 5 anos para uma tabela de arquivo em classe fria (ou exportá-las em Parquet para um prefixo com ciclo de vida de arquivamento) e removê-las da tabela principal; (3) apagar do arquivo o que passar de 15 anos. Isso está no desenho, não implementado.

### Linhagem
- **No Glue Data Catalog, nativa do Glue 6.1:** cada job que grava envia ao catálogo, sem código no script, o que leu, o que escreveu e de quais colunas cada coluna saiu (eventos OpenLineage). Vê-se na aba de linhagem da tabela, por API (`GetLineageNode`; `scripts/aws/show_lineage.py` percorre os nós de origem e imprime o caminho em texto e em Mermaid) e, depois de ligada a exportação pelo administrador (um comando, passo do deploy), por SQL numa tabela de sistema. As roles dos jobs têm `glue:PostLineageEvent`, e o limite de permissões também tem de tê-la com recurso `*`: a ação não aceita restrição por recurso, e com um ARN no limite o Glue nega o envio e descarta os eventos sem derrubar o job. Foi o que aconteceu nas primeiras execuções em homologação; há teste de plano para o erro não voltar.
- **Declarada pelo job:** a captura automática deduz as origens do plano de execução e perde algumas (DataFrame que vem de cache; tabela lida que é a mesma gravada). Por isso cada job, ao terminar bem, publica um evento com tudo o que leu e gravou (`src/saldo_contrato/lineage.py`, API `PostLineageEvent`, formato OpenLineage), com a identificação de tabela que o catálogo usa (namespace `arn:aws:glue:<região>:<conta>`, nome `table/<database>/<tabela>`), para os dois caminhos formarem um grafo só. Fonte: Glue Developer Guide, *How lineage capture works* e *Publishing lineage from third-party and open-source sources*.
- **Na linha:** toda linha carrega `_run_id` (no Glue, o id da execução) e `_arquivo_origem`; os snapshots Iceberg registram cada commit.
- Localmente (Docker) não há linhagem de catálogo: só as colunas de linhagem e os snapshots.

### Governança de acesso: Lake Formation em modo híbrido (`governance.tf`)
- **Por que modo híbrido:** os jobs que mantêm as tabelas continuam com acesso por IAM, sem mudança (o grupo `IAMAllowedPrincipals` permanece); só recebem a permissão de local de dados, porque num local registrado criar tabela passa pelo Lake Formation. Quem **consome** entra pelo Lake Formation: recebe permissão por etiqueta e é incluído explicitamente (opt-in). É o caminho que a AWS documenta para adotar o Lake Formation sem interromper cargas existentes.
- **Registro:** a pasta `warehouse/` do bucket de dados é registrada com role própria (recomendação da AWS para local com chave KMS gerenciada pelo cliente).
- **Classificação por LF-Tags:** `camada` (bronze, silver, gold, controle), `dominio` (financas_contabilidade) e `classificacao` (confidencial, pessoal). Os databases são etiquetados; tabelas e colunas herdam.
- **Perfis de leitura** (roles sem acesso direto ao S3; o dado vem pelo Lake Formation):
  - `<prefixo>-leitor-contabilidade`: a gold e o controle (para saber quais dias estão fechados), e só o que é `confidencial`;
  - `<prefixo>-leitor-auditoria`: todas as camadas, quarentenas e controle, inclusive o que é `pessoal`.
- **Segunda etapa** (`tabelas_criadas = true`, depois do primeiro fechamento, porque as tabelas são criadas pelos jobs): as colunas `id_conta` e `id_contrato` passam a `classificacao = pessoal`, e o perfil de contabilidade deixa de enxergá-las; e liga-se o **otimizador de tabelas** do Glue Data Catalog nas 11 tabelas do pipeline: retenção de snapshots (7 dias, a janela de time travel e rollback) e remoção de arquivos órfãos em todas, e compactação nas quatro que acumulam arquivos pequenos (`bronze.lancamento_raw`, `silver.lancamento`, `gold.saldo_contrato_diario` e `controle.fechamento_diario`); são 26 otimizadores. Na tabela de rejeitados da bronze, a linha bruta também recebe a etiqueta `pessoal`. Em homologação a segunda etapa fica desligada: a esteira apaga as tabelas a cada validação.
- **Interruptor:** `habilitar_lake_formation = false` deixa o pipeline só com IAM.
- **Base da conta** (`infra/bootstrap/governance.tf`): a role de deploy é administradora do Lake Formation (só um administrador cria etiquetas, concede e inclui perfis) e a configuração da conta mantém o acesso por IAM em databases e tabelas novos. Limite conhecido: um administrador do Lake Formation pode conceder a si mesmo a leitura de qualquer tabela; a barreira é a aprovação humana antes do `apply` em produção.
- **Dicionário de dados:** descrição de cada tabela e coluna gravada no catálogo na criação da tabela (`data_dictionary.py`).
- **LGPD:** não há PII direta. `id_conta` e `id_contrato` são identificadores vinculáveis a uma pessoa (dado pessoal pseudonimizado): estão marcados no dicionário e recebem a etiqueta `pessoal`. A tabela por agência não os expõe.
- **Limites:** o Athena não lê Iceberg V3, então exercitar a leitura governada exige um motor que leia V3 e respeite o Lake Formation (Glue ou EMR com controle de acesso fino, Redshift); isso não foi testado. Filtro de linha por `cod_agencia` para perfis regionais fica como evolução.

### DataSecOps (`security.tf`, `ci.yml`)
- **No CI, a cada pull request:** varredura de segredos no histórico (gitleaks) e análise estática do Terraform (Checkov), no job `seguranca`. Qualquer achado reprova; as exceções são 14 identificadores (30 ocorrências em arquivos anteriores ao job), cada um com o motivo, em `.checkov.yaml` ou no próprio recurso. Os mesmos verificadores rodam na máquina (`make seguranca`), e `make verificar` roda tudo o que o CI roda, antes do push.
- **Na conta, desligados por variável** (cobram por uso; ligam-se com `habilitar_macie`, `habilitar_trilha_dados`, `habilitar_guardduty`):
  - **Amazon Macie:** job único de descoberta de dado sensível no bucket de dados, com amostragem configurável;
  - **AWS CloudTrail:** trilha só com os eventos de dados do bucket de dados (quem leu, alterou ou apagou cada objeto), com validação de integridade dos arquivos, gravando num bucket de auditoria próprio que a role de deploy configura mas não lê;
  - **Amazon GuardDuty:** detector com a proteção do S3;
  - achados do Macie e do GuardDuty vão para o tópico de alertas.
- **Esteira:** entrada do GitHub por OIDC, sem chave de acesso; role de deploy restrita a repositório, ambiente e branch; produção só recebe o que já está implantado em homologação (seção 10).

Premissas do Terraform: um ambiente por conta AWS, `hml` ou `prd` (os databases não levam o ambiente no nome); Glue 6.1 disponível na região escolhida.

## 9. Operação

- **Logs:** uma linha JSON por evento (`job`, `run_id`, `dt_processamento`, contagens, duração, `motivo` em caso de falha), na saída padrão, que no Glue vai para o CloudWatch Logs.
- **Onde ficam os logs:** a partir do Glue 5.0 (a confirmar no 6.1, no deploy) a saída padrão do script vai para `<prefixo>/output` e os logs do Spark para `<prefixo>/error`; o Terraform cria os dois grupos (com retenção e criptografia) e passa o prefixo ao job em `--custom-logGroup-prefix`.
- **Alertas (Terraform):** job em FAILED, TIMEOUT ou STOPPED (EventBridge → SNS); avaliação do Glue Data Quality de qualquer das três camadas com regra reprovada (EventBridge → SNS); execução do fechamento no Step Functions que termina sem sucesso (EventBridge → SNS); fração de linhas em quarentena acima do nível de aviso (10%); qualquer linha rejeitada na bronze (elas ficam fora do saldo do dia); 26 horas seguidas sem nenhum dia fechado: este alarme existe mas **não notifica em nenhum ambiente nesta entrega**, porque não há execução agendada e ele ficaria sempre disparado; `execucao_diaria = true` liga a notificação quando houver agendamento (métrica extraída do evento `dia_fechado`, que o job de qualidade registra quando a avaliação da gold aprova; reprocessar um dia antigo também conta como fechamento, então o alarme indica ausência de atividade, não o dia específico).
- **Painel do CloudWatch** (`monitoring.tf`, `<prefixo>-fechamento`), nove gráficos, entre eles o volume do dia por camada e a duração de cada job: execuções dos quatro jobs (bronze, silver, gold e qualidade) com sucesso e com erro; duração dos quatro jobs; fração de linhas em quarentena, com as linhas de aviso e de bloqueio; dias fechados; execuções do Step Functions por resultado; tempo da execução; regras do Glue Data Quality aprovadas e reprovadas. Não cria métrica: mostra as que já existem. Nomes e dimensões das métricas vêm da documentação e só se confirmam na conta.
- **Métricas de qualidade:** `silver.dq_metricas`, por dia e regra; no Glue Data Catalog, a nota e o resultado de cada avaliação.
- **Manutenção Iceberg:** compactação, retenção de snapshots e remoção de arquivos órfãos pelo otimizador de tabelas do Glue Data Catalog, no Terraform (seção 8, segunda etapa).
- **Falhas e reprocessamento:** ver `docs/runbook.md`.

### Sucesso não é prova de que deu certo: monitores de execução (`monitoring_execution.tf`)

Um job pode terminar em sucesso sobre um arquivo pela metade, ou passar hoje e não caber na janela amanhã. O Well-Architected (Data Analytics Lens, BP 1.2) pede monitorar, além das falhas, a disponibilidade do dado de origem e se o resultado foi produzido. Há três famílias de aviso, todas no CloudWatch e no EventBridge, com o mesmo destino (tópico SNS), qualquer que seja o orquestrador:

| Família | O que avisa | De onde vem |
|---|---|---|
| **Falha de execução** | Job em FAILED, TIMEOUT ou STOPPED; execução do Step Functions sem sucesso | Eventos dos serviços no EventBridge |
| **Qualidade do dado** | Regra do Glue Data Quality reprovada em qualquer camada; quarentena acima do aviso; qualquer linha rejeitada na bronze | Evento do Glue Data Quality; métricas extraídas do log dos jobs |
| **Execução com sucesso, mas suspeita** | Volume do dia muito diferente do dia anterior (50%, para mais ou para menos); job que terminou usando mais de 80% do limite de tempo; nenhum dia fechado em 26 horas (este só notifica com execução agendada) | Métricas extraídas do log dos jobs |

O Airflow (local aqui; MWAA em produção) e o Step Functions mostram **a execução**: qual passo rodou, quanto demorou, onde parou. Os avisos não dependem deles: saem dos serviços e do log dos jobs, por isso valem para as duas orquestrações e para um job disparado à mão. Evolução: detecção de anomalias do próprio Glue Data Quality sobre as estatísticas de cada avaliação.

## 10. Homologação, produção e esteira

As duas contas existem e estão implantadas pela esteira descrita aqui; homologação rodou o pipeline com dados fictícios, produção ainda não rodou nenhum job.

![Esteira e ambientes](img/pipeline-and-environments.png)

O mesmo fluxo, em texto:

```mermaid
flowchart LR
  PR[Pull request] --> CI[CI: lint, testes, Terraform, DAG,<br/>segredos e análise estática]
  CI -->|merge na branch hml,<br/>CI verde| HML
  subgraph CONTA_HML[Conta de homologação]
    HML[Plano e deploy<br/>Terraform]
  end
  HML -->|merge de hml na main,<br/>CI verde| CONF[Conferência: main idêntica a hml<br/>e deploy de hml concluído]
  CONF --> PLANO
  subgraph CONTA_PRD[Conta de produção]
    PLANO[Plano<br/>Terraform] --> APLICA[Aplica o plano<br/>calculado]
    APLICA --> DAG[Fechamento do dia, disparado à mão:<br/>bronze, silver e gold, cada uma seguida<br/>do portão do Glue Data Quality<br/>Step Functions ou Airflow local]
  end
```

- **Uma conta AWS por ambiente** (`hml` e `prd`), como a AWS recomenda para separar produção de não produção. O mesmo Terraform (`infra/pipeline`) serve aos dois; o que muda está em `envs/<ambiente>/terraform.tfvars`. O estado do Terraform de cada ambiente fica num bucket da própria conta.
- **O que muda em homologação:** o que os jobs gravam no warehouse expira em 7 dias (não se guarda histórico em hml); os jobs rodam em FLEX (capacidade ociosa, tarifa menor), com teto de 4 workers G.1X; o portão de reavaliação usa o transform; a segunda etapa da governança (etiqueta de coluna e otimizador) fica desligada. A expiração por ciclo de vida numa pasta de tabelas Iceberg contraria a recomendação da AWS (pode apagar arquivo ainda referenciado); aqui é aceita porque homologação não guarda histórico: as tabelas são apagadas e recriadas a cada conferência (`scripts/aws/validate_hml.py`).
- **Base de cada conta** (`infra/bootstrap`, aplicada uma vez por quem administra): bucket do estado, provedor OIDC do GitHub, role de deploy, limite de permissões, configuração do Lake Formation e alerta de orçamento. É aplicada à mão porque a esteira precisa da role e do bucket para existir, e a role não pode criar a si mesma. A role só aceita este repositório, o ambiente do GitHub de mesmo nome e a branch do ambiente (`hml` em homologação, `main` em produção); não existe chave de acesso no GitHub. Toda role que a esteira cria leva um limite de permissões definido na base (sem ele, a esteira poderia criar uma role com mais poder que o dela). A role de deploy não pode assumir as roles que cria. Ela não roda job nem apaga tabela, em nenhum ambiente; a de produção tem ainda negado o acesso direto ao conteúdo do bucket de dados. Essas negações evitam acidente, não ataque: a role administra o bucket e o catálogo e implanta o código dos jobs que leem o dado. O controle final sobre o que chega a produção é o merge na `main`, feito por quem responde pelo ambiente, e a conferência da esteira contra homologação.
- **Esteira** (`.github/workflows/deploy.yml`), com uma branch por ambiente: o push (merge) na branch `hml` implanta em homologação e o push na `main` implanta em produção. Nos dois casos o CI roda antes, dentro da própria esteira; o CI de pull request nunca dispara deploy. O merge é o ato de promover.
  1. plano e deploy em homologação (branch `hml`), um commit de cada vez;
  2. merge de `hml` na `main`: antes de tocar a conta de produção, a esteira confere que o conteúdo da `main` é idêntico ao da branch `hml` e que o deploy desse commit em `hml` terminou com sucesso. Um push direto na `main`, ou um merge antes de o deploy de `hml` terminar, para aqui;
  3. plano de produção, que fica no log da execução, e aplicação exatamente desse plano, no mesmo job.
  O que foi implantado em homologação é o que vai para produção: mesmo conteúdo, e o pacote dos jobs leva o hash do conteúdo no nome.
- **A esteira não executa o pipeline de dados.** Ela testa o código (CI) e o implanta; rodar os jobs com dados é outra ação, de quem opera o ambiente. Executar o pipeline a cada merge não escala: o custo cresceria com o volume de dados e com o número de pipelines, e mudar um script faria rodar todos. A correção do código é provada no CI, que roda os testes com Spark e Iceberg nas versões do Glue, sem conta.
- **Só o que mudou é enviado, nos dois ambientes.** O Terraform compara o estado com o código e altera apenas a diferença. O script de cada job e o pacote Python levam o hash do conteúdo no nome do arquivo: mudar um script troca esse arquivo e atualiza só esse job; os outros jobs, as tabelas e o dado não são tocados. Sem diferença, o apply não faz nada.
- **Conferência manual em homologação** (`scripts/aws/validate_hml.py`), para quando se quer ver a mudança com dados: limpa as tabelas de homologação (pela API do Glue e do S3), roda os três dias da amostra nos jobs Glue (cada job de camada seguido do job de reavaliação da mesma camada), compara os números registrados no log dos jobs com a referência (183.952 válidos, 16.046 em quarentena, saldo de −83.299.995,14; 6, 15 e 12 regras aprovadas) e confere que a linhagem das tabelas chegou ao Glue Data Catalog. O Athena não lê Iceberg V3, por isso a conferência é pelo log. Para uma mudança pontual, basta rodar o job alterado.
- **Por que uma branch por ambiente e não aprovação na esteira:** a aprovação nativa do GitHub (revisores obrigatórios no ambiente) não existe em repositório privado fora do plano Enterprise. Com uma branch por ambiente, quem aprova é quem faz o merge, e a regra vale em qualquer plano. O custo é manter duas branches iguais; a conferência da esteira impede que elas divirjam no caminho para produção.
- **Em homologação a limpeza do script só marca os arquivos como excluídos** (o bucket é versionado); quem apaga de vez é a expiração: a versão atual expira em 7 dias e a versão antiga sai 7 dias depois (um arquivo que ninguém apagou fica, no pior caso, 14 dias).
- **Quem roda o fechamento na conta:** a máquina de estados do Step Functions (console ou CLI, com `{"dt_processamento": "AAAA-MM-DD"}`) ou a DAG no Airflow local (`make airflow-local AMBIENTE=<ambiente> PERFIL=<perfil>`). As duas fazem a mesma sequência de três jobs e nenhuma tem agendamento. A máquina de estados tem 31 estados e só roda jobs (`startJobRun.sync` e a consulta à nova tentativa); a DAG tem três tarefas. A esteira não dispara nenhuma das duas.
- **Disparo manual da esteira:** repete a esteira da branch escolhida, com o CI antes.
- **O que a conferência manual prova e o que não prova:** prova que o código e a infraestrutura funcionam no Glue de verdade, com resultado conhecido. Não exercita o volume nem o histórico de produção.
- **Desenho para o volume de produção, não implementado:** homologação lê produção sem copiar. Os jobs de hml abrem um segundo catálogo apontando para a conta de produção (somente leitura: política do catálogo, do bucket e da chave em produção, restritas às roles dos jobs de hml), leem de lá o arquivo do dia, os ids já publicados e o saldo do dia anterior, e gravam só o dia testado em hml, que expira em 7 dias. Compara-se então a gold de hml com a de produção para o mesmo dia. Evita dobrar o armazenamento (o histórico existe uma vez só) e cria uma dependência de leitura de hml sobre produção. Para dado sensível, o acesso de pessoas a hml fica fechado; a alternativa, se a leitura entre contas for vetada, é exportar um dia com `id_conta` e `id_contrato` pseudonimizados de forma consistente.

### Trabalho em equipe e escala de pessoas (DataOps)

O dia a dia de uma mudança, para qualquer pessoa do time (detalhe em `CONTRIBUTING.md`):

1. Desenvolve e testa na própria máquina, em Docker, com as versões do Glue: não precisa de conta AWS nem disputa ambiente com ninguém.
2. Abre um pull request: o CI roda lint, testes, validação e testes de plano do Terraform, DAG e análise de segurança. Sem CI verde e sem revisão, não entra na `hml` nem na `main`.
3. O merge na branch `hml` implanta em homologação; quem fez a mudança roda à mão o job alterado, se quiser vê-lo com dados.
4. O merge de `hml` na `main` implanta em produção; a esteira recusa conteúdo que não esteja implantado em homologação.

Ninguém tem chave de acesso: a esteira entra nas contas por OIDC, e as roles que ela cria levam o limite de permissões.

O que este desenho comporta e onde ele para de escalar, com o caminho da AWS para cada ponto:

| Ponto | Hoje | Com 10 pessoas | Com 100 pessoas ou muitos pipelines |
|---|---|---|---|
| Ambiente de desenvolvimento | Docker local, por pessoa | Funciona | Funciona; conta de sandbox por time para o que só existe na AWS (Organizations, *Best practices for a multi-account environment*: separar produção de teste e desenvolvimento em contas) |
| Homologação | Um deploy por vez, só do que mudou; a esteira não executa pipeline | Funciona | Funciona para o deploy (o custo não cresce com o volume de dados nem com o número de pipelines); conta de homologação por domínio para isolar os times |
| Terraform | Um módulo e um estado por ambiente | Funciona | Um estado por pipeline ou domínio, e módulos compartilhados versionados (Prescriptive Guidance, *Best practices for code base structure and organization*) |
| Nomes no catálogo | Databases `bronze`, `silver`, `gold`, `controle`, um pipeline por conta | Funciona | Colidem com um segundo pipeline na mesma conta: database por domínio, ou conta por domínio de dados |
| Acesso ao dado | LF-Tags por camada, domínio e classificação | Funciona | É o que escala: novas tabelas herdam as etiquetas; novos perfis recebem por etiqueta, não tabela a tabela |
| Revisão e donos | Revisão no pull request; aprovadores de produção no GitHub | Funciona | Donos por pasta (CODEOWNERS) e ambientes de aprovação por domínio |
| Orquestração | Uma DAG e uma máquina de estados | Funciona | Airflow compartilhado (MWAA), uma DAG por pipeline, mesma convenção de nomes |

Fontes: Well-Architected Data Analytics Lens, princípio 2 (BP 2.1 controle de versão, BP 2.2 dado de teste e ambiente de homologação, BP 2.3 testar e validar implantações, BP 2.4 procedimentos de deploy, teste, rollback e reprocessamento); AWS Organizations User Guide, *Best practices for a multi-account environment*; Prescriptive Guidance, *Best practices for using the Terraform AWS Provider*.

## 11. Mapa de boas práticas: DAMA-DMBOK × serviços da AWS

As onze áreas de conhecimento do DAMA-DMBOK e quatro práticas transversais, com o serviço da AWS que atende cada uma e o que existe no repositório. Situação: **implantável** (no Terraform, ligado por padrão), **desligado por custo** (no Terraform, atrás de variável) ou **desenho**. Os itens implantáveis estão aplicados em homologação e em produção; o que rodou com dados foi em homologação (ver o fim desta seção).

| Área | Serviço AWS | O que está implementado | Situação |
|---|---|---|---|
| Governança de dados | Lake Formation (LF-Tags), IAM | Modo híbrido, etiquetas de camada, domínio e classificação, perfis de leitura, restrição por coluna (`governance.tf`, `infra/bootstrap/governance.tf`) | Implantável; etiqueta de coluna na segunda etapa |
| Arquitetura de dados | S3, Glue, Iceberg, Step Functions | Medallion em Iceberg V3, um ambiente por conta (`infra/pipeline`, este documento, `architecture.drawio`) | Implantável |
| Modelagem e design | Glue Data Catalog | Schemas por camada e dicionário de dados no catálogo (`schemas.py`, `data_dictionary.py`) | Implantável |
| Armazenamento e operações | S3 (ciclo de vida), otimizador de tabelas do Glue Data Catalog | Ciclo de vida do landing e do warehouse (`storage.tf`); compactação, snapshots e órfãos (`governance.tf`) | Implantável; otimizador na segunda etapa. Camada fria das tabelas: desenho |
| Segurança de dados | KMS, IAM, Lake Formation, Macie, CloudTrail, GuardDuty | Criptografia, TLS, uma role por job, limite de permissões (`storage.tf`, `iam.tf`, `infra/bootstrap`); Macie, trilha de eventos de dados e GuardDuty (`security.tf`) | Implantável; Macie, trilha e GuardDuty desligados por custo |
| Integração e interoperabilidade | Glue (jobs), Step Functions, Airflow, EventBridge | Quatro jobs, máquina de estados, DAG (`jobs/`, `orchestration.tf`, `dags/`) | Implantável; MWAA: desenho (Airflow local no lugar) |
| Documentos e conteúdo | — | Não se aplica: só dado estruturado | Fora do escopo |
| Dados mestres e de referência | Glue Data Catalog | Domínio COSIF como tabela de referência, validado a cada execução (`silver.cosif_dominio`) | Implantável; vigência (SCD2): desenho |
| Data warehousing e BI | Redshift, QuickSight | Tabelas gold nos grãos de consumo | Desenho |
| Metadados | Glue Data Catalog (linhagem, tabelas de sistema) | Linhagem nativa do Glue 6.1 por tabela e coluna, conferida pelo script de conferência de hml; descrições no catálogo; colunas de linhagem em toda linha | Implantável; glossário de negócio (SageMaker Catalog): desenho |
| Qualidade de dados | Glue Data Quality, CloudWatch | Regras e quarentena no job (`quality_rules.py`); portão do Glue Data Quality nas três camadas (`rules/*.dqdl`, `quality_job.py`, `observability.tf`); quarentena na bronze e na silver | Implantável; avaliação por catálogo e detecção de anomalias: desenho |
| DataOps | GitHub Actions, Terraform | CI (lint, 299 testes, Terraform, DAG), esteira com uma branch por ambiente (hml → deploy; main → conferência → deploy em prd), testes de plano do Terraform (`.github/workflows`, `infra/*/tests`) | Implantável; esteira desativada por variável até o deploy |
| DataSecOps | IAM (OIDC), Macie, CloudTrail, GuardDuty | OIDC sem chave, limite de permissões, gitleaks e Checkov no CI, serviços de detecção (`infra/bootstrap`, `ci.yml`, `security.tf`) | Implantável; serviços de detecção desligados por custo |
| Monitoramento | CloudWatch, EventBridge, SNS, Budgets | Logs JSON, filtros de métrica, alarmes, painel, alertas, orçamento (`observability.tf`, `monitoring.tf`, `infra/bootstrap/budget.tf`) | Implantável |
| Testes | — (pytest, `terraform test`, imagem do Airflow) | Unitários e de integração dos jobs, regras DQDL, máquina de estados interpretada, DAG na imagem do Airflow 3.3.1, planos do Terraform | Executados localmente e no CI |

### O que foi confirmado na conta de homologação e o que falta

Confirmado (2026-12-08, dados fictícios):

- Os jobs no Glue 6.1 gravando e lendo Iceberg **V3** pelo Glue Data Catalog, com os comentários de tabela e coluna no catálogo.
- O transform do Glue Data Quality avaliando as três camadas dentro do job de cada uma (três jobs por dia) e publicando os resultados; as regras de alerta; a opção de detecção de anomalias aceita.
- A linhagem nativa registrada no catálogo depois da correção do limite de permissões, e a tabela de sistema `job_runs` ativa.
- A leitura do landing por `ano/mês/dia/<agência>/`, a execução FLEX e a máquina de estados.
- Painel, métricas e alarmes do CloudWatch (um alarme visto disparando).
- A esteira: deploy por OIDC nas duas contas e a conferência de produção contra homologação, que barrou uma promoção feita antes de o deploy de homologação terminar.

Falta confirmar:

- A linhagem de ponta a ponta no catálogo: a captura automática registrou silver → gold, mas não a bronze como origem da silver nem a origem do saldo por contrato. Cada job passou a declarar tudo o que lê e grava (`lineage.py`, API `PostLineageEvent`); falta ver o grafo completo depois de uma execução com essa versão.
- A detecção de anomalias apontando um desvio (precisa de três execuções) e o e-mail de alerta chegando.
- As estatísticas de coluna, o notebook de consumo e a leitura governada pelo Lake Formation por um motor que leia V3.
- O otimizador de tabelas sobre V3 e a origem em Parquet.
- O ganho da tabela de ids com vários dias de histórico, e o volume do enunciado.
- Um dia fechado em produção.
- Workers Graviton (padrão do Glue 6.1 e mais baratos) ficaram de fora: o provedor AWS do Terraform ainda recusa esses tipos de worker.

Fontes da AWS: Glue Developer Guide, *Getting started with AWS Glue Data Quality for the Data Catalog* (seção *Using preprocessing queries*: avaliação limitada ao dia); whitepaper *Organizing Your AWS Environment Using Multiple Accounts*; whitepaper *Building Data Lakes on AWS*; Well-Architected Analytics Lens (ambientes separados e conjunto de teste conhecido); Well-Architected, pilar de sustentabilidade, SUS04-BP05 (evitar duplicar dado); Prescriptive Guidance, *Best practices for using the Terraform AWS Provider* (estrutura por ambiente, backend por ambiente, OIDC, análise estática) e *Using Apache Iceberg on AWS*; Glue Developer Guide, *AWS Glue Data Quality* (tabelas Iceberg do catálogo, alertas pelo EventBridge), *Data quality monitoring at the catalog and database level*, *Lineage for AWS Glue ETL jobs*, *Querying lineage with the lineage APIs* e *Table optimization prerequisites*; Lake Formation Developer Guide, *Hybrid access mode*, *Hybrid access mode considerations and limitations*, *Requirements for roles used to register locations*, *Registering an encrypted Amazon S3 location* e *Lake Formation tag-based access control*; AWS Big Data Blog, *Read and write Apache Iceberg tables using AWS Lake Formation hybrid access mode*; IAM User Guide, *Permissions boundaries for IAM entities*. O DAMA-DMBOK é referência de mercado, não documentação da AWS.

## 12. Evoluções

1. Teste de carga no volume do enunciado (320 arquivos, 300 milhões de linhas por dia, vários dias de histórico) para calibrar o dimensionamento de produção e medir o ganho da tabela de ids.
2. Homologação lendo produção sem copiar (seção 10), depois que produção tiver histórico.
3. `bucket(id_contrato)` no saldo, para o join com o dia anterior (a tabela de ids para a unicidade global já existe).
4. Regras dinâmicas do Glue Data Quality (comparar com a média dos últimos dias), que só existem no transform, no lugar das faixas fixas de alerta; avaliação por catálogo ou database para as tabelas fora do pipeline.
5. Branch de auditoria (write-audit-publish) e visões de consumo só com dias fechados.
6. Glossário de negócio e produtos de dados (Amazon SageMaker Catalog); Redshift Serverless e BI para o consumo, e o Athena com DuckDB quando chegar a São Paulo; visões materializadas Iceberg com atualização incremental para as agregações da gold; Amazon MWAA no lugar do Airflow local.
7. Domínio COSIF com vigência (SCD2), para reclassificar o histórico quando o plano contábil mudar.
8. Filtro de linha por agência no Lake Formation; camada fria das tabelas; S3 Tables, para manutenção gerenciada.
9. Workers Graviton, quando o provedor do Terraform aceitar; contrato de dados versionado e validado na origem.

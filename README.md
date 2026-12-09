# Saldo consolidado por contrato — Spark no AWS Glue, medallion em Iceberg V3

Pipeline diário que ingere os lançamentos contábeis (`fin_contabilidade_saldo_contrato`), aplica as regras de qualidade do contrato de dados e produz o saldo consolidado por contrato e por conta, a classificação COSIF e a reconciliação por agência.

- **Engine:** PySpark, no formato de job do AWS Glue 6.1 (Spark 4.1.3, Python 3.14, com o modo ANSI ligado, que é o padrão). No Glue 6.1 a linhagem (por tabela e por coluna) vai para o Glue Data Catalog sem mudar o script.
- **Tabelas:** Apache Iceberg `format-version 3`, particionadas por dia, no Glue Data Catalog.
- **Camadas:** bronze (fiel ao arquivo) → silver (tipada, validada, sem duplicata) → gold (agregada), com um **portão de qualidade do AWS Glue Data Quality no fim do job de cada camada** e quarentena do que é rejeitado.
- **Governança e operação, em serviços da AWS:** linhagem e dicionário de dados no Glue Data Catalog, Lake Formation (classificação por etiquetas e perfis de leitura), Step Functions, CloudWatch, EventBridge e SNS, tudo em Terraform, com esteira de homologação e produção no GitHub Actions.

![Visão simples da arquitetura](docs/img/architecture-simple.png)

O desenho detalhado, com todos os recursos, está em [`docs/architecture.md`](docs/architecture.md).

**O que o desafio pede e onde está cada item** (as cinco regras de qualidade, as cinco saídas da gold e os requisitos técnicos, com o arquivo, o motivo e a evidência): [`docs/requirements.md`](docs/requirements.md).

O que foi executado:

- **Em Docker local**, com as mesmas versões de Spark, Python e Iceberg do Glue 6.1: os 333 testes e os três dias da amostra do desafio.
- **Na AWS, em homologação:** a infraestrutura foi implantada pela esteira (GitHub Actions, por OIDC) e o pipeline rodou no AWS Glue 6.1 com 1, 10 e 32 milhões de linhas fictícias por dia (`scripts/generate_synthetic_data.py`), com o portão do AWS Glue Data Quality em cada camada. Foram exercitados também o reprocesso de um dia já fechado (mesmos números), a origem em Parquet particionado, a linhagem de ponta a ponta no Glue Data Catalog e o consumo por SQL no Amazon Redshift Serverless. Os números medidos estão em `docs/architecture.md` (seção 7) e `docs/observability.md`.
- **Na AWS, em produção:** a infraestrutura é implantada pela mesma esteira, a partir da `main`, e recebe cada versão quando `hml` é promovida. Nenhum job rodou lá.
- **Um bucket do S3 por camada:** aplicado em homologação pela esteira em 2026-12-09 e exercitado com dois dias fictícios de 200 mil linhas (2026-12-12 e 2026-12-13): cada tabela ficou no bucket da sua camada, as regras de qualidade passaram (6, 15 e 12) e o Redshift leu a gold pelo Lake Formation. As tabelas de homologação foram recriadas nessa troca; as medições de volume (1, 10 e 32 milhões de linhas) são anteriores, de quando as camadas eram pastas de um bucket único.

A amostra do desafio é confidencial e não foi enviada à AWS: o que rodou na conta são dados inventados pelo gerador.

## Como rodar

Pré-requisitos: Docker e `make`. A primeira construção da imagem precisa de internet (cerca de 500 MB de download; alguns minutos). Depois dela, `make demo`, `make test`, `make sql` e `make lint` rodam sem internet. `make tf-validate`, `make tf-test` e `make dag-test` baixam as imagens do Terraform e do Airflow (esta, ~2 GB) na primeira vez.

Os dois arquivos do desafio (`fin_contabilidade_saldo_contrato.csv` e `cosif_dominio.csv`) não estão no repositório: são material do enunciado. Para rodar a demonstração, coloque-os em `data-engineer-senior-aws/desafio_tecnico_candidato/dados/` (ou informe outro caminho: `make demo ORIGEM=<csv> COSIF=<csv>`). Sem eles, funcionam `make lint`, `make test` (três testes que usam o arquivo real são pulados), `make tf-validate`, `make tf-test` e `make dag-test`.

```
make build     # imagem com Spark 4.1.3 + Iceberg 1.11.0 (~2 min na primeira vez)
make clean     # se já rodou uma versão anterior: o formato das tabelas mudou
make demo      # os três dias da amostra: bronze, silver e gold, cada job com o seu portão de qualidade (alguns minutos)
make test      # 333 testes (alguns minutos)
```

Consultar o resultado:

```
make sql Q="SELECT * FROM glue_catalog.controle.fechamento_diario ORDER BY 1, 2"
make sql Q="SELECT dt_referencia, sum(vl_movimento_dia) movimento, sum(vl_saldo_acumulado) saldo FROM glue_catalog.gold.saldo_contrato_diario GROUP BY 1 ORDER BY 1"
make sql Q="SELECT regra, sum(linhas_reprovadas) reprovadas FROM glue_catalog.silver.dq_metricas GROUP BY 1 ORDER BY 1"
make sql Q="SHOW TBLPROPERTIES glue_catalog.gold.saldo_contrato_diario ('format-version')"
```

Um dia de cada vez, reprocessamento e bloqueios:

```
make silver DIA=2026-08-22 LIMITE=0.01       # bloqueia: quarentena de 7,9% contra limite de 1%; o dia continua fechado
make dia DIA=2026-08-21                      # reprocessa o dia 21 (bronze, silver e gold, cada uma com o seu portão)
make gold DIA=2026-08-22                     # bloqueia: a silver do dia 22 foi invalidada pelo reprocesso do 21
make dia DIA=2026-08-22                      # refaz o dia 22
make qualidade CAMADA=gold DIA=2026-08-22    # reavalia à mão o portão de uma camada, sem regravá-la
make clean                                   # apaga as tabelas locais
```

Fora da AWS não existe o Glue Data Quality: na demonstração local, as mesmas regras DQDL que o Terraform registra no serviço são avaliadas por um avaliador pequeno do próprio pacote (`dqdl.py`), só para a demonstração e para testar as regras. Na AWS, quem avalia é o serviço.

Reprocessar um dia invalida esse dia e os seguintes, que precisam ser refeitos em ordem; o roteiro completo de demonstração dos bloqueios está em `docs/runbook.md`.

Outros alvos: `make lint`, `make tf-validate` e `make tf-test` (Terraform: validação e testes só de plano, sem conta), `make dag-test` (DAG do Airflow 3.3.1, a versão mais recente do Amazon MWAA), `make airflow-local` (Airflow em Docker, na mesma versão, com a mesma DAG; as tarefas disparam os jobs na AWS e precisam de um perfil com credenciais).

**Criar o ambiente numa conta AWS, com um comando:** `make ambiente-plano AMBIENTE=hml PERFIL=<perfil> EMAIL=<e-mail>` mostra o que seria criado, sem alterar nada, e `make ambiente ...` cria a base da conta e o pipeline com o login da AWS da máquina. O comando descobre a conta, o repositório e o que já existe nela; o que ele pede, o que fica para fazer à mão e o passo a passo completo estão em [`infra/bootstrap/README.md`](infra/bootstrap/README.md).

## Desenhos da arquitetura

O resumo em camadas abre este documento. Os outros quatro desenhos estão abaixo; a fonte editável de todos é [`docs/architecture.drawio`](docs/architecture.drawio), e o texto que os explica é o [`docs/architecture.md`](docs/architecture.md).

**Arquitetura na AWS, com todos os recursos**

![Arquitetura na AWS](docs/img/architecture-aws.png)

**Camadas e tabelas:** o que cada camada guarda, quem grava cada tabela e para onde vai o que é rejeitado

![Camadas e tabelas](docs/img/layers-and-tables.png)

**Esteira e ambientes:** do commit ao deploy em homologação e em produção

![Esteira e ambientes](docs/img/pipeline-and-environments.png)

**O que o desafio pede e onde cada item foi implementado** (o texto, linha a linha, está em [`docs/requirements.md`](docs/requirements.md))

![Entregas do desafio e onde cada uma foi implementada](docs/img/requirements-map.png)

**Um desenho por serviço**, no documento de cada um: [Airflow](docs/services/airflow-mwaa.md), [Step Functions](docs/services/step-functions.md), [Lake Formation](docs/services/lake-formation.md) e [Redshift](docs/services/consumo-redshift-athena.md).

## Estrutura

```
jobs/                  pontos de entrada dos jobs Glue: bronze_job.py, silver_job.py, gold_job.py (cada um termina no portão de
                       qualidade da sua camada) e quality_job.py (reavaliação avulsa de uma camada)
src/saldo_contrato/    biblioteca com a lógica, enviada ao Glue como pacote e importada pelos jobs
  bronze.py              leitura do arquivo, validação estrutural e linhas rejeitadas
  silver.py              válidos, quarentena e métricas
  gold.py                convenção de sinal e agregações
  quality_rules.py       regras de qualidade aplicadas na silver (o que vai para a quarentena)
  quality_gate.py        portão de qualidade: avaliação pelo AWS Glue Data Quality e registro da aprovação
  published_ids.py       unicidade global de id_transacao pela tabela de ids em baldes
  lineage.py             linhagem declarada pelo job no Glue Data Catalog (PostLineageEvent)
  dqdl.py                avaliador local das mesmas regras (demonstração e testes)
  rules/                 regras de cada camada em DQDL: bronze.dqdl, silver.dqdl, gold.dqdl; gold_alerta.dqdl (só avisam)
  control.py             etapas concluídas por dia: ordem, portões de qualidade e fechamento
  data_dictionary.py     descrição de cada tabela e coluna, gravada no catálogo
  iceberg_io.py          criação de tabela V3 e escrita idempotente por dia
  schemas.py             contrato de dados
  config.py              sessão Spark e catálogo (local x AWS)
  params.py              argumentos dos jobs
  logging_utils.py       log estruturado em JSON
tests/                 unit/ e integration/ (jobs de ponta a ponta)
dags/                  DAG do Airflow (a que rodaria no MWAA; aqui, num Airflow local em Docker)
infra/pipeline/        Terraform do pipeline, aplicado pela esteira: storage, IAM, jobs, observability,
                       orchestration, governance, security, monitoring; valores em envs/hml e envs/prd
infra/bootstrap/       Terraform aplicado uma vez por conta, à mão: estado, OIDC do GitHub, role de deploy
                       e seu limite de permissões, administração do Lake Formation, orçamento
infra/cost-guardrail/    Terraform aplicado uma vez na conta de gerenciamento, à mão: freio de gasto
                       (o orçamento de cada conta aplica uma SCP que nega gasto novo ao atingir o limite)
scripts/               ferramentas de apoio (não rodam no Glue): smoke.py, sql.py, validate_dag.py
scripts/aws/           conferência manual em homologação: validate_hml.py, split_sample.py, sample_reference.json
scripts/generate_synthetic_data.py   gera lançamentos fictícios em volume (320 agências, 80 milhões de contas)
docker-compose.yml     todos os contêineres do projeto no grupo ciet-aws-de-senior: glue, terraform, dag-test e airflow
docker/                imagem local (Spark e Iceberg do Glue 6.1) e a pasta de credenciais vazia do Airflow local
                       (imagem própria: a AWS publica imagem oficial do Glue até a 6.0, com Spark 4.1.1 e
                       Python 3.13; a do 6.1, com Spark 4.1.3 e Python 3.14, ainda não existe)
.github/workflows/     ci.yml (lint, testes, Terraform, DAG, segurança) e deploy.yml (branch hml -> homologação; branch main -> produção)
docs/                  architecture.md, quarantine.md, runbook.md, observability.md, requirements.md (cada linha do enunciado, onde está e por que atende), architecture.drawio (nove páginas) e img/
CONTRIBUTING.md        como uma mudança vai do computador de quem desenvolve até produção
```

Pastas e arquivos têm nomes em inglês; o conteúdo (nomes de domínio, comentários, mensagens e documentos) está em português. O job de reavaliação de qualidade se chama `qualidade` nos recursos da AWS e nos logs, e o arquivo dele é `jobs/quality_job.py`.

## Resultado na amostra (199.998 linhas, 3 dias)

| Camada | Resultado |
|---|---|
| Bronze | 199.998 linhas, 66.666 por dia, idênticas ao CSV; nenhuma linha rejeitada por estrutura |
| Silver | 183.952 lançamentos válidos, todos com `id_transacao` distinto |
| Quarentena | 16.046 (8,02%): 2.411 campo ausente; 3.989 valor ≤ 0; 3.257 data futura; 3.309 COSIF fora do domínio; 3.080 duplicatas |
| Gold | Saldo por contrato (95.200 contratos ao fim do dia 22), por conta (46.287), classificação COSIF (48 linhas por dia) e reconciliação (46 agências por dia) |
| Conferência | Em cada dia, bronze = silver + quarentena, e o movimento da silver bate com as quatro tabelas gold |
| Portões de qualidade | Em cada dia, todas as regras DQDL aprovadas: 6 na bronze, 15 na silver, 12 na gold; os três dias fechados |

## Decisões principais

Arquitetura, escala e custo em [`docs/architecture.md`](docs/architecture.md); quarentena e bloqueios em [`docs/quarantine.md`](docs/quarantine.md); operação em [`docs/runbook.md`](docs/runbook.md).

- **PySpark, não Scala.** O código usa só a API DataFrame e funções nativas do Spark, que viram o mesmo plano de execução na JVM nas duas linguagens: sem UDF, o Scala não traria ganho de desempenho. O PySpark tem teste simples (pytest, com as funções de regra puras) e é o que a maioria das equipes de dados mantém. Seria Scala se houvesse lógica pesada linha a linha que exigisse UDF, ou necessidade de tipagem em tempo de compilação com Datasets.
- **Partição por dia (`dt_processamento`; `dt_referencia` na gold).** O dia é a unidade de carga, de reprocesso e de consulta: a carga acrescenta uma partição, o reprocesso troca essa partição num commit, e toda leitura filtra o dia (poda de partição). Com cerca de 11 GB por dia em produção, os arquivos ficam de tamanho saudável; particionar também por agência ou por contrato criaria milhares de arquivos pequenos por dia. Balde por chave só existe onde há cruzamento por chave contra o histórico: a tabela de ids da unicidade global.
- **Orquestração por Step Functions e Airflow, não Glue Workflows.** O Airflow (Amazon MWAA) é o orquestrador de referência do desenho e o que faz sentido numa plataforma com muitos pipelines; para três jobs, o custo fixo de um ambiente MWAA não se paga, então a DAG roda num Airflow local e a conta tem uma máquina de estados do Step Functions com a mesma sequência, que cobra por transição e trata falha e nova tentativa estado a estado. Os Workflows do Glue só encadeiam recursos do próprio Glue (jobs, crawlers e gatilhos) e deixariam de fora o que vier depois, como um passo de outro serviço.

- **Bronze em texto, exatamente como veio**, já em tabela Iceberg (histórico e time travel desde a ingestão); tipos do contrato na silver: a linha inválida chega à quarentena com o valor original.
- **Quarentena em cada camada.** Bronze: cabeçalho fora do contrato bloqueia o arquivo; a linha com número de colunas diferente de 12 vai inteira para `bronze.lancamento_rejeitado`, e o dia só é bloqueado se elas passarem de um limite (15%). Silver: valor inválido vai para `silver.lancamento_quarentena` com todos os motivos, inclusive data de processamento vazia ou inválida. Gold: não há linha a rejeitar; se a avaliação reprova, o dia não fecha.
- **Duplicata mantém a primeira ocorrência**, conferida contra todo o histórico (unicidade global, sem janela de dias). Os ids publicados ficam numa tabela só deles, dividida em baldes pelo id, e o cruzamento com os ids do dia não embaralha o histórico. A escolha é determinística: dia anterior vence; no mesmo dia, o lançamento mais antigo; em empate de horário, a ordem dos campos da linha. Não depende de como o Spark divide os dados, e há teste para isso.
- **Sinal do saldo:** crédito e juros somam; débito, tarifa e IOF subtraem; estorno inverte.
- **Idempotência:** cada job substitui o dia inteiro num commit.
- **Ordem e atomicidade entre tabelas:** tabela de controle com a etapa concluída por dia, gravada por último; fora de ordem ou sobre etapa incompleta, o job bloqueia.
- **Qualidade em todas as camadas, pelo AWS Glue Data Quality:** no fim do job de cada camada, o próprio job avalia o dia que gravou com as regras DQDL da camada (transform do Glue Data Quality, no mesmo cluster) e só registra o portão no controle se todas passarem. A silver exige o portão da bronze; a gold exige o da silver; **o dia só fecha com o portão da gold**. O portão está na tabela de controle, não só no orquestrador: disparar um job à mão não passa por cima dele. Regra reprovada gera alerta. A separação entre válidos e quarentena continua no job da silver (PySpark), igual no Docker e no Glue.
- **Alertas e anomalias:** duas regras de alerta sobre contratos por conta (contas acima de Q3 + 1,5 × intervalo interquartil, e média fora da faixa de 3 a 5 do enunciado) avisam sem bloquear o dia; a detecção de anomalias do Glue Data Quality acompanha as estatísticas de cada camada.
- **Linhagem:** no Glue 6.1 cada job envia ao Glue Data Catalog o que leu e o que escreveu, por tabela e por coluna (`scripts/aws/show_lineage.py` mostra o caminho); além disso, toda linha carrega a execução e o arquivo de origem.
- **Observabilidade:** painel e alarmes no CloudWatch, avisos pelo EventBridge e SNS, execuções dos jobs na tabela de sistema `job_runs` do Glue. O que ver e onde: `docs/observability.md`.
- **Consumo:** por SQL no Amazon Redshift Serverless (gold e controle, com travas de custo; criado em homologação) e pelo notebook Spark do Glue (`notebooks/consumption.ipynb`), que traz o extrato consolidado e o analítico de um contrato. Os dois são só de leitura e só sobre dias fechados. O notebook ainda não foi executado na AWS; as consultas dos extratos foram conferidas no Spark local.
- **Governança:** Lake Formation em modo híbrido: os jobs seguem com acesso por IAM (uma role por job, só com os buckets das camadas que usa: no S3, cada camada tem o seu bucket) e quem consome o dado entra por etiquetas (camada, domínio, classificação), com as colunas que identificam o cliente restritas. Descrição de cada tabela e coluna no catálogo.
- **Segurança:** criptografia com chave própria, só TLS, OIDC sem chave de acesso, limite de permissões nas roles que a esteira cria, análise estática e busca de segredos no CI. Macie, trilha de auditoria do CloudTrail e GuardDuty estão no Terraform, desligados por variável por causa do custo.
- **Orquestração:** uma DAG do Airflow, pensada para o MWAA, que aqui roda num Airflow local em Docker; e, implantada pelo Terraform, uma máquina de estados do Step Functions com a mesma sequência de três jobs, disparada à mão. Sem agendamento em nenhuma das duas.
- **Homologação e produção:** uma conta AWS para cada, o mesmo Terraform com valores por ambiente, e uma esteira com uma branch por ambiente: o merge na branch `hml` implanta em homologação; o merge na `main` implanta em produção, e só passa se o conteúdo for idêntico ao que já está implantado em homologação. A esteira entrega código e infraestrutura e não executa o pipeline de dados: rodar os jobs com dados é ação de quem opera o ambiente. Detalhes em `docs/architecture.md`.

## Inconsistências do enunciado e premissas adotadas

| Ponto | Premissa |
|---|---|
| SLA "< 1 hora (22h → 02h)": a janela tem 4 horas | Meta de execução de 1 hora; janela dura até 02:00; fechamento às 06:00 |
| Contrato lista tipos sob "Bronze", mas os dados chegam como texto | Bronze em texto; tipos na silver |
| "Formato de origem Parquet particionado", mas o arquivo é um CSV único | A bronze lê os dois formatos (`--formato_origem`); o CSV da amostra vai para o landing e a bronze já é Iceberg particionado |
| `dt_lancamento` (com hora) ≤ `dt_processamento` (sem hora) | Compara as datas |
| "Saldo de conta corrente", com seis tipos de contrato | Todos os tipos entram |
| Sinal dos lançamentos e saldo inicial não definidos | Ver decisões; saldo inicial zero |
| "Débitos vs. créditos por agência" sem definição | Pelo efeito no saldo |
| Ids repetidos com conteúdo diferente | Mantém a primeira ocorrência |
| `id_conta` vazio é dedutível do `id_contrato` | Não reparar: vai para a quarentena |
| `tipo_contrato_associado` do COSIF só coincide com o tipo em ~17% das linhas | Indicador informativo, não regra |
| Iceberg V3 e Athena | O motor atual do Athena não lê V3; o Athena com DuckDB lê, mas está em prévia e fora de São Paulo. Consumo por Spark ou Redshift |

## Limitações

- **Executado na AWS só em homologação e com dados fictícios.** Produção tem só a infraestrutura, implantada pela esteira, e nunca rodou um job. As medições vão até 32 milhões de linhas num dia; o volume do enunciado (300 milhões por dia) não foi executado, e o custo e o dimensionamento de produção são estimados a partir delas (`docs/architecture.md`, seção 7). Ainda não exercitados na conta: o notebook de consumo, o perfil de leitura de auditoria e o otimizador de tabelas; as estatísticas de coluna foram geradas para uma tabela da gold.
- **O avaliador local de regras não é o Glue Data Quality:** cobre só os tipos de regra usados nos arquivos e pode divergir do serviço em casos de borda. Serve à demonstração e aos testes das regras.
- **A avaliação de qualidade olha só o dia processado**, para o tempo dela não crescer com o histórico. A unicidade contra os dias anteriores é garantida pelo job da silver. Uma regra reprovada faz o job da camada rodar duas vezes antes de a falha ser definitiva (os jobs têm uma nova tentativa no Glue).
- **Governança em duas etapas:** a restrição das colunas pessoais e a manutenção automática das tabelas só entram depois que os jobs criam as tabelas (variável `tabelas_criadas`). Consumir pelo Lake Formation exige um motor que leia Iceberg V3.
- **Homologação usa dados fictícios, não o dado de produção.** A leitura de produção por homologação sem cópia (catálogo secundário, somente leitura) é desenho, não código.
- **O fechamento é convenção para o consumidor:** nada obriga a consultar a tabela de controle.
- **Sem trava entre execuções simultâneas:** a serialização é do orquestrador.
- **Reprocessar um dia obriga a refazer os seguintes**, em ordem.
- **A tabela de ids da unicidade global rodou em homologação com poucos dias de histórico.** O ganho dela aparece com vários dias de volume alto, o que não foi medido; o número de baldes de produção é estimativa.
- **Métricas extraídas do log podem perder pontos:** quando duas linhas de log chegam juntas ao CloudWatch, o filtro de métrica não as conta (`docs/observability.md`). Os alertas de falha não dependem disso.
- **Linha com data válida de outro dia** não é gravada pelo processamento do dia; com landing por dia, ela aparece só numa contagem do log (ver `docs/quarantine.md`).
- **Origem Parquet:** validada pela presença das 12 colunas; um TIMESTAMP gravado como instante é lido no fuso de Brasília.
- **Leitor de CSV:** linha em branco é ignorada sem contagem; aspa solta na última coluna é absorvida; o cabeçalho é comparado sem diferenciar maiúsculas, aceita arquivo compactado (`.gz`) e marca de ordem de bytes (BOM). A conferência de cabeçalho só pula o arquivo que o Spark não lê por causa do nome (o que começa com `.` ou com `_` sem `=`, como `_SUCCESS`); ela confere a mais, nunca a menos: um arquivo vazio, ou um arquivo dentro de pasta que o Spark ignora, bloqueia o dia se não tiver o cabeçalho do contrato.
- **Linha rejeitada na bronze não entra no saldo do dia.** Abaixo do limite o dia segue, e um alarme avisa de qualquer linha rejeitada; o valor do limite (15%) repete o da silver e deve ser calibrado com o dono do dado.
- **Domínio COSIF sem vigência:** reprocessar um dia antigo usa o domínio atual.
- **Retenção de 5 + 10 anos:** as tabelas (o dado quente) não expiram; o arquivo de origem esfria sozinho quando não é lido e é apagado aos 15 anos; a camada fria das próprias tabelas Iceberg é só desenho (`docs/architecture.md`, seção 8).
- BI, MWAA e glossário de negócio (SageMaker Catalog) estão só no desenho. O Redshift Serverless de consumo está criado em homologação, com travas de custo, e lê a gold e o controle; em produção ainda não existe.

## Próximos passos

Um dia fechado em produção; teste de carga no volume do enunciado; métricas publicadas direto no CloudWatch; avaliação de qualidade por database; branch de auditoria e visões de dias fechados; domínio COSIF com vigência; workers Graviton. Lista completa em `docs/architecture.md`.

## Uso de IA

O código e a documentação foram desenvolvidos com Claude Code, por fases. Em cada fase, agentes independentes (testes, revisão de código, conferência dos números com um cálculo à parte em Python puro, aderência ao enunciado, revisão de Spark) verificaram o resultado sem acesso às conclusões de quem desenvolveu.

O que a IA errou e essa verificação pegou:

- Comparava `dt_lancamento` (com hora) com `dt_processamento` como se fossem do mesmo tipo: reprovaria 196.622 linhas válidas.
- Selecionava o dia da bronze convertendo o texto para data: aceitava `2026-08-20 lixo` e `2026-08`, e apagava o original.
- Descartava em silêncio linha sem data válida, com o job em sucesso.
- Deixava a gold fechar dias processados fora de ordem: 9 ids repetidos e saldo errado, sem nenhum erro. Virou o controle de etapas.
- Deixava a gold fechar um dia sobre uma silver que tinha caído no meio.
- Pôs cache na bronze, onde só gastava memória, e gravava a tabela lida pelo cache antes das outras, invalidando-o.
- Propôs timeouts que, com retry, estouravam a janela de 4 horas, e não tinha percebido que o operador padrão do Airflow não acompanha a nova tentativa feita pelo Glue (resolvido com um operador próprio).
- Assumiu que o Athena consultaria as tabelas; ele não lê Iceberg V3.
- Ligou na sessão inteira do Spark uma configuração que só servia ao cruzamento da tabela de ids: cada partição de dia passou a ser lida por uma tarefa só, e o dia de 32 milhões de linhas custou o dobro. Só a medição na AWS mostrou.
- Deu a linhagem como conferida olhando só a existência dos nós no catálogo; os eventos estavam sendo negados por uma permissão.
- Decidia a carga inicial da tabela de ids pela existência da tabela: se o job caísse entre criar a tabela e carregar o histórico, a nova tentativa do Glue pulava a carga em silêncio e ids repetidos entre dias passariam. Dois revisores independentes acharam pela leitura; hoje a carga é decidida pelo conteúdo, com teste.
- Descreveu nos documentos as regras de alerta na amostra com números do arquivo bruto (média de 2,13 contratos por conta), quando a regra avalia a tabela por dia (1,38, 1,72 e 2,06); o cálculo independente da revisão mostrou.
- No Redshift de consumo: criou o namespace sem a chave do domínio (a análise estática barrou), configurou dois limites de uso com desligamento (o serviço aceita um) e apostou numa regra de linhas lidas que não interrompe a leitura do lake (a prova mostrou).
- Pôs o portão de qualidade só no orquestrador: quem disparasse a gold à mão passava por cima. Foi para a tabela de controle.
- Escreveu a regra de data futura das regras DQDL com conversão para data, que dependia do fuso de quem avalia: num avaliador em UTC, reprovaria lançamentos válidos da noite.

As regras de negócio (duplicata, sinal, o que bloqueia) foram decididas por mim; a IA propôs opções.

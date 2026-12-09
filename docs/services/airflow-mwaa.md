# Apache Airflow e Amazon MWAA

## Responsabilidade neste projeto

A DAG `fin_saldo_contrato_diario` é a orquestração de referência do fechamento: bronze, silver e gold em sequência, um dia por execução. Ela só orquestra: dispara os jobs Glue e espera cada um terminar. Regra de negócio, quarentena, portão de qualidade e idempotência ficam nos jobs; os alertas ficam no EventBridge e no CloudWatch.

A DAG foi escrita para o Amazon MWAA, mas o ambiente MWAA **não é provisionado**: ele tem custo fixo mensal, ligado 24 horas, e este projeto não tem nada ligado o tempo todo. No lugar, a mesma DAG roda num Airflow local em Docker, na versão 3.3.1 (a mais recente do Apache Airflow e do MWAA). O Airflow roda na máquina; os jobs e a avaliação de qualidade rodam na AWS, na conta do perfil informado.

Dentro da conta, quem faz a mesma sequência sem depender de uma máquina ligada é o Step Functions: ver [step-functions.md](step-functions.md).

![Serviço - Airflow: a DAG do fechamento diário](../img/services/airflow.png)

Fonte editável: [`../architecture.drawio`](../architecture.drawio), página "Serviço - Airflow".

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| DAG `fin_saldo_contrato_diario` | `dags/fin_saldo_contrato_diario.py` | Três tarefas: `ingerir_bronze >> validar_silver >> consolidar_gold`. O id diz o que a tarefa faz (verbo e camada); o job do Glue que cada uma chama continua com o nome da camada |
| Ativo `saldo_contrato_dia_fechado` (Asset, Airflow 3) | `dags/fin_saldo_contrato_diario.py` (`DIA_FECHADO`) | A tarefa `consolidar_gold` o atualiza quando termina bem. Outra DAG pode ser agendada por ele (`schedule=[DIA_FECHADO]`) e rodar quando o dia fecha, em vez de por horário. Nenhuma DAG deste repositório o consome ainda |
| Serviço `airflow` do Compose | `docker-compose.yml` | Imagem `apache/airflow:3.3.1-python3.12`, comando `standalone` (banco, agendador e interface num contêiner), porta `127.0.0.1:8089` |
| Alvos `airflow-local`, `airflow-local-senha`, `airflow-local-parar` | `Makefile` | Subir, ver a senha do usuário `admin`, derrubar |
| Serviço `dag-test` e alvo `make dag-test` | `docker-compose.yml`, `scripts/validate_dag.py` | Valida a DAG na imagem do Airflow, sem subir o Airflow: importação, ordem das tarefas e parâmetros. Roda no CI |
| Pasta de credenciais vazia | `docker/airflow/sem-credenciais` | Sem `~/.aws` na máquina, o Airflow sobe e carrega a DAG, mas as tarefas falham por falta de credencial |

O que a DAG usa de recurso do Airflow:

| Recurso do Airflow | Como é usado |
|---|---|
| Operador próprio `GlueJobComNovaTentativa` (herda de `GlueJobOperator`, do provedor Amazon) | O operador padrão acompanha só a execução que ele iniciou. Quando ela falha, o Glue cria outra execução (`max_retries = 1`), com `PreviousRunId` apontando para a primeira. O operador procura essa execução (até 8 consultas de 15 segundos) e espera por ela. Sem isso, a tarefa falharia enquanto o Glue ainda repete |
| `wait_for_completion=True`, `deferrable=False` | A tarefa espera o job. Não é adiada: adiada, não passaria pelo acompanhamento da nova tentativa |
| `stop_job_run_on_kill=True` | Tarefa interrompida também interrompe o job no Glue |
| `execution_timeout` por tarefa | 55, 85 e 55 minutos: duas tentativas do job (limites de 25, 40 e 25 minutos) com folga. Pior caso: 195 minutos, dentro da janela de 240 |
| Parâmetro do disparo (`dag_run.conf`) | `{"dt_processamento": "AAAA-MM-DD"}`. Sem ele, vale o dia da execução no horário de Brasília (data lógica ou, num disparo manual sem ela, o momento do disparo) |
| `script_args` com modelo Jinja e filtro próprio (`user_defined_filters`) | Passa `--dt_processamento` ao job; o filtro `dia_em_brasilia` converte o instante para o dia em Brasília. Os demais argumentos estão na definição do job |
| `schedule` | Vem da variável de ambiente `SALDO_AGENDAMENTO`. Sem ela, não há agendamento (é o caso do Airflow local). Num MWAA de produção seria `0 22 * * *` |
| `catchup=False` | Dias passados são reprocessados de propósito, não por acúmulo |
| `max_active_runs=1` | Um dia de cada vez |
| `dagrun_timeout` de 4 horas | Janela das 22:00 às 02:00; depois disso a execução é dada como falha |
| `retries=0` | Quem repete é o job Glue. Repetir nos dois lugares daria quatro tentativas e estouraria a janela |
| Sem `depends_on_past` | Ele prenderia o reprocessamento manual depois de uma falha. A ordem entre os dias é imposta pelos jobs |
| Fuso (`pendulum`, `America/Sao_Paulo`) | `start_date` em 2026-08-20 no fuso de Brasília |
| `tags` e `owner` | `financas`, `contabilidade`, `saldo-contrato`; dono `squad-contabil` |

A variável de ambiente `SALDO_AMBIENTE_AWS` é obrigatória: com ela a DAG monta os nomes dos jobs (`saldo-contrato-<ambiente>-<camada>`). Sem ela, a DAG falha na importação, em vez de chamar os jobs de outro ambiente.

Diferenças entre o Airflow local e um MWAA: aqui a credencial é a do perfil da máquina (lá, a role de execução do ambiente), o executor é sequencial e o banco é SQLite. A imagem não é a do MWAA.

### O que é do Airflow 3 nesta DAG

| Recurso do Airflow 3 | Como aparece aqui | Situação |
|---|---|---|
| Task SDK (`airflow.sdk`) | A DAG e o ativo são definidos pela interface nova, separada do agendador | Em uso; validado por `make dag-test` na imagem 3.3.1 |
| Execução manual sem data lógica | Um disparo manual pode não ter `logical_date`; a DAG usa o dia informado ou, sem ele, o momento do disparo no horário de Brasília | Em uso; coberto por `scripts/validate_dag.py` |
| Ativos (Assets) | `consolidar_gold` atualiza o ativo `saldo_contrato_dia_fechado`; a interface mostra quem produz e quem consome | Declarado e validado na importação; o evento do ativo ainda não foi observado numa execução, e não há DAG consumidora |
| Versão da DAG | O Airflow 3 guarda a versão da DAG usada em cada execução; aparece na interface | Do próprio Airflow; não exige código |
| Agendamento por evento | A DAG começar quando o arquivo chega ao landing (fila do Amazon SQS observada pelo Airflow) | Não usado: exigiria a fila e a notificação do bucket. Evolução |

Sobre os ids: trocar o id de uma tarefa faz o Airflow tratá-la como tarefa nova, e o histórico das execuções antigas deixa de aparecer nela. Por isso o nome é escolhido antes de a DAG ter histórico em produção.

## Como ver e operar

Subir o Airflow local, apontando para um ambiente:

```bash
make airflow-local AMBIENTE=<ambiente> PERFIL=<perfil>   # interface em http://localhost:8089
make airflow-local-senha                                  # senha do usuário admin
make airflow-local-parar                                  # derruba o contêiner e o volume
```

A porta é 8089 de propósito: a 8080 é a padrão do Airflow e costuma estar ocupada por outro projeto. Para trocar: `PORTA=<outra>`. A interface só atende nesta máquina.

A DAG nasce pausada e sem agendamento: nada roda sozinho. Na interface, despausar e disparar com a configuração:

```json
{"dt_processamento": "AAAA-MM-DD"}
```

Informe sempre o dia: um disparo manual sem ele processa o dia do próprio disparo, no horário de Brasília. Para reprocessar, um dia por vez, em ordem.

As credenciais vêm de `~/.aws`, montada só para leitura. Um login por SSO que expire tem de ser renovado fora do contêiner.

Validar a DAG sem subir o Airflow: `make dag-test`.

Para acompanhar os jobs que a DAG dispara: [glue-jobs.md](glue-jobs.md).

## Situação

| Item | Situação |
|---|---|
| DAG | Escrita e validada na imagem do Airflow 3.3.1 (`make dag-test`, localmente e no CI) |
| Operador que acompanha a nova tentativa | O caminho sem nova tentativa rodou na AWS (acima); o acompanhamento de uma nova tentativa do Glue foi testado só com um Glue simulado |
| Airflow local disparando os jobs na AWS | **Exercitado em homologação em 2026-12-09:** a DAG, disparada com `{"dt_processamento": "2026-12-11"}` (200 mil linhas fictícias, CSV), rodou as três tarefas em sequência e fechou o dia em 14 min 28 s. bronze 121 s / 262 DPU-s; silver 159 s / 322; gold 525 s / 1.663; total 2.247 DPU-s. Nenhum job precisou de nova tentativa. O dia foi conferido no Redshift de consumo: 27.848.079 contratos, igual ao log do job da gold. As demais execuções medidas foram pelo Step Functions |
| Agendamento (`SALDO_AGENDAMENTO`) | Não definido em nenhum ambiente. O comportamento ao despausar uma DAG agendada no Airflow 3 não foi exercitado |
| Ambiente Amazon MWAA | **Não provisionado** em nenhuma conta. Não há Terraform de MWAA no repositório |
| Produção | Nenhuma execução |

## O que mais o serviço oferece e não usamos

### O que mais o Airflow oferece e poderíamos usar (não implementado)

Nenhum item abaixo está implementado na DAG.

- **Sensor de chegada de arquivo no S3** (por exemplo, `S3KeySensor`, do provedor Amazon): esperaria a pasta do dia no landing antes de disparar a bronze. Hoje, sem o arquivo, a bronze falha com "origem não encontrada".
- **Assets (antes, datasets):** agendar por dado em vez de por horário. O fechamento da gold poderia publicar um asset que dispara as DAGs de quem consome.
- **Deadline alerts:** avisar quando a execução não termina até um prazo (a meta de 1 hora ou o limite das 02:00), sem esperar o `dagrun_timeout`.
- **Pools:** limitar quantas tarefas de Glue rodam ao mesmo tempo quando houver mais pipelines no mesmo Airflow.
- **Backfill pela interface:** reprocessar um intervalo de dias em ordem, em vez de um disparo manual por dia.
- **Callbacks de notificação** (`on_failure_callback`, notificadores): aviso da falha com o contexto da DAG. Hoje os avisos saem do EventBridge e valem para qualquer orquestrador.
- **Task groups:** agrupar por camada se cada uma ganhar mais passos (sensor, job, conferência).
- **Operadores adiáveis (deferrable):** liberariam o worker durante a espera. Ficou desligado por causa do acompanhamento da nova tentativa.

### Amazon MWAA (não provisionado)

- **Ambiente gerenciado:** agendador, workers e banco mantidos pela AWS, com a role de execução no lugar do perfil. Listado como evolução, no lugar do Airflow local.
- **Script de inicialização do ambiente:** onde `SALDO_AMBIENTE_AWS` e `SALDO_AGENDAMENTO` seriam definidas.
- **Imagens locais do MWAA (`aws-mwaa-docker-images`):** ambiente local idêntico ao do serviço; o projeto usa a imagem oficial do Apache Airflow.

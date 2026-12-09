# AWS Step Functions

## Responsabilidade neste projeto

Uma máquina de estados fecha um dia dentro da conta: roda os jobs bronze, silver e gold em sequência e espera cada um terminar. É a orquestração que existe na AWS; não há agendamento, a execução é disparada à mão com o dia na entrada.

Ela só dispara jobs. A regra de negócio, a quarentena, o portão de qualidade e a ordem entre os dias ficam nos jobs e na tabela de controle.

Existe junto do Airflow porque o ambiente Amazon MWAA não é provisionado (custo fixo). A DAG é a orquestração de referência e roda num Airflow local, que depende de uma máquina ligada e de um perfil com credenciais. A máquina de estados faz a mesma sequência sem nada ligado 24 horas e é implantada pelo Terraform junto com o resto. Ver [airflow-mwaa.md](airflow-mwaa.md).

![Serviço - Step Functions: a máquina de estados do fechamento diário](../img/services/step-functions.png)

Fonte editável: [`../architecture.drawio`](../architecture.drawio), página "Serviço - Step Functions".

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Máquina de estados `saldo-contrato-<ambiente>-fechamento-diario` | `infra/pipeline/orchestration.tf` (`aws_sfn_state_machine.fechamento`) | Fechamento de um dia |
| Definição (Amazon States Language) | `infra/pipeline/orchestration.asl.json`, com o prefixo preenchido por `templatefile` | 31 estados, `TimeoutSeconds = 14400` (4 horas, a janela do fechamento) |
| Role `saldo-contrato-<ambiente>-orquestracao` | `infra/pipeline/orchestration.tf` | Só `glue:StartJobRun`, `GetJobRun`, `GetJobRuns` e `BatchStopJobRun` nos jobs do pipeline. Só o Step Functions desta conta a assume |
| Regra `saldo-contrato-<ambiente>-fechamento-sem-sucesso` | `infra/pipeline/orchestration.tf` | Aviso quando a execução termina em `FAILED`, `TIMED_OUT` ou `ABORTED`: ver [eventbridge-sns.md](eventbridge-sns.md) |
| Gráficos de execuções e de tempo | `infra/pipeline/monitoring.tf` | Ver [cloudwatch.md](cloudwatch.md) |

Os 31 estados: dez por camada (bronze, silver, gold) e o estado final `dia fechado`.

| Estado (por camada) | Tipo | O que faz |
|---|---|---|
| `<camada>` | Task | `glue:startJobRun.sync` com `--dt_processamento`; espera o job terminar. Em sucesso, segue para a camada seguinte |
| `<camada>: execução que falhou` | Pass | Lê da causa da falha a execução que falhou. Se o job nem iniciou (limite de execuções, permissão), a causa não é uma execução, o passo falha e a máquina para |
| `<camada>: nova tentativa do Glue` | Pass | Monta o id da nova tentativa: o da primeira com o sufixo `_attempt_1` |
| `<camada>: esperar a nova tentativa` | Wait | 15 segundos |
| `<camada>: consultar a nova tentativa` | Task | `glue:getJobRun` (integração por SDK) |
| `<camada>: contar a consulta` | Pass | A nova tentativa ainda não apareceu: soma uma consulta |
| `<camada>: ainda esperar?` | Choice | Até 8 consultas de 15 segundos (2 minutos); depois, falha |
| `<camada>: nova tentativa terminou?` | Choice | `SUCCEEDED` com `PreviousRunId` igual à primeira: segue. `STARTING`, `RUNNING`, `WAITING` ou `STOPPING`: aguarda. Outro estado: falha |
| `<camada>: aguardar a nova tentativa` | Wait | 60 segundos, e consulta de novo |
| `<camada> falhou` | Fail | Erro `JobFalhou`; o dia não foi fechado |

O que a máquina faz:

- Roda cada job pela integração que espera o término.
- Se o job falha, acompanha a nova tentativa que o próprio Glue faz (`max_retries = 1`) e só segue se ela der certo.
- Para na primeira camada que não termina bem. Como o portão de qualidade está dentro do job, regra reprovada é falha de job.

O que a máquina não faz:

- Não agenda nada e não é chamada pela esteira.
- Não repete job por conta própria (não há `Retry` nos estados).
- Não tem passo de qualidade à parte e não chama o job de reavaliação.
- Não confere se o arquivo do dia chegou nem a ordem entre os dias: quem bloqueia são os jobs.
- Não processa vários dias: uma execução, um dia.
- Não grava histórico de execução no CloudWatch Logs nem rastreia com o X-Ray (a análise estática aponta as duas ausências como exceções conhecidas).

## Como ver e operar

Disparar o fechamento de um dia:

```bash
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:sa-east-1:<conta>:stateMachine:saldo-contrato-<ambiente>-fechamento-diario \
  --input '{"dt_processamento":"AAAA-MM-DD"}' --profile <perfil>
```

O ARN também é a saída `maquina_de_estados` do Terraform. No console: Step Functions > State machines > a máquina > *Start execution*, com a mesma entrada.

Acompanhar e investigar:

```bash
aws stepfunctions list-executions \
  --state-machine-arn arn:aws:states:sa-east-1:<conta>:stateMachine:saldo-contrato-<ambiente>-fechamento-diario \
  --max-results 10 --profile <perfil>
aws stepfunctions describe-execution --execution-arn <ARN da execução> --profile <perfil>
aws stepfunctions get-execution-history --execution-arn <ARN da execução> --reverse-order --max-results 20 --profile <perfil>
aws stepfunctions stop-execution --execution-arn <ARN da execução> --profile <perfil>
```

O estado em que a execução parou diz a camada. O motivo está no evento `job_falhou` do log do job ([cloudwatch.md](cloudwatch.md)).

Cuidados:

- **Um dia por vez, em ordem.** Para reprocessar, uma execução por dia, do mais antigo ao mais recente.
- **Antes de redisparar,** confira no Glue se o job ou a nova tentativa ainda roda. Abortar a execução ou esgotar o tempo não garante que o job parou. Um disparo novo falha por limite de execuções simultâneas, e a máquina para na hora.
- **Erro de limite de chamadas.** A consulta à nova tentativa não repete em caso de erro da API: a execução falha sem fechar o dia e pode deixar um job rodando. Conferir no Glue e iniciar outra execução do mesmo dia.
- **Limite de tempo.** A execução tem 4 horas. Cada job tem o próprio limite (25, 40 e 25 minutos).

## Situação

| Item | Situação |
|---|---|
| Máquina de estados, role e regra de aviso | Implantadas em homologação e em produção |
| Caminho de sucesso (três jobs, dia fechado) | Executado em homologação, com dados fictícios; a máquina de estados foi usada nas execuções medidas, menos a do dia 2026-12-11, disparada pela DAG no Airflow local. Com o desenho atual: 10 milhões de linhas em 19 min 14 s; 32 milhões em 54 min na primeira execução e, depois da correção de desempenho, com a execução em cerca de 29 min; 200 mil linhas com origem em Parquet, dia fechado. Cinco dias fechados: 2026-12-07 a 2026-12-11 |
| Reprocesso de um dia já fechado | Executado em homologação: a repetição dos 32 milhões refez o dia e chegou aos mesmos números |
| Métricas no painel (execuções por resultado e tempo da execução) | Vistas no painel de homologação em 2026-12-08. São publicadas pelo serviço e não dependem do log dos jobs |
| Ramo da nova tentativa do Glue | Testado localmente, com o Glue simulado e a definição interpretada. **Não há registro desse ramo percorrido na conta** |
| Aviso de fechamento sem sucesso | Regra implantada. **Não há registro de o e-mail ter chegado** |
| Limite de 4 horas | Configurado; nunca atingido |
| Produção | Implantada; nenhuma execução |

A definição é coberta por teste de plano do Terraform, que lê o JSON gerado.

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Agendamento (EventBridge Scheduler ou regra agendada chamando `StartExecution`):** daria a execução diária das 22:00. Sem agendamento em nenhum ambiente nesta entrega.
- **`Retry` nos estados:** repetiria a consulta à nova tentativa em erro de limite de chamadas. Para os jobs, a repetição fica só no Glue, para não multiplicar tentativas.
- **Estado `Map` (inclusive distribuído):** processaria vários dias numa execução. Os dias têm de ser sequenciais; um `Map` com concorrência 1 serviria a reprocessamento.
- **Registro de execução no CloudWatch Logs e rastreamento com X-Ray:** histórico pesquisável e mapa de serviço.
- **Redrive:** retomar a execução do estado que falhou, em vez de recomeçar pela bronze.
- **JSONata e variáveis:** a definição usa JSONPath e funções intrínsecas.
- **Workflows Express:** para execuções curtas e em grande volume; o fechamento leva dezenas de minutos e precisa do tipo padrão.
- **Versões e aliases da máquina de estados:** implantação gradual de uma definição nova.
- **Integração direta com o Glue Data Quality ou com o SNS:** os avisos saem pelo EventBridge e a avaliação é feita pelos jobs.

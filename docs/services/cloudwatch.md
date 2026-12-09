# Amazon CloudWatch

## Responsabilidade neste projeto

O CloudWatch recebe o log dos jobs, transforma campos desse log em métricas, avalia alarmes e mostra o painel do fechamento. O pipeline não mantém tabela nem painel próprio para isso.

Cada job escreve uma linha JSON por evento na saída padrão, que no Glue vai para o CloudWatch Logs. Os filtros de métrica leem esse log; não há código extra rodando na conta.

Os alarmes cobrem o caso em que o job termina com sucesso e mesmo assim algo está errado: volume muito diferente do dia anterior, quarentena alta, linha rejeitada, job perto do limite de tempo. As falhas de execução são avisadas pelo EventBridge: ver [eventbridge-sns.md](eventbridge-sns.md).

## O que está configurado

### Grupos de log

| Recurso | Onde está no código | Para quê |
|---|---|---|
| `/aws-glue/jobs/saldo-contrato-<ambiente>/output` | `infra/pipeline/observability.tf` | Saída padrão dos scripts: o log JSON dos jobs. Retenção de 90 dias, cifrado com a chave do domínio |
| `/aws-glue/jobs/saldo-contrato-<ambiente>/error` | `infra/pipeline/observability.tf` | Logs do Spark e do sistema. Mesma retenção e criptografia |
| Argumento `--custom-logGroup-prefix` | `infra/pipeline/jobs.tf` | Faz os jobs gravarem nesses grupos |
| `/aws-glue/sessions/*` | Permissão em `infra/pipeline/iam.tf` (role de consumo) | Log da sessão interativa do notebook. O grupo não é criado pelo Terraform |

### O que cada job registra

Formato em `src/saldo_contrato/logging_utils.py`. Todo evento tem `ts`, `nivel`, `evento`, `job`, `run_id` e `dt_processamento`. Em erro, o campo `erro` traz o *stack trace*.

| Evento | Quem registra | Campos principais |
|---|---|---|
| `job_iniciado` | Todos | `ambiente`; bronze: `origem`, `tabela`; silver: `limite_quarentena`, `baldes_de_id`; qualidade: `camada`, `motor` |
| `origem_lida` | bronze | Contagens do arquivo e `linhas_de_outros_dias` |
| `ids_ja_publicados` | silver | `ids_do_dia_ja_publicados_antes` |
| `qualidade_avaliada` | silver | `fracao_quarentena`, `variacao_volume` (quando há dia anterior), `linhas_dominio_cosif`, contagem por regra |
| `qualidade_avaliada` | qualidade (reavaliação) | `camada`, `regras`, `regras_reprovadas` |
| `dia_anterior` | gold | `dt_anterior`, `carga_inicial` |
| `totais_de_controle` | gold | `movimento_silver`, `lancamentos_silver`, `saldo_anterior`, `saldo_do_dia`, `divergentes` |
| `escritas_concluidas` | bronze, silver, gold | `duracao_s` até o fim das escritas. O tempo daqui até `portao_de_qualidade` é o custo do portão |
| `portao_de_qualidade` | bronze, silver, gold | `camada`, `regras`, `regras_reprovadas` |
| `alerta_de_qualidade` | gold, qualidade | `camada`, `regra`, `detalhe` de cada regra de alerta reprovada |
| `dia_fechado` | gold (e qualidade, ao reavaliar a gold) | Alimenta a métrica de fechamento |
| `linhagem_publicada` / `linhagem_nao_publicada` | bronze, silver, gold | `origens`, `destinos` / `motivo` (nível de aviso) |
| `job_concluido` | Todos | `duracao_s`; bronze: `linhas_gravadas`, `linhas_rejeitadas`, `versao_iceberg`; silver: `linhas_silver`, `linhas_quarentena`; gold: `contratos`, `contas`, `agencias`; `regras_de_qualidade` |
| `job_falhou` | Todos | `motivo` (até 500 caracteres), `duracao_s` |

### Filtros de métrica (namespace `SaldoContrato/<ambiente>`)

Todos sobre o grupo `output`.

| Filtro | Métrica | De onde vem | Arquivo |
|---|---|---|---|
| `saldo-contrato-<ambiente>-dia-fechado` | `DiaFechado` (valor 1) | Evento `dia_fechado` | `observability.tf` |
| `...-fracao-quarentena` | `FracaoQuarentena` | `qualidade_avaliada` da silver, campo `fracao_quarentena` | `observability.tf` |
| `...-linhas-rejeitadas` | `LinhasRejeitadasBronze` | `job_concluido` da bronze, campo `linhas_rejeitadas` | `observability.tf` |
| `...-linhasbronze` | `LinhasBronze` | `job_concluido` da bronze, `linhas_gravadas` | `monitoring_execution.tf` |
| `...-linhassilver` | `LinhasSilver` | `job_concluido` da silver, `linhas_silver` | `monitoring_execution.tf` |
| `...-contratosgold` | `ContratosGold` | `job_concluido` da gold, `contratos` | `monitoring_execution.tf` |
| `...-variacaovolume` | `VariacaoVolume` | `qualidade_avaliada` da silver, `variacao_volume` | `monitoring_execution.tf` |
| `...-duracao-do-job` | `DuracaoDoJob` (segundos, dimensão `Job`) | `job_concluido`, `duracao_s` | `monitoring_execution.tf` |

### Outras métricas usadas (publicadas pelos serviços)

| Namespace | Métricas | Origem |
|---|---|---|
| `Glue` | `glue.succeed.ALL`, `glue.error.ALL`, `glue.driver.aggregate.elapsedTime` | Jobs, com `--enable-metrics` e `--enable-observability-metrics` |
| `AWS/States` | `ExecutionsSucceeded`, `ExecutionsFailed`, `ExecutionsTimedOut`, `ExecutionsAborted`, `ExecutionTime` | Step Functions |
| `Glue Data Quality` | `glue.data.quality.rules.passed`, `glue.data.quality.rules.failed` | Avaliações com a publicação de métricas ligada |

### Alarmes

Todos notificam o tópico de alertas ([eventbridge-sns.md](eventbridge-sns.md)) e tratam ausência de dado como normal, salvo o primeiro.

| Alarme | Dispara quando | Arquivo |
|---|---|---|
| `saldo-contrato-<ambiente>-sem-fechamento` | 26 horas seguidas sem nenhum `DiaFechado` (horas vazias contam como zero). **Notificação desligada** enquanto `execucao_diaria = false`: sem agendamento, ficaria sempre disparado | `observability.tf` |
| `...-quarentena-alta` | `FracaoQuarentena` acima de `alerta_quarentena` (0,10). Acima de 0,15 o próprio job bloqueia | `observability.tf` |
| `...-linhas-rejeitadas` | Qualquer linha rejeitada na bronze (maior que 0) | `observability.tf` |
| `...-variacao-de-volume` | Módulo de `VariacaoVolume` acima de `alerta_variacao_volume` (0,5 = 50%) | `monitoring_execution.tf` |
| `...-<job>-perto-do-limite-de-tempo` (bronze, silver, gold, qualidade) | `DuracaoDoJob` acima de 80% do limite de tempo do job (`alerta_duracao_fracao`) | `monitoring_execution.tf` |

### Painel

`saldo-contrato-<ambiente>-fechamento` (`infra/pipeline/monitoring.tf`), nove gráficos, um ponto por hora. Não cria métrica: mostra as que existem.

| Linha | Gráficos |
|---|---|
| 1 | Jobs Glue: execuções com sucesso e com erro; duração do processamento em minutos |
| 2 | Silver: fração em quarentena, com as linhas de aviso e de bloqueio; Gold: dias fechados |
| 3 | Step Functions: execuções por resultado; tempo da execução em minutos |
| 4 | Glue Data Quality: regras aprovadas e reprovadas por avaliação (busca pelo nome da métrica) |
| 5 | Volume do dia por camada; duração de cada job em segundos, medida pelo próprio job |

## Como ver e operar

Estado dos alarmes:

```bash
aws cloudwatch describe-alarms --alarm-name-prefix saldo-contrato-<ambiente> \
  --query 'MetricAlarms[].[AlarmName,StateValue]' --output table --profile <perfil>
```

Painel: console do CloudWatch > Dashboards > `saldo-contrato-<ambiente>-fechamento`.

Acompanhar o log ao vivo:

```bash
aws logs tail /aws-glue/jobs/saldo-contrato-<ambiente>/output --follow --profile <perfil>
```

### Logs Insights

Console do CloudWatch > Logs Insights, grupo `/aws-glue/jobs/saldo-contrato-<ambiente>/output`. As linhas são JSON, então cada campo já é consultável.

Por que um job falhou:

```
filter evento = "job_falhou"
| fields ts, job, dt_processamento, motivo
| sort ts desc
```

Tudo o que aconteceu num dia, em ordem:

```
filter dt_processamento = "AAAA-MM-DD"
| fields ts, job, evento, nivel
| sort ts asc
```

Resumo de cada job concluído:

```
filter evento = "job_concluido"
| fields ts, job, dt_processamento, duracao_s, linhas_gravadas, linhas_rejeitadas, linhas_silver, linhas_quarentena, contratos
| sort ts desc
```

Quanto do tempo do job foi o portão de qualidade (`escritas_concluidas` marca o fim do trabalho; `job_concluido`, o fim do job; a diferença entre os dois é o portão):

```
filter evento in ["escritas_concluidas", "job_concluido"]
| stats min(duracao_s) as trabalho_s, max(duracao_s) as total_s by job, run_id
```

Quarentena e variação de volume por dia:

```
filter evento = "qualidade_avaliada" and job = "silver_job"
| fields dt_processamento, fracao_quarentena, variacao_volume
| sort dt_processamento desc
```

Regras de alerta reprovadas e linhagem não publicada:

```
filter evento in ["alerta_de_qualidade", "linhagem_nao_publicada"]
| fields ts, job, dt_processamento, evento, regra, detalhe, motivo
| sort ts desc
```

Pela CLI:

```bash
aws logs start-query --log-group-name /aws-glue/jobs/saldo-contrato-<ambiente>/output \
  --start-time <epoch inicial> --end-time <epoch final> \
  --query-string 'filter evento = "job_falhou" | fields ts, job, dt_processamento, motivo' --profile <perfil>
aws logs get-query-results --query-id <id da consulta> --profile <perfil>
```

## Situação

| Item | Situação |
|---|---|
| Grupos de log, filtros, alarmes e painel | Implantados em homologação e em produção |
| Painel com dados | Visto em homologação depois das execuções de 1 milhão e 10 milhões de linhas fictícias: volume por camada, tempo e resultado do fechamento, regras de qualidade, duração dos jobs. Imagens em [`../observability.md`](../observability.md) |
| Alarme `variacao-de-volume` | **Visto em ALARM** em homologação, em 2026-12-08, quando o volume passou de 1 milhão para 10 milhões entre dois dias seguidos |
| Demais alarmes | Implantados. As fontes não registram nenhum deles disparando |
| Alarme `sem-fechamento` | Existe e não notifica em nenhum ambiente |
| E-mail de um alarme | **Chegada não confirmada** |
| Local dos logs (`output` para a saída padrão) | O código registra como "a confirmar no 6.1". As métricas extraídas desse grupo apareceram no painel de homologação |
| Nomes e dimensões das métricas do Glue e do Glue Data Quality | Vêm da documentação; as dimensões do Glue Data Quality não são listadas nela, por isso o gráfico busca pelo nome da métrica |
| Produção | Recursos implantados; sem dados, porque nenhum job rodou |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Detecção de anomalias em métrica (alarme por banda):** no lugar do limite fixo de 50% de variação de volume. Para as estatísticas de qualidade, a detecção é a do Glue Data Quality.
- **Alarmes compostos:** juntar vários alarmes num só aviso por dia.
- **Embedded Metric Format:** o job publicaria a métrica direto no log, sem filtro de métrica. Os filtros bastam e não exigem código.
- **Consultas salvas e widgets do Logs Insights no painel:** as consultas acima ficam só neste documento.
- **Filtros de assinatura (subscription filters):** enviar o log para outro destino em tempo real.
- **Monitoramento contínuo do Glue (`--enable-continuous-cloudwatch-log`):** log do driver em tempo real; não ligado.
- **Retenção de um ano ou mais nos logs:** a retenção é de 90 dias; a análise estática aponta isso como exceção conhecida.
- **Contributor Insights, Synthetics, Application Signals:** voltados a aplicações em serviço contínuo, não a um lote diário.

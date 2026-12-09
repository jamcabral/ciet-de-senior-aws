# Amazon EventBridge e Amazon SNS

## Responsabilidade neste projeto

O EventBridge recebe os eventos que os serviços da AWS publicam sozinhos (mudança de estado de job, resultado de avaliação de qualidade, fim de execução da máquina de estados) e os encaminha. O SNS é o destino único: um tópico de alertas com assinatura por e-mail.

Os avisos não dependem do orquestrador. Valem para a máquina de estados, para a DAG do Airflow e para um job disparado à mão. Também não dependem do log dos jobs: a limitação conhecida dos filtros de métrica ([cloudwatch.md](cloudwatch.md)) não os afeta.

Os alarmes do CloudWatch notificam o mesmo tópico: ver [cloudwatch.md](cloudwatch.md). O alerta de orçamento não passa por aqui; o AWS Budgets envia o e-mail direto ([budgets-organizations.md](budgets-organizations.md)).

## O que está configurado

Todas as regras ficam no barramento padrão da conta e têm um único alvo: o tópico `saldo-contrato-<ambiente>-alertas`.

| Regra | O que dispara | Onde está no código |
|---|---|---|
| `saldo-contrato-<ambiente>-job-falhou` | Evento `Glue Job State Change` (origem `aws.glue`) de um dos quatro jobs do pipeline, com estado `FAILED`, `TIMEOUT` ou `STOPPED` | `infra/pipeline/observability.tf` |
| `saldo-contrato-<ambiente>-qualidade-reprovada` | Evento `Data Quality Evaluation Results Available` (origem `aws.glue-dataquality`) de um dos conjuntos de regras registrados (bronze, silver, gold e gold-alerta), com alguma regra reprovada ou avaliação em `FAILED`. Cobre a avaliação pedida ao serviço (motor `catalogo`) | `infra/pipeline/observability.tf` |
| `saldo-contrato-<ambiente>-qualidade-reprovada-no-job` | O mesmo tipo de evento, quando a avaliação foi feita pelo transform dentro de um job do pipeline (o evento traz o job no contexto, não um conjunto registrado), com alguma regra reprovada. É a que cobre o portão do fechamento e as regras de alerta | `infra/pipeline/observability.tf` |
| `saldo-contrato-<ambiente>-fechamento-sem-sucesso` | Evento `Step Functions Execution Status Change` (origem `aws.states`) da máquina de estados do fechamento, com `FAILED`, `TIMED_OUT` ou `ABORTED` | `infra/pipeline/orchestration.tf` |
| `saldo-contrato-<ambiente>-achado-de-seguranca` | `Macie Finding` ou `GuardDuty Finding`. Só é criada com `habilitar_macie` ou `habilitar_guardduty` | `infra/pipeline/security.tf` |

| Recurso do SNS | Onde está no código | Para quê |
|---|---|---|
| Tópico `saldo-contrato-<ambiente>-alertas` | `infra/pipeline/observability.tf` | Destino de todas as regras e de todos os alarmes. Cifrado com a chave do domínio |
| Assinatura por e-mail | `infra/pipeline/observability.tf`, variável `email_alerta` | Criada só se o e-mail for informado. Na esteira, vem da variável `EMAIL_ALERTA` do ambiente no GitHub: obrigatória em `prd`; em `hml`, vazia só gera um aviso |
| Política do tópico | `infra/pipeline/observability.tf` | Só o EventBridge e o CloudWatch desta conta publicam |
| Permissão na chave KMS | `infra/pipeline/storage.tf` (declaração `AlertasDoEventBridge`) | EventBridge e CloudWatch precisam de `kms:Decrypt` e `kms:GenerateDataKey*` para publicar num tópico cifrado |

O que esperar em cada situação:

- **Job falhou:** um aviso a cada tentativa que falha. Como os jobs de camada têm uma nova tentativa no Glue, a falha definitiva gera dois.
- **Regra de qualidade reprovada:** chegam dois avisos por tentativa, o do resultado da avaliação e o da falha do job da camada. Como o Glue repete o job de camada uma vez, o par se repete na segunda execução. É o esperado pela configuração; uma reprovação nunca aconteceu na conta.
- **Regra de alerta reprovada:** chega só o aviso do resultado; o job não falha. É este aviso que faz das regras de alerta um alerta.
- **Fechamento sem sucesso:** um aviso da máquina de estados, além dos avisos do job que a fez parar.

A mensagem é o evento bruto, em JSON. Não há transformação de entrada.

## Como ver e operar

Listar as regras e ver o padrão e o alvo de uma:

```bash
aws events list-rules --name-prefix saldo-contrato-<ambiente> --query 'Rules[].[Name,State]' --output table --profile <perfil>
aws events describe-rule --name saldo-contrato-<ambiente>-job-falhou --profile <perfil>
aws events list-targets-by-rule --rule saldo-contrato-<ambiente>-job-falhou --profile <perfil>
```

Conferir a assinatura (`PendingConfirmation` significa que o e-mail de confirmação não foi aceito e nada será entregue):

```bash
aws sns list-subscriptions-by-topic \
  --topic-arn arn:aws:sns:sa-east-1:<conta>:saldo-contrato-<ambiente>-alertas --profile <perfil>
```

Testar o caminho do tópico até o e-mail, com o próprio acesso de quem opera:

```bash
aws sns publish --topic-arn arn:aws:sns:sa-east-1:<conta>:saldo-contrato-<ambiente>-alertas \
  --subject "Teste de alerta" --message "Teste do tópico de alertas" --profile <perfil>
```

Ver se uma regra casou eventos: console do CloudWatch > Metrics > `AWS/Events`, métricas `MatchedEvents` e `FailedInvocations` da regra.

Trocar o e-mail: alterar a variável `EMAIL_ALERTA` do ambiente no GitHub e repetir a esteira. O novo endereço recebe um pedido de confirmação.

## Situação

| Item | Situação |
|---|---|
| Tópico, política e permissão na chave | Implantados em homologação e em produção |
| Regras do pipeline | Homologação tem as quatro. Produção está num commit anterior e tem três: falta `qualidade-reprovada-no-job`, a que cobre o portão dentro do job. O conjunto de regras de alerta também não existe em produção |
| Regra de achados de segurança | Não criada: Macie e GuardDuty estão desligados |
| Eventos que as regras esperam | Jobs falharam em homologação durante os testes (por exemplo, o portão da gold numa das medições), então houve eventos de falha de job. **Não há registro da conferência de que a regra casou e o aviso saiu** |
| Regra de qualidade reprovada | Uma reprovação de regra de verdade ainda não aconteceu na conta; nos dados fictícios, as regras de alerta também passaram |
| E-mail de alerta chegando | O SNS registra 5 mensagens publicadas no tópico de homologação e 1 notificação entregue ao e-mail, sem falha de entrega (métricas `NumberOfNotificationsDelivered` e `NumberOfNotificationsFailed`, 2026-12-09). A leitura na caixa de entrada não foi conferida |
| Assinatura confirmada | Sim, em homologação (conferida em 2026-12-09). Produção: não conferida |
| Produção | Nenhum evento, porque nenhum job rodou |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Transformação de entrada (input transformer):** mensagem legível, com job, dia e motivo, no lugar do JSON bruto.
- **Fila de mensagens mortas e política de repetição no alvo:** guardaria o evento que não pôde ser entregue ao tópico.
- **EventBridge Scheduler:** agendaria o fechamento diário. Não há agendamento nesta entrega.
- **Eventos do S3 no EventBridge:** disparar o fechamento, ou o reprocessamento da silver, quando um arquivo chega ao landing.
- **Arquivo e reprodução de eventos (archive e replay):** reenviar eventos passados para testar uma regra nova.
- **Outros protocolos de assinatura do SNS** (HTTPS, SMS, fila SQS, função Lambda) e integração com ferramentas de conversa: hoje só e-mail.
- **Filtro de assinatura por atributo e tópicos separados por severidade:** um tópico só recebe tudo.
- **Barramento próprio e eventos entre contas:** centralizaria os avisos de homologação e de produção numa conta de operação.

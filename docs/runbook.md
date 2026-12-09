# Runbook — fechamento diário de saldo por contrato

Janela: início às 22:00, meta de término em 1 hora, limite às 02:00. O fechamento contábil é às 06:00.

## Como saber o estado de um dia

```
make sql Q="SELECT * FROM glue_catalog.controle.fechamento_diario ORDER BY dt_referencia, etapa"
```

| O que aparece para o dia | Significado |
|---|---|
| As cinco etapas, até `qualidade_gold` | Dia **fechado**: publicado para consumo |
| Até `gold`, sem `qualidade_gold` | Gold gravada, mas reprovada no portão (ou o job caiu entre gravar e avaliar): o dia **não** está fechado |
| Até `qualidade_silver` | Silver pronta e aprovada; a gold não rodou ou falhou |
| Até `silver`, sem `qualidade_silver` | Silver gravada, mas reprovada no portão (ou o job caiu entre gravar e avaliar): a gold não roda |
| Só `qualidade_bronze` | Bronze ingerida e aprovada; a silver não rodou, falhou ou foi bloqueada |
| Nenhuma linha | Nada rodou, a bronze foi reprovada no portão, ou o dia foi invalidado por reprocessamento de um dia anterior |

A sequência de um dia é sempre: bronze → silver → gold. Cada job termina no portão de qualidade da sua camada e grava a etapa `qualidade_<camada>`.

Na AWS, a mesma consulta roda no notebook Spark do Glue (`notebooks/consumption.ipynb`) ou no Redshift (o motor atual do Athena não lê Iceberg V3).

## O job falhou. E agora?

1. **Leia o motivo.** O log tem um evento `job_falhou` com o campo `motivo`. No CloudWatch Logs Insights, no grupo `/aws-glue/jobs/saldo-contrato-<ambiente>/output`: `filter evento = "job_falhou" | fields ts, job, dt_processamento, motivo`.
2. **O Glue já tentou de novo** uma vez (`max_retries = 1`; a DAG não repete, só acompanha as duas tentativas). Isso vale também para regra de qualidade reprovada, porque o portão roda dentro do job da camada: a falha só é definitiva depois da segunda execução. O alerta do EventBridge chega a cada tentativa que falha.
3. **Classifique:**

| Motivo | Causa | Ação |
|---|---|---|
| `Arquivo de origem com cabeçalho fora do contrato` | O arquivo não é o dataset esperado | Acionar a origem para reenviar; reexecutar a bronze |
| `... linhas (...) sem a estrutura do contrato ..., acima do limite de ...` | Layout trocado ou delimitador quebrado na origem: linhas com número de colunas diferente de 12 acima do limite (15%) | Acionar a origem para reenviar; reexecutar a bronze. Abaixo do limite não há falha: as linhas ficam em `bronze.lancamento_rejeitado` |
| `Origem não encontrada` (na bronze) | O arquivo do dia não chegou: na AWS o landing é uma pasta por dia, e a pasta não existe | Conferir o landing; reexecutar quando o arquivo chegar |
| `A bronze de ... não tem a avaliação de qualidade aprovada` (na silver) ou `A silver de ... não tem a avaliação de qualidade aprovada` (na gold) | O portão da camada anterior não foi aprovado, ou foi reaberto por um reprocessamento | Rodar de novo o job da camada anterior (ele grava e avalia); se só a avaliação falhou e o dado está certo, rodar o job de reavaliação (`<prefixo>-qualidade`) dessa camada |
| `Qualidade da <camada> reprovada em N regra(s): ...` (no job da camada ou no de reavaliação) | O dia gravado na tabela da camada não passou nas regras do Glue Data Quality | Ver "qualidade reprovada" |
| `Avaliação ... do Glue Data Quality terminou em ...` / `terminou sem resultado` (só no job de reavaliação, modo `catalogo`) | A avaliação pedida ao serviço não chegou ao fim (permissão, tempo, capacidade) | Corrigir a causa e reexecutar o job de reavaliação da camada. O dado não está sob suspeita |
| `... não tem linhas de ...` / `A etapa ... não está concluída` (no job de reavaliação) | O job da camada não rodou para o dia | Rodar o job da camada antes |
| Linhas com `dt_processamento` vazio ou inválido | Não bloqueiam: vão para a quarentena do dia do arquivo (`campo_obrigatorio_ausente` ou `tipo_ou_dominio_invalido`) | Tratar como qualquer quarentena |
| `Nenhuma linha com dt_processamento = ...` | O arquivo é de outro dia | Conferir o landing |
| `... em quarentena, acima do limite de ...` | Qualidade do dia fora do normal | Ver "Quarentena acima do limite" |
| `Domínio COSIF ... vazio / sem a(s) coluna(s) / repetido` | Tabela de domínio com problema | Corrigir o arquivo de domínio; reexecutar a silver |
| `Dia(s) anterior(es) sem silver concluída` / `ainda não fechado(s)` | Ordem quebrada: um dia anterior está pendente | Processar o dia pendente primeiro |
| `Silver de ... não está concluída` | A silver do dia falhou ou não rodou | Reexecutar a silver, depois a gold |
| `Totais de controle divergem` / `Saldo do dia ... difere` | Erro de cálculo ou de dado na gold | **Não forçar.** Nada foi gravado; investigar com engenharia |
| `Qualidade da gold reprovada` na regra de chave (`IsPrimaryKey "dt_referencia" "id_contrato"`) | O mesmo contrato apareceu duas vezes no dia: um contrato mudou de conta entre dias | Reexecutar não resolve: a linha antiga vem do saldo anterior. Corrigir na origem e reprocessar a partir do dia da troca |
| `A tabela bronze ainda não existe` | Ambiente novo | Rodar a bronze primeiro |
| Erro de infraestrutura (S3, timeout, falta de capacidade) | Transitório | Reexecutar |

4. **Antes de redisparar, confira o estado do job no Glue.** Se a tarefa do Airflow morreu, ou a execução do Step Functions foi abortada ou esgotou o tempo, o job (ou a nova tentativa do Glue) pode ter continuado rodando. Um novo disparo falha por limite de execuções simultâneas (`max_concurrent_runs = 1`), e a máquina de estados para na hora, sem esperar nada; espere o job terminar e dispare de novo.
5. **Reexecutar é seguro.** Todo job substitui o dia inteiro num commit; rodar de novo não duplica. Um job que falhou antes de concluir não deixa a etapa marcada, então a etapa seguinte não roda sobre dado pela metade.

## Falha às 03:00, fechamento às 06:00

- O que os consumidores veem: o **último dia fechado**. O dia em processamento não está marcado como fechado.
- Cada tabela muda por commit atômico: nenhuma tabela fica com um dia pela metade. Entre tabelas pode haver diferença momentânea, e é por isso que o consumo deve olhar o controle.
- Tempo para refazer o dia inteiro: da ordem de uma hora em produção para os três jobs (estimativa a partir de medições em homologação com até 32 milhões de linhas, que levaram cerca de 29 minutos com 4 workers pequenos por job; o volume de produção não foi executado). Às 03:00 ainda cabem duas tentativas completas antes das 06:00 se os tempos ficarem na estimativa; se os jobs forem até o limite de tempo (90 minutos numa passagem), cabe uma só.
- Se o problema for de dado e não houver correção a tempo: a decisão de publicar com ressalva ou atrasar o fechamento é do dono do dado (Squad Contábil), não da engenharia.

## Quarentena acima do limite

O job da silver bloqueia e **não grava nada**; os dias já fechados continuam fechados.

1. Ver o que reprovou: o evento `qualidade_avaliada` do log traz a contagem por regra.
2. Se for problema da origem: reenvio do arquivo e reprocessamento.
3. Se o dono do dado aceitar publicar assim: reexecutar a silver com um limite maior, de forma explícita e registrada (`--limite_quarentena`). O limite é parâmetro do job para isso.

## Chegou o alerta de "qualidade reprovada" (Glue Data Quality)

O portão rodou em homologação com todas as regras aprovadas; uma reprovação de verdade ainda não aconteceu na conta, então os passos no console abaixo são os esperados, não os conferidos.

No fim do job de cada camada, o próprio job avalia o dia com o Glue Data Quality. É um portão: reprovada a bronze, a silver não roda; reprovada a silver, a gold não roda; reprovada a gold, o dia não fecha. Chegam dois avisos: o do serviço (resultado com regra reprovada) e o da falha do job da camada. Como os jobs de camada têm uma nova tentativa no Glue, a falha só é definitiva depois da segunda execução.

1. Ver o resultado: o evento `job_falhou` do job da camada lista as regras reprovadas e o detalhe de cada uma; no console do Glue, a aba de qualidade da tabela (`bronze.lancamento_raw`, `silver.lancamento` ou `gold.saldo_contrato_diario`) mostra a nota e o histórico; no Step Functions, a execução termina no estado `<camada> falhou`.
2. Se a avaliação não terminou (permissão, tempo): corrigir a causa e rodar o job de reavaliação (`<prefixo>-qualidade`, com `--camada <camada> --dt_processamento <dia>`), ou iniciar uma nova execução do dia no orquestrador (as camadas são refeitas, o que é seguro). O dado não está sob suspeita. Atenção ao job de reavaliação: ele reabre o portão do dia antes de avaliar, o que invalida as etapas seguintes desse dia e dos dias posteriores mesmo quando aprova; num dia que já tem dias fechados depois dele, esses dias têm de ser refeitos em ordem.
3. Se uma regra reprovou: tratar como defeito do job da camada, e não como problema da origem (a quarentena já retirou as linhas reprovadas). Corrigir, reprocessar a camada do dia e repetir a avaliação. Os dias seguintes esperam, porque a ordem entre os dias é obrigatória.
4. Não há como pular o portão disparando o job seguinte à mão: ele confere a etapa de qualidade na tabela de controle e bloqueia.

## O pipeline terminou com sucesso. O que mais olhar?

Sucesso de job não prova que o dado está certo. Além dos portões de qualidade, três avisos chegam mesmo com tudo em sucesso:

| Aviso | O que significa | O que fazer |
|---|---|---|
| Variação de volume (`...-variacao-de-volume`) | O volume do dia na silver mudou mais de 50% em relação ao dia anterior | Conferir com a origem se o arquivo veio completo (ou em dobro). O dia fechou: se o arquivo estava errado, reprocessar o dia com o arquivo certo |
| Job perto do limite de tempo (`...-<job>-perto-do-limite-de-tempo`) | O job terminou, mas usou mais de 80% do limite | Antes do próximo dia: rever o dimensionamento (workers) ou o limite; ver o gráfico de duração no painel |
| Linhas rejeitadas na bronze (`...-linhas-rejeitadas`) | Há linhas do arquivo fora da ingestão e, portanto, fora do saldo do dia | Olhar `bronze.lancamento_rejeitado` e decidir com a origem; se for o caso, reprocessar |

No painel `saldo-contrato-<ambiente>-fechamento`, olhar todo dia: volume por camada (as três linhas devem andar juntas), fração em quarentena, duração de cada job e regras do Glue Data Quality.

## Conferir uma mudança em homologação com dados

A esteira não executa o pipeline de dados. Depois do deploy, quem fez a mudança roda à mão só o que alterou:

- **Um job:** console do Glue (ou `aws glue start-job-run`), com `--dt_processamento` de um dia que exista no landing de homologação.
- **Um dia inteiro:** a máquina de estados do Step Functions, com `{"dt_processamento": "AAAA-MM-DD"}`.
- **Os três dias da amostra, com os números conferidos** (exige a amostra do desafio no landing; ela é confidencial e não foi enviada à AWS): `python scripts/aws/validate_hml.py --prefixo saldo-contrato-hml --bucket <bucket do landing de hml>`, com o perfil da conta de homologação. Apaga as tabelas de homologação (esvazia o bucket de cada camada e não toca no landing), roda dezoito execuções de job e compara o resultado com `scripts/aws/sample_reference.json`. Custa mais que os outros dois: usar quando a mudança afeta as três camadas.

O que o script pode acusar:

1. Origem não encontrada: o landing de homologação está vazio; enviar a amostra (`infra/bootstrap/README.md`, passo 6).
2. Número diferente da referência: a mudança alterou o resultado. Se era a intenção, atualizar `scripts/aws/sample_reference.json` no mesmo pull request, com o porquê; se não era, é regressão.
3. Um job interrompido por tempo foi parado pelo script; conferir no console do Glue antes de repetir.
4. Linhagem ausente: conferir se a role do job tem `glue:PostLineageEvent` e se o job rodou no Glue 6.1; em homologação ela apareceu no catálogo logo depois de o job terminar. O evento `linhagem_publicada` no log do job confirma o envio; `linhagem_nao_publicada` traz o motivo.

## Testar em volume com dados fictícios

`scripts/generate_synthetic_data.py` gera lançamentos inventados no formato do contrato, um arquivo por agência, em `fin_contabilidade_saldo_contrato/AAAA/MM/DD/<agência>/lancamentos.csv`, mais um domínio COSIF fictício. O universo tem 320 agências e 80 milhões de contas, com 3 a 5 contratos por conta; cerca de 8% das linhas saem com defeito de propósito (campo vazio, valor não positivo, data futura, COSIF inexistente, id repetido), e o resumo impresso diz quantas de cada.

```bash
python3 scripts/generate_synthetic_data.py --dia 2026-12-07 --agencias 1 --saida /tmp/landing   # 1 milhão de linhas, ~150 MB
aws s3 sync /tmp/landing s3://<bucket do landing de hml>/ --profile <perfil de hml>
```

Subir o volume em degraus (1, 32, 320 agências) e olhar o custo de cada execução antes do degrau seguinte: as 320 agências são ~50 GB por dia. O Glue cobra por máquina ligada (DPU-hora), não por giga.

## O arquivo do dia foi arquivado no landing (dia antigo)

O landing guarda o arquivo como chegou e esfria sozinho: sem nenhum acesso por 90 dias, o arquivo vai para a camada de arquivamento do S3 Intelligent-Tiering (Archive Access); com 180 dias, para a Deep Archive Access. Arquivado, ele não pode ser lido na hora: a bronze de um dia antigo falha ao ler a origem. Antes de reprocessar, restaure os arquivos do dia.

```bash
# Em que camada está cada arquivo do dia (ArchiveStatus só aparece nos arquivados)
aws s3api list-objects-v2 --bucket <bucket do landing> --prefix fin_contabilidade_saldo_contrato/AAAA/MM/DD/ \
  --query 'Contents[].Key' --output text | tr '\t' '\n' | while read chave; do
    aws s3api head-object --bucket <bucket do landing> --key "$chave" --query '[StorageClass,ArchiveStatus,Restore]' --output text
  done

# Pedir a restauração de um arquivo (volta para a camada de acesso frequente; não se informa prazo em dias)
aws s3api restore-object --bucket <bucket do landing> --key <chave do arquivo> --restore-request '{}'
```

A restauração padrão é gratuita no Intelligent-Tiering e costuma levar de 3 a 5 horas a partir da Archive Access e até 12 horas a partir da Deep Archive Access. O `head-object` mostra o andamento no campo `Restore`. Um dia reprocessado dentro de 90 dias do último acesso não passa por isso.

## Consultar pelo Redshift Serverless de consumo

- **Como entrar:** console do Amazon Redshift > Query editor v2 > workgroup `saldo-contrato-<ambiente>-consumo` > *Federated user*, banco `consumo`. Os esquemas `gold` e `controle` são criados pelo deploy. Exemplos de consulta em `docs/services/consumo-redshift-athena.md`.
- **A consulta foi interrompida:** `sys_query_history` mostra o motivo. O tempo máximo por consulta é de 750 segundos (teto de US$ 0,50 com 4 RPUs); filtre pelo dia (`dt_referencia`) e consulte só dias fechados.
- **"Query reached usage limit":** o limite mensal de 8 RPU-hora foi atingido e as consultas ficam desligadas até o mês seguinte. O uso aparece no console do workgroup (aba *Limits*) e na métrica `ChargedSeconds` do CloudWatch (`AWS/Redshift-Serverless`). Aumentar o limite é mudança de `redshift_rpu_hora_por_mes` no Terraform, pela esteira.
- **Custo:** parado, o workgroup não cobra computação. Cada rajada de consultas paga no mínimo 60 segundos (US$ 0,04 com 4 RPUs em São Paulo).
- **Mudar o tempo máximo ou o corte de linhas** recria o workgroup no deploy (cerca de dois minutos sem consulta); o banco e os esquemas não são afetados.

## Refazer a tabela de ids (por exemplo, para mudar o número de baldes)

A unicidade global usa `silver.id_publicado` (ids já publicados) e `silver.id_candidato` (ids do dia), divididas em baldes pelo id. O número de baldes (`baldes_de_id`) só vale na criação.

1. Com o fechamento parado, **apagar as duas tabelas** (quem administra o catálogo; as roles dos jobs não apagam tabela) e mudar `baldes_de_id` pela esteira.
2. Rodar a silver do próximo dia: ela recria as tabelas e carrega os ids de todos os dias já gravados em `silver.lancamento`, num commit só, antes de cruzar os ids do dia. Essa carga lê o histórico inteiro: em produção, fazer fora da janela diária.
3. Se o job cair durante a carga, a nova tentativa a refaz (a carga acontece enquanto a tabela de ids não tiver nenhum commit de dado).

**Não esvaziar a tabela com `DELETE` ou `TRUNCATE`:** a tabela fica com commits, a carga não é refeita e ids repetidos de dias anteriores passariam.

## Estatísticas de coluna das tabelas de consumo

O Glue Data Catalog calcula o número de valores distintos de cada coluna de uma tabela Iceberg e grava junto da tabela; os motores de consulta (o Redshift, por exemplo) usam isso para planejar. Gerar depois de um fechamento, para as tabelas que serão consultadas:

```bash
aws glue start-column-statistics-task-run --database-name gold --table-name saldo_contrato_diario \
  --role <saída role_de_estatisticas do Terraform>
aws glue get-column-statistics-task-runs --database-name gold --table-name saldo_contrato_diario \
  --query 'ColumnStatisticsTaskRuns[0].[Status,DPUSeconds,ErrorMessage]'
```

A tarefa roda no Glue e é cobrada por DPU; em tabela Iceberg não há amostragem, ela lê a tabela inteira. As estatísticas aparecem na aba *Column statistics* da tabela.

## O deploy da esteira falhou no Lake Formation

`ConcurrentModificationException` ou `Database ... not found` ao criar uma inclusão (opt-in): o Lake Formation recusa inclusões simultâneas e demora alguns segundos para enxergar um database novo. A esteira já aplica um recurso de cada vez por isso. Se ainda acontecer, repetir a esteira: o Terraform continua de onde parou, sem refazer o que já existe.

## Promoção para produção na esteira

- **A esteira de produção recusou a main.** Há dois motivos, e a mensagem diz qual: o conteúdo da `main` difere do da branch `hml` (a mudança não passou por homologação: levar para `hml` primeiro), ou o deploy de `hml` desse commit ainda não terminou com sucesso (esperar e repetir a esteira da `main` pelo disparo manual).

- **A branch hml andou depois do merge na main.** A conferência compara com a ponta da `hml`; se ela já recebeu outra mudança, repetir a esteira da `main` falha. Promover a `hml` atual.
- **Merges em sequência em hml.** Homologação implanta um commit de cada vez e guarda só um em espera; um terceiro merge cancela o segundo que esperava. O commit cancelado não é implantado sozinho: vai junto no seguinte.
- **Erro de limite de chamadas na máquina de estados.** A consulta de acompanhamento da nova tentativa do Glue não repete em caso de erro da API: a execução falha, sem fechar o dia, e pode deixar um job rodando. Conferir no console do Glue e iniciar outra execução do mesmo dia.
- **Esteira encerrada por tempo.** Se o job de homologação for encerrado pelo limite de tempo, um job Glue pode ficar rodando; conferir no console do Glue e interromper antes de repetir.

## Premissas de operação

- **Um job por vez.** Não há trava contra execuções simultâneas: a DAG (`max_active_runs=1`) e o job (`max_concurrent_runs = 1`) serializam. Não disparar bronze ou silver de um dia manualmente enquanto a gold desse dia roda, nem o job de uma camada enquanto o job de reavaliação dela avalia: o job de reavaliação confere, antes de aprovar, se a camada foi regravada durante a avaliação, mas não há transação entre as tabelas e sobra uma janela de segundos.
- **Um dia barrado trava os seguintes.** Como a ordem é obrigatória, um dia que não fecha (por exemplo, quarentena acima do limite) impede silver e gold dos dias posteriores até alguém decidir sobre ele.
- **A bronze registra só a etapa de qualidade no controle.** Se a reingestão de um dia cair entre a gravação dos rejeitados e a da bronze, a tabela fica com a ingestão anterior do dia e sem a etapa `qualidade_bronze`: a silver não roda até a bronze ser refeita. Quem disparar o job de reavaliação da bronze à mão nesse estado aprova a ingestão anterior.
- **Consumo só de dias fechados.** Um dia invalidado mantém os dados antigos nas tabelas até ser refeito; toda consulta de consumo deve fazer o join com `controle.fechamento_diario` (etapa `qualidade_gold`).

## Reprocessar um dia já fechado

A unicidade de `id_transacao` e o saldo acumulado dependem dos dias anteriores. Por isso:

1. Reprocessar o dia D **invalida D e todos os dias seguintes** (as etapas saem do controle).
2. É preciso refazer **os três jobs (bronze, silver e gold, cada um com o seu portão de qualidade), dia a dia, em ordem**, de D até o dia mais recente.
3. Os jobs impõem a ordem: fora de ordem, bloqueiam com a mensagem do dia pendente.
   - A avaliação do Glue Data Quality olha só o dia avaliado: as partições antigas dos dias seguintes, que continuam nas tabelas até serem refeitas, não interferem.
   - Reavaliar a qualidade de um dia antigo (rodar o job de qualidade à mão) também reabre o portão desse dia e invalida as etapas seguintes dele e dos dias posteriores. Só faça isso se a intenção for reprocessar.
4. Enquanto isso, os dias de D em diante não aparecem como fechados.

Local:
```
make dia DIA=2026-08-21     # os três jobs do dia
make dia DIA=2026-08-22
```
Na AWS, pelo Step Functions: iniciar uma execução da máquina de estados `saldo-contrato-<ambiente>-fechamento-diario` com a entrada `{"dt_processamento": "AAAA-MM-DD"}`, um dia por vez, em ordem (console do Step Functions, ou `aws stepfunctions start-execution --state-machine-arn <saída maquina_de_estados> --input '{"dt_processamento":"AAAA-MM-DD"}'`). Se terminar sem sucesso, chega um alerta; o estado em que parou diz o motivo (a falha de uma camada ou o portão de qualidade que não aprovou).

No Airflow (local, com `make airflow-local AMBIENTE=<ambiente> PERFIL=<perfil>`, ou num MWAA): disparar a DAG com `{"dt_processamento": "AAAA-MM-DD"}`, um dia por vez, em ordem. Informe sempre o dia: um disparo manual sem ele processa o dia do próprio disparo, no horário de Brasília.

A DAG só tem agendamento se a variável `SALDO_AGENDAMENTO` estiver definida no ambiente do Airflow (num MWAA de produção, `0 22 * * *`). No Airflow local ela não é definida: despausar a DAG não cria nenhuma execução. Com agendamento, ao despausar a DAG o Airflow pode criar na hora uma execução para o horário agendado mais recente (comportamento não exercitado no Airflow 3); ative depois das 22:00 ou com o arquivo do dia anterior já no landing, senão a bronze falha por não encontrar a pasta do dia.

A DAG chama os três jobs `saldo-contrato-<ambiente>-<camada>`, em ordem; o portão de qualidade de cada camada roda dentro do job dela, e o job `saldo-contrato-<ambiente>-qualidade` só é usado para reavaliar uma camada à mão. O ambiente vem da variável `SALDO_AMBIENTE_AWS` (no Airflow local, o `AMBIENTE` do `make`; num MWAA, o script de inicialização). Sem ela, a DAG não é importada.

Custo: em produção, cada dia de atraso a refazer custa uma execução completa (9,7 a 14,9 DPU-hora, estimativa de `docs/architecture.md`, seção 7).

## Desfazer uma publicação errada

Cada escrita é um snapshot Iceberg. Para voltar uma tabela ao estado anterior:

```
make sql Q="SELECT snapshot_id, committed_at, operation FROM glue_catalog.gold.saldo_contrato_diario.snapshots ORDER BY committed_at"
make sql Q="CALL glue_catalog.system.rollback_to_snapshot('gold.saldo_contrato_diario', <snapshot_id>)"
```

Depois, remover a conclusão do dia no controle (ou simplesmente reprocessar o dia, que já faz isso).

Na AWS, com a manutenção automática das tabelas ligada, os snapshots são guardados por 7 dias (`snapshots_retencao_dias`): é essa a janela para voltar a uma versão anterior ou consultá-la. Depois disso, a correção é reprocessar o dia a partir da bronze.

## Apagar o ambiente e parar de gastar

O que gera custo neste projeto: execuções de job do Glue e avaliações do Glue Data Quality (só enquanto rodam), as consultas no Redshift Serverless de consumo (só enquanto rodam, com limite mensal), o que está guardado no S3, a chave KMS e os logs. Não há nada ligado 24 horas.

Em todos os comandos abaixo o Terraform roda em Docker. Defina o atalho uma vez por terminal, com o perfil da conta:

```bash
TF="docker run --rm -it -v $PWD:/w -w /w -v $HOME/.aws:/root/.aws:ro -e AWS_PROFILE=<perfil da conta> hashicorp/terraform:1.11"
```

`terraform plan` mostra o que mudaria, sem mudar nada; `terraform apply` cria ou altera; `terraform destroy` apaga o que o módulo criou.

### Parar o gasto sem apagar nada

1. Desligar a esteira: apagar a variável de repositório `DEPLOY_ATIVO` no GitHub.
2. No console do Glue (ETL jobs > Job run monitoring), parar qualquer execução em andamento.

### Apagar o pipeline de um ambiente (`infra/pipeline`)

Primeiro esvazie, no console do S3 (selecionar o bucket > Empty), os seis buckets do pipeline: os cinco de dados (`saldo-contrato-<ambiente>-landing-<conta>`, `-bronze-`, `-silver-`, `-gold-` e `-controle-`) e o `saldo-contrato-<ambiente>-artefatos-<conta>`. Eles são versionados e o Terraform não apaga bucket com conteúdo; o botão do console remove todas as versões.

```bash
cd infra/pipeline
$TF init \
  -backend-config="bucket=saldo-contrato-<ambiente>-tfstate-<conta>" \
  -backend-config="key=saldo-contrato/<ambiente>/terraform.tfstate" \
  -backend-config="region=sa-east-1" \
  -backend-config="use_lockfile=true"
$TF plan -destroy -var-file=envs/<ambiente>/terraform.tfvars
$TF destroy -var-file=envs/<ambiente>/terraform.tfvars
```

A chave KMS fica 30 dias em exclusão pendente antes de sumir; nesse período não é cobrada. O que foi criptografado com ela deixa de poder ser lido.

### Apagar a base de uma conta (`infra/bootstrap`)

Só depois do pipeline: o estado do pipeline mora no bucket do estado. Esse bucket tem uma trava contra destruição, por isso ele sai do controle do Terraform antes e é apagado à mão no fim.

```bash
cd infra/bootstrap
cp backend.tf.example backend.tf
$TF init \
  -backend-config="bucket=saldo-contrato-<ambiente>-tfstate-<conta>" \
  -backend-config="key=base/<ambiente>/terraform.tfstate" \
  -backend-config="region=sa-east-1" \
  -backend-config="use_lockfile=true"

# trazer o estado para a máquina
rm backend.tf
$TF init -migrate-state -force-copy

# tirar o bucket do estado do controle do Terraform
$TF state rm aws_s3_bucket.estado aws_s3_bucket_versioning.estado \
  aws_s3_bucket_server_side_encryption_configuration.estado \
  aws_s3_bucket_public_access_block.estado aws_s3_bucket_policy.estado \
  aws_s3_bucket_lifecycle_configuration.estado

# apagar o resto: role de deploy, políticas, provedor OIDC, configuração do Lake Formation, orçamento
$TF destroy -var ambiente=<ambiente> -var branch_de_deploy=<hml ou main> \
  -var conta_id=<conta> -var repositorio_github=<dono>/<repositório> \
  -var orcamento_mensal_usd=<valor> -var email_orcamento=<e-mail>
```

Por último, no console do S3, esvaziar e apagar o bucket `saldo-contrato-<ambiente>-tfstate-<conta>`. Este roteiro não foi executado: leia o plano que o `destroy` mostra antes de confirmar.

### Apagar o freio de gasto (`infra/cost-guardrail`)

`$TF destroy` na pasta, com as mesmas variáveis da aplicação e o perfil da conta de gerenciamento. Se a política estiver anexada a uma conta, retire-a antes (ver o guia da pasta).

### Pelo console: encerrar tudo de uma vez

Fechar a conta do ambiente encerra tudo o que há nela, sem apagar recurso por recurso: na conta de gerenciamento, AWS Organizations > AWS accounts > selecionar a conta > Close. A conta fica 90 dias suspensa, período em que pode ser reaberta, e depois é encerrada. As outras contas da organização não são afetadas.

## Demonstração do bloqueio (circuit breaker)

```
make demo                                   # três dias fechados
make silver DIA=2026-08-22 LIMITE=0.01      # bloqueia: 7,9% em quarentena contra limite de 1%
make sql Q="SELECT * FROM glue_catalog.controle.fechamento_diario ORDER BY 1, 2"   # nada mudou
```

Bloqueio por ordem (um dia anterior é reingerido; os dias seguintes deixam de valer):

```
make bronze DIA=2026-08-21     # reingestão: invalida os dias 21 e 22
make gold DIA=2026-08-22       # bloqueia: "Silver de 2026-08-22 não está concluída"
make dia DIA=2026-08-22        # a bronze passa; a silver bloqueia: "Dia(s) anterior(es) sem silver concluída: 2026-08-21"
make dia DIA=2026-08-21 && make dia DIA=2026-08-22     # refaz em ordem: volta ao mesmo resultado
```

Portão de qualidade (uma tabela alterada por fora dos jobs é barrada pela avaliação):

```
make sql Q="UPDATE glue_catalog.gold.saldo_contrato_diario SET vl_movimento_dia = vl_movimento_dia + 1 WHERE dt_referencia = DATE'2026-08-22'"
make qualidade CAMADA=gold DIA=2026-08-22     # reavaliação à mão: reprova a regra "movimento = créditos − débitos"; o dia 22 deixa de estar fechado
make gold DIA=2026-08-22                      # regrava a gold; o próprio job avalia e fecha de novo
```

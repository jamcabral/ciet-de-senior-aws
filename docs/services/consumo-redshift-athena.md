# Consumo: notebook Spark do Glue, Amazon Redshift e Amazon Athena

## Responsabilidade neste projeto

Consumo é a leitura das tabelas gold por quem usa o dado. A regra para qualquer consumidor: ler só **dias fechados**, isto é, cruzar com `controle.fechamento_diario` na etapa `qualidade_gold`. Um dia invalidado mantém os dados antigos nas tabelas até ser refeito, e nada obriga o consumidor a consultar o controle.

Hoje existe um caminho de consumo: um notebook Spark do AWS Glue (sessão interativa), só de leitura. O Amazon Redshift Serverless de consumo em SQL está no Terraform (`infra/pipeline/consumption.tf`), com travas de custo e com os esquemas externos `gold` e `controle` criados no próprio deploy; foi criado em homologação e lê a gold e o controle (provado com consultas, na tabela de situação). O Amazon Athena não é usado, pelos motivos abaixo.

As tabelas são Iceberg V3, e isso restringe os motores: precisa ser um que leia V3.

![Serviço - Redshift: o consumo em SQL](../img/services/redshift.png)

Fonte editável: [`../architecture.drawio`](../architecture.drawio), página "Serviço - Redshift".

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Notebook de consumo | `notebooks/consumption.ipynb` | Sessão interativa do Glue 6.1, 2 workers G.1X, encerrada após 15 minutos sem uso. Toda consulta cruza com os dias fechados. Traz também o extrato de um contrato: o consolidado (uma linha por dia, da gold) e o analítico (saldo inicial, cada lançamento da silver com o sinal e saldo final), que só o notebook faz, porque o Redshift de consumo não enxerga a silver |
| Role `saldo-contrato-<ambiente>-consumo-job` | `infra/pipeline/iam.tf` | Role da sessão: lê `silver`, `gold` e `controle`; não grava em nenhuma camada. Acesso por IAM |
| Role `saldo-contrato-<ambiente>-estatisticas` | `infra/pipeline/governance.tf` | Gera estatísticas de coluna das tabelas de consumo, que o Redshift pede para planejar bem consultas em Iceberg: ver [glue-data-catalog.md](glue-data-catalog.md) |
| Perfis de leitura governada | `infra/pipeline/governance.tf` | Roles para quem consome pelo Lake Formation, com restrição por etiqueta e por coluna: ver [lake-formation.md](lake-formation.md) |
| Amazon Redshift Serverless | `infra/pipeline/consumption.tf` | Namespace e workgroup `saldo-contrato-<ambiente>-consumo`, criptografados com a chave do domínio, na VPC padrão e sem acesso público; as roles dos perfis de leitura do Lake Formation ficam associadas ao namespace. Travas de custo na tabela abaixo |
| Amazon Athena | Nenhum | Não há workgroup nem recurso no Terraform |

O que o notebook mostra:

| Bloco | Conteúdo |
|---|---|
| 1 | Dias fechados e quando cada um fechou |
| 2 | Volumetria por dia: linhas avaliadas, válidas e em quarentena; quarentena por regra |
| 3 | Contas ativas e contratos por conta, com média e quartis |
| 4 | Saldo consolidado: total do dia e as dez contas com maior saldo |
| 5 | Reconciliação por agência |
| 6 | Classificação COSIF por tipo de contrato |
| 7 | Tamanho físico das tabelas, pelas tabelas de metadados do Iceberg |
| 8 | Latência do fechamento: quando cada etapa foi concluída |
| 9 | Extrato de um contrato: consolidado (um dia por linha) e analítico (saldo inicial, lançamentos com o sinal e saldo final) |

**Redshift Serverless.** Lê as tabelas Iceberg V3 pelo Glue Data Catalog, sem cópia: um esquema externo aponta para o database da camada, com a role de um perfil de leitura, e o Lake Formation entrega só o que a etiqueta do perfil permite. Parado, não cobra computação; cobra RPUs x segundos enquanto uma consulta roda, inclusive nas consultas ao lake, com mínimo de 60 segundos.

Como o acesso é montado, em três camadas:

| Pergunta | Quem responde | Onde está |
|---|---|---|
| Quem entra no Redshift? | IAM: quem tem `redshift-serverless:GetCredentials` no workgroup entra com a própria identidade, sem senha (editor de consultas do console ou Data API). Cada identidade vira um usuário do banco (`IAMR:<role>`) | Permissão da identidade de quem consulta |
| Quais esquemas a pessoa usa? | O banco: `gold` e `controle` têm uso liberado a todos os usuários do workgroup (`GRANT USAGE ... TO PUBLIC`) | `consumption.tf`, executado no deploy |
| O que o esquema enxerga? | Lake Formation: cada esquema externo lê com a role do perfil `contabilidade`, que alcança a gold e o controle | `governance.tf` |

Os dois esquemas externos são criados pelo Terraform, que executa o SQL pela Data API do Redshift com a identidade da role de deploy. Quem cria o namespace vira superusuário do banco dele, então não existe senha de administrador para guardar. O SQL só roda de novo quando o texto dele ou o workgroup muda.

Limite com Iceberg V3: o Redshift lê V3 no Serverless desde agosto de 2026, mas não lê tipos complexos (lista, mapa, estrutura). As tabelas da gold e do controle não têm; a quarentena da silver tem uma lista (`motivos_rejeicao`) e por isso não é exposta no Redshift: quem a consulta é o notebook Spark.

Travas de custo (todas no Terraform):

| Trava | Valor | Efeito |
|---|---|---|
| Capacidade fixa (base = máximo), sem o escalonamento por IA | 4 RPUs | O custo por segundo não muda. O escalonamento por IA é o padrão dos workgroups novos desde abril de 2026 e fica desligado |
| Tempo máximo por consulta (`max_query_execution_time`) | 750 s | Nenhuma consulta passa de 4 x 750 / 3600 x US$ 0,5976 (tarifa de São Paulo) = US$ 0,50 |
| Linhas lidas por passo de leitura (`max_scan_row_count`) | 50 milhões em hml, 500 milhões em prd | **Não atuou na leitura do lake, em homologação:** três consultas sem filtro leram 65 milhões de linhas e terminaram sem interrupção. A regra fica configurada, mas não é ela que protege a leitura das tabelas Iceberg; é o tempo máximo |
| Limite mensal de uso | 8 RPU-hora (US$ 4,78) | Ao bater, as consultas de usuário são desligadas até o mês seguinte. É um só: o serviço aceita um único limite com a ação de desligar por workgroup |

Mudar o tempo máximo ou o corte de linhas recria o workgroup (cerca de dois minutos); o banco e os esquemas externos ficam no namespace e não são afetados. O serviço devolve outros nove parâmetros com valor padrão, e o Terraform ignora a lista depois da criação para não acusar uma diferença a cada deploy.

O que a consulta sem filtro custou de fato: ler as 65 milhões de linhas da tabela de saldo por contrato (quatro dias) levou de 2 a 11 segundos com 4 RPUs, isto é, a cobrança mínima de 60 segundos (US$ 0,04).

Nenhuma consulta é recusada antes de começar pelo custo previsto: nem o Redshift nem o Athena fazem isso. Os dois interrompem a consulta ao atingir o limite e cobram o que rodou até ali (Amazon Redshift Management Guide, "Billing for Amazon Redshift Serverless"; Amazon Athena User Guide, "Configure per-query and per-workgroup data usage controls").

**Athena (não usado).**

- O motor atual do Athena (versão 3, baseado em Trino) não lê nem escreve Iceberg V3.
- O Athena com DuckDB, lançado em prévia em 2026-12-01, lê Iceberg V3 com arquivos Parquet. O anúncio lista Norte da Virgínia, Ohio, Oregon, Irlanda e Tóquio: **não está em São Paulo**. Também **não lê tabela governada pelo Lake Formation**.
- Enquanto for prévia e não estiver em `sa-east-1`, o consumo é por Spark ou Redshift. Quando chegar, bastaria um workgroup com DuckDB, sem mudar as tabelas.

Por isso também a conferência em homologação é feita pelo log dos jobs, e não por consulta no Athena.

## Como ver e operar

Abrir o notebook: console do AWS Glue > Notebooks > enviar `notebooks/consumption.ipynb`, escolher a role `saldo-contrato-<ambiente>-consumo-job`. Antes de rodar, trocar `BUCKET_DE_CONTROLE` pelo bucket de controle do ambiente (saída `buckets_das_camadas` do Terraform): cada tabela é achada pelo catálogo; a sessão só precisa de um local padrão para o catálogo Iceberg, e o de controle é o que os jobs usam. Ao terminar, rodar a última célula (`%stop_session`).

Custo do notebook: parado, nada. A sessão cobra por DPU-hora enquanto está ativa (mínimo de 2 DPUs e de 1 minuto).

Sessões abertas e como encerrar uma esquecida:

```bash
aws glue list-sessions --query 'Sessions[].[Id,Status,CreatedOn]' --output table --profile <perfil>
aws glue stop-session --id <id da sessão> --profile <perfil>
```

Modelo de consulta só com dias fechados (Spark SQL, no notebook):

```sql
SELECT s.dt_referencia, sum(s.vl_movimento_dia) AS movimento, sum(s.vl_saldo_acumulado) AS saldo
FROM glue_catalog.gold.saldo_contrato_diario s
JOIN glue_catalog.controle.fechamento_diario f
  ON f.dt_referencia = s.dt_referencia AND f.etapa = 'qualidade_gold'
GROUP BY s.dt_referencia
ORDER BY s.dt_referencia
```

Gerar as estatísticas de coluna antes de consultar por outro motor: comando em [glue-data-catalog.md](glue-data-catalog.md).

Redshift: no console, Amazon Redshift > Query editor v2 > workgroup `saldo-contrato-<ambiente>-consumo` > conectar como **Federated user**, banco `consumo`. Os esquemas `gold` e `controle` já existem. Sempre com filtro no dia e só dias fechados:

```sql
SELECT s.dt_referencia, count(*) AS contratos, sum(s.vl_saldo_acumulado) AS saldo
FROM gold.saldo_contrato_diario s
JOIN controle.fechamento_diario f
  ON f.dt_referencia = s.dt_referencia AND f.etapa = 'qualidade_gold'
WHERE s.dt_referencia = '<AAAA-MM-DD>'
GROUP BY s.dt_referencia;
```

A mesma consulta pela linha de comando (Data API):

```bash
aws redshift-data execute-statement --workgroup-name saldo-contrato-<ambiente>-consumo --database consumo \
  --sql "<consulta>" --query Id --output text --profile <perfil>
aws redshift-data describe-statement --id <id> --query '[Status,Error]' --profile <perfil>
aws redshift-data get-statement-result --id <id> --profile <perfil>
```

Consultas interrompidas pelas travas e por quê (visão de sistema do Serverless):

```sql
SELECT query_id, status, elapsed_time / 1000000 AS segundos, error_message
FROM sys_query_history WHERE status <> 'success' ORDER BY start_time DESC LIMIT 20;
```

Quanto o Redshift custou por dia (consulta da documentação da AWS, com a tarifa de São Paulo):

```sql
SELECT trunc(start_time) AS dia, (sum(charged_seconds) / 3600::double precision) * 0.5976 AS custo_usd
FROM sys_serverless_usage GROUP BY 1 ORDER BY 1;
```

## Situação

| Item | Situação |
|---|---|
| Tabelas gold em Iceberg V3 | Gravadas em homologação, com dados fictícios. Em produção não existem: nenhum job rodou |
| Notebook de consumo | Escrito. **Nunca aberto na conta** |
| Role de consumo | Implantada em homologação; em produção entra na promoção desta versão. Nunca usada |
| Estatísticas de coluna | Executadas em homologação em 2026-12-09, na tabela `gold.reconciliacao_agencia` (Iceberg V3): a tarefa terminou em menos de 2 minutos, com 154 DPU-s, e as estatísticas ficaram no catálogo (por exemplo, 5 dias distintos em `dt_referencia`). As outras tabelas de consumo ainda não têm estatísticas |
| Leitura por perfil governado (Lake Formation) | Exercitada pelo Redshift, com o perfil `contabilidade`. O perfil `auditoria` nunca foi usado |
| Redshift Serverless | **Criado e exercitado em homologação** (produção o recebe na promoção desta versão para a `main`). Conferido na conta: 4 RPUs fixos, 750 s por consulta, limite mensal de 8 RPU-hora, chave do domínio. Os esquemas externos `gold` e `controle` foram criados pelo deploy |
| Leitura de Iceberg V3 pelo Redshift, com o perfil do Lake Formation | **Provada:** o saldo por contrato de um dia fechado, com junção no controle, devolveu 27.847.441 contratos e saldo de −17.903.016.084,35 em 5,4 segundos, os mesmos números que o job da gold registrou |
| Corte por linhas lidas | **Não atuou:** três consultas sem filtro sobre 65.118.787 linhas (soma, contagem de distintos e função de janela) terminaram em 2,1, 7,5 e 11,1 segundos, sem interrupção |
| Tempo máximo por consulta (750 s) | Configurado e conferido na conta. **Não provado com uma consulta real:** prová-lo custa o próprio teto (US$ 0,50) |
| Athena | **Não usado.** As limitações acima vêm da documentação e do anúncio da AWS; não foram testadas na conta |
| BI (Amazon QuickSight) | Só desenho |

As consultas de consumo feitas na AWS até aqui foram as do Redshift acima. O notebook Spark ainda não foi aberto.

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

Glue (sessões e notebooks):

- **Sessão interativa com controle de acesso fino do Lake Formation:** o notebook leria pelo perfil governado, respeitando etiqueta e coluna. Hoje usa a role de consumo, por IAM.

Amazon Redshift:

- **Filas de consulta com regras próprias:** travas diferentes por grupo de usuários ou papel; hoje as regras valem para o workgroup inteiro.
- **Visões materializadas sobre as tabelas do lake:** agregações prontas para BI.
- **Compartilhamento de dados entre contas (data sharing):** entregaria a gold a outros domínios.
- **Cópia para tabelas nativas do Redshift:** só se a latência de consulta sobre Iceberg não atender; duplica o dado.

Amazon Athena:

- **Athena SQL (Trino) sobre Iceberg:** serviria se as tabelas fossem V2; o enunciado pede V3.
- **Athena com DuckDB:** a usar quando sair da prévia e chegar a São Paulo; a leitura de tabela governada pelo Lake Formation continuaria sendo um impedimento para os perfis governados.
- **Athena para Apache Spark:** outra forma de notebook Spark; não avaliada.
- **Consulta à trilha do CloudTrail pelo Athena:** é o caminho previsto para os registros de auditoria, se a trilha for ligada.

Outros:

- **Amazon QuickSight:** painéis sobre a gold; só desenho.
- **Amazon EMR com controle de acesso fino:** outro motor que lê V3 e respeita o Lake Formation.

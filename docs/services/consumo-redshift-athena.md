# Consumo: notebook Spark do Glue, Amazon Redshift e Amazon Athena

## Responsabilidade neste projeto

Consumo é a leitura das tabelas gold por quem usa o dado. A regra para qualquer consumidor: ler só **dias fechados**, isto é, cruzar com `controle.fechamento_diario` na etapa `qualidade_gold`. Um dia invalidado mantém os dados antigos nas tabelas até ser refeito, e nada obriga o consumidor a consultar o controle.

Hoje existe um caminho de consumo: um notebook Spark do AWS Glue (sessão interativa), só de leitura. O Amazon Redshift Serverless é o destino desenhado para o consumo analítico em SQL e **ainda não foi criado**. O Amazon Athena não é usado, pelos motivos abaixo.

As tabelas são Iceberg V3, e isso restringe os motores: precisa ser um que leia V3.

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Notebook de consumo | `notebooks/consumption.ipynb` | Sessão interativa do Glue 6.1, 2 workers G.1X, encerrada após 15 minutos sem uso. Toda consulta cruza com os dias fechados |
| Role `saldo-contrato-<ambiente>-consumo-job` | `infra/pipeline/iam.tf` | Role da sessão: lê `silver`, `gold` e `controle`; não grava em nenhuma camada. Acesso por IAM |
| Role `saldo-contrato-<ambiente>-estatisticas` | `infra/pipeline/governance.tf` | Gera estatísticas de coluna das tabelas de consumo, que o Redshift pede para planejar bem consultas em Iceberg: ver [glue-data-catalog.md](glue-data-catalog.md) |
| Perfis de leitura governada | `infra/pipeline/governance.tf` | Roles para quem consome pelo Lake Formation, com restrição por etiqueta e por coluna: ver [lake-formation.md](lake-formation.md) |
| Amazon Redshift Serverless | Nenhum | Não há recurso no Terraform |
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

**Redshift Serverless (desenhado, não criado).** O Redshift lê tabelas Iceberg V3 pelo Glue Data Catalog. O desenho prevê um workgroup com limite de gasto, lendo as tabelas gold sem cópia, com as estatísticas de coluna geradas depois de cada fechamento. Para respeitar a classificação por etiqueta, a leitura entraria por um perfil governado pelo Lake Formation.

**Athena (não usado).**

- O motor atual do Athena (versão 3, baseado em Trino) não lê nem escreve Iceberg V3.
- O Athena com DuckDB, lançado em prévia em 2026-12-01, lê Iceberg V3 com arquivos Parquet. O anúncio lista Norte da Virgínia, Ohio, Oregon, Irlanda e Tóquio: **não está em São Paulo**. Também **não lê tabela governada pelo Lake Formation**.
- Enquanto for prévia e não estiver em `sa-east-1`, o consumo é por Spark ou Redshift. Quando chegar, bastaria um workgroup com DuckDB, sem mudar as tabelas.

Por isso também a conferência em homologação é feita pelo log dos jobs, e não por consulta no Athena.

## Como ver e operar

Abrir o notebook: console do AWS Glue > Notebooks > enviar `notebooks/consumption.ipynb`, escolher a role `saldo-contrato-<ambiente>-consumo-job`. Antes de rodar, trocar `BUCKET_DE_DADOS` pelo bucket de dados do ambiente (saída `bucket_dados` do Terraform). Ao terminar, rodar a última célula (`%stop_session`).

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

## Situação

| Item | Situação |
|---|---|
| Tabelas gold em Iceberg V3 | Gravadas em homologação, com dados fictícios. Em produção não existem: nenhum job rodou |
| Notebook de consumo | Escrito. **Nunca aberto na conta** |
| Role de consumo | Implantada em homologação e em produção; nunca usada |
| Estatísticas de coluna | Role e comando prontos; **nunca executadas** |
| Leitura por perfil governado (Lake Formation) | **Nunca exercitada** |
| Redshift Serverless | **Não criado.** Só desenho |
| Athena | **Não usado.** As limitações acima vêm da documentação e do anúncio da AWS; não foram testadas na conta |
| BI (Amazon QuickSight) | Só desenho |

Nenhuma consulta de consumo foi executada na AWS até aqui. O que se sabe do conteúdo das tabelas em homologação vem do log dos jobs.

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

Glue (sessões e notebooks):

- **Sessão interativa com controle de acesso fino do Lake Formation:** o notebook leria pelo perfil governado, respeitando etiqueta e coluna. Hoje usa a role de consumo, por IAM.

Amazon Redshift:

- **Redshift Serverless lendo o Glue Data Catalog:** é o destino desenhado; falta criar o workgroup e o limite de uso.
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

# AWS Glue Data Catalog

## Responsabilidade neste projeto

O Glue Data Catalog é o catálogo das tabelas Iceberg V3. Os jobs o enxergam pelo nome lógico `glue_catalog`; fora da AWS, o mesmo nome aponta para um catálogo de arquivos, e por isso o código é igual no Docker e no Glue.

Além do registro das tabelas, o catálogo concentra os metadados: a descrição de cada tabela e de cada coluna (dicionário de dados), a linhagem, as estatísticas de coluna e a manutenção automática das tabelas (otimizador). Os resultados das avaliações de qualidade também ficam nele ([glue-data-quality.md](glue-data-quality.md)).

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Databases `bronze`, `silver`, `gold`, `controle` | `infra/pipeline/storage.tf` (`aws_glue_catalog_database.camada`) | Um por camada, com `location_uri` na raiz do bucket da camada (`s3://saldo-contrato-<ambiente>-<camada>-<conta>`); o Iceberg cria cada tabela em `<local do database>/<tabela>`. Os nomes não levam o ambiente: um ambiente por conta |
| Tabelas Iceberg V3 | Criadas pelos jobs, não pelo Terraform: `src/saldo_contrato/iceberg_io.py` (`criar_tabela`, `substituir_tabela`) | `format-version = 3`, `write.distribution-mode = hash`, particionadas pelo dia (ou por `bucket(N, id_transacao)` nas tabelas de ids, em `published_ids.py`; N vem de `baldes_de_id`: 16 por padrão, 512 em produção). `silver.cosif_dominio` não tem partição |
| Descrição de tabela e de coluna | `src/saldo_contrato/data_dictionary.py` | Gravada no catálogo na criação da tabela. Há teste que recusa tabela ou coluna sem descrição. `silver.cosif_dominio` é recriada a cada execução: só a tabela é descrita |
| Linhagem automática | Nativa do Glue 6.1; permissão `glue:PostLineageEvent` em `infra/pipeline/iam.tf` e no limite de permissões (`infra/bootstrap/permissions_boundary.tf`) | A cada escrita, o Spark envia o que deduz do plano: tabelas lidas, tabela gravada e, quando consegue, de quais colunas cada coluna saiu |
| Linhagem declarada | `src/saldo_contrato/lineage.py`, chamada ao fim de cada job de camada | Um evento OpenLineage por job com tudo o que leu e gravou, pela API `PostLineageEvent`. O `boto3` do Glue 6.1 é anterior a essa operação; nesse caso o código faz a chamada direto na API, assinada com as credenciais da role do job (Signature Version 4). Tabela: namespace `arn:aws:glue:<região>:<conta>`, nome `table/<database>/<tabela>`. Pasta: namespace `s3://<bucket>`, nome `/<caminho>` |
| Script de consulta da linhagem | `scripts/aws/show_lineage.py` | Sobe pelos nós de origem (`get-lineage-node`) e imprime o caminho em texto e em Mermaid. Só lê |
| Role `saldo-contrato-<ambiente>-estatisticas` | `infra/pipeline/governance.tf` | Assumida pelo Glue para gerar estatísticas de coluna das camadas `silver` e `gold` |
| Otimizador de tabelas (`aws_glue_catalog_table_optimizer`) e role `saldo-contrato-<ambiente>-otimizador` | `infra/pipeline/governance.tf`, variável `tabelas_criadas` | Retenção de snapshots (7 dias, mantendo ao menos 1) e remoção de arquivos órfãos (3 dias) nas 13 tabelas do pipeline; compactação em 5 delas. São 31 otimizadores. Só é criado com `tabelas_criadas = true` |
| Esquemas externos do Redshift de consumo | `infra/pipeline/consumption.tf` | Apontam para os databases `gold` e `controle` do catálogo; o Redshift lê as tabelas sem cópia: ver [consumo-redshift-athena.md](consumo-redshift-athena.md) |

Tabelas do pipeline:

| Database | Tabelas |
|---|---|
| `bronze` | `lancamento_raw`, `lancamento_rejeitado` |
| `silver` | `lancamento`, `lancamento_quarentena`, `dq_metricas`, `cosif_dominio`, `id_publicado`, `id_candidato` |
| `gold` | `saldo_contrato_diario`, `saldo_conta_diario`, `classificacao_cosif`, `reconciliacao_agencia` |
| `controle` | `fechamento_diario` |

Tabelas com compactação: `bronze.lancamento_raw`, `silver.lancamento`, `silver.id_publicado`, `gold.saldo_contrato_diario` e `controle.fechamento_diario`.

Por que duas linhagens: a captura automática não é completa. Quando o DataFrame gravado vem de um cache, ou quando a tabela lida é a mesma que será gravada, parte das origens não aparece. A declaração do job cobre esses pontos, e os dois caminhos formam um grafo só. Falha ao publicar a linhagem vira aviso no log (`linhagem_nao_publicada`) e não derruba o job.

Cuidado com a permissão: `glue:PostLineageEvent` não aceita restrição por recurso. Com um ARN no limite de permissões no lugar de `*`, o Glue nega o envio e descarta os eventos sem derrubar o job. Há teste de plano para isso.

O acesso de consumo às tabelas é governado pelo Lake Formation: ver [lake-formation.md](lake-formation.md).

## Como ver e operar

Listar tabelas e ver uma tabela (schema, descrições, local dos metadados):

```bash
aws glue get-tables --database-name gold --query 'TableList[].Name' --profile <perfil>
aws glue get-table --database-name gold --name saldo_contrato_diario --profile <perfil>
```

Linhagem de uma tabela:

```bash
python3 scripts/aws/show_lineage.py gold.saldo_conta_diario --perfil <perfil>
aws glue get-lineage-node --identifier arn:aws:glue:sa-east-1:<conta>:table/gold/saldo_conta_diario --profile <perfil>
```

No console: AWS Glue > Data Catalog > Tables > a tabela > aba *Lineage*.

Linhagem também por SQL (opcional, uma vez por conta, por quem administra):

```bash
aws glue put-data-catalog-export-configuration --lineage S3TablesExport=ENABLED --profile <perfil>
```

Gerar estatísticas de coluna depois de um fechamento:

```bash
aws glue start-column-statistics-task-run --database-name gold --table-name saldo_contrato_diario \
  --role <saída role_de_estatisticas do Terraform> --profile <perfil>
aws glue get-column-statistics-task-runs --database-name gold --table-name saldo_contrato_diario \
  --query 'ColumnStatisticsTaskRuns[0].[Status,DPUSeconds,ErrorMessage]' --profile <perfil>
```

A tarefa é cobrada por DPU e, em tabela Iceberg, lê a tabela inteira. O resultado aparece na aba *Column statistics* da tabela.

Otimizador (depois de ligado):

```bash
aws glue list-table-optimizer-runs --catalog-id <conta> --database-name silver --table-name lancamento --type compaction --profile <perfil>
```

Versões de uma tabela (snapshots Iceberg), pelo Spark: `SELECT snapshot_id, committed_at, operation FROM glue_catalog.gold.saldo_contrato_diario.snapshots`.

## Situação

| Item | Situação |
|---|---|
| Databases | Implantados em homologação e em produção |
| Tabelas Iceberg V3 com descrições | Criadas pelos jobs em homologação, inclusive as duas tabelas de ids (`silver.id_publicado` e `silver.id_candidato`); formato V3 e comentários conferidos no catálogo. Com um bucket por camada, as 13 tabelas foram recriadas e cada uma tem o local no bucket da sua camada (conferido no catálogo); dias fechados hoje: 2026-12-12 e 2026-12-13. Em produção não há tabela: nenhum job rodou. As medições de volume citadas foram feitas quando as camadas eram pastas de um bucket único; a divisão em um bucket por camada foi aplicada em homologação em 2026-12-09 e exercitada com dois dias fictícios de 200 mil linhas (2026-12-12 e 2026-12-13) |
| Linhagem automática | Nas primeiras execuções os eventos eram negados pelo limite de permissões e descartados. Depois da correção na base de homologação, nenhum evento foi descartado. Sozinha, a captura automática registrou `landing/cosif_dominio → silver_job → silver.lancamento → gold_job → gold.saldo_conta_diario` (e `gold.saldo_contrato_diario → gold_job`), mas **não** bronze → silver nem a origem de `gold.saldo_contrato_diario` (leitura de DataFrame em cache) |
| Linhagem declarada | **Publicada em homologação.** Na primeira execução de 32 milhões de linhas não saiu: o `boto3` do Glue 6.1 é anterior à operação (`'Glue' object has no attribute 'post_lineage_event'`). Com a chamada assinada direto na API, os três jobs registraram `linhagem_publicada` |
| Caminho de ponta a ponta no catálogo | **Visto em homologação:** `bronze_job → bronze.lancamento_raw → silver_job → silver.lancamento → gold_job → gold.saldo_contrato_diario`, com `silver.cosif_dominio` e as tabelas de ids |
| Correção do limite de permissões para a linhagem | Aplicada em homologação. **Não aplicada na base de produção** |
| Exportação da linhagem para SQL | Comando documentado. Não há registro de que tenha sido executado |
| Estatísticas de coluna | Executadas em homologação em 2026-12-09, na tabela `gold.reconciliacao_agencia` (Iceberg V3): a tarefa terminou em menos de 2 minutos, com 154 DPU-s, e as estatísticas ficaram no catálogo (por exemplo, 5 dias distintos em `dt_referencia`). As outras tabelas de consumo ainda não têm estatísticas. Em produção a role chega na promoção desta versão para a `main`; a permissão correspondente já está no limite, na base |
| Otimizador de tabelas | Escrito. **Desligado nos dois ambientes** (`tabelas_criadas = false`); nunca exercitado sobre tabelas V3. Em homologação fica desligado de propósito |
| Leitura do catálogo pelo Redshift de consumo | Exercitada em homologação nos databases `gold` e `controle`. O Redshift não lê tipos complexos em tabelas V3: `silver.lancamento_quarentena` (coluna `motivos_rejeicao`, uma lista) não é consultável por ele |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Crawlers e classificadores:** descobrem schema a partir dos arquivos. As tabelas aqui nascem com schema explícito.
- **Glue Schema Registry:** versiona schemas de eventos; não há fluxo de eventos.
- **Catálogo federado e acesso entre contas:** o desenho de homologação lendo produção sem copiar usaria isso; está só no desenho.
- **Visões do Data Catalog (multi-dialeto):** serviriam para expor só dias fechados a quem consome; hoje o filtro é um join com a tabela de controle.
- **Geração automática e agendada de estatísticas de coluna:** hoje a tarefa é disparada à mão.
- **Política de recurso do catálogo:** o controle de acesso é por IAM e Lake Formation.
- **Glossário de negócio e produtos de dados (Amazon SageMaker Catalog):** listado como evolução.

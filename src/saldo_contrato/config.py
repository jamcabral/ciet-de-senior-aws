"""Configuração da sessão Spark e do catálogo Iceberg.

O código do pipeline só conhece o nome lógico do catálogo (``glue_catalog``).
O que muda entre ambientes é a implementação por trás desse nome:

- ``local``: catálogo de arquivos (tipo ``hadoop``) numa pasta do contêiner.
- ``aws``: AWS Glue Data Catalog, com os dados no S3.

Assim, os mesmos jobs rodam no Docker e no Glue sem alteração.
"""

from pyspark.sql import SparkSession

CATALOGO = "glue_catalog"
FUSO_HORARIO = "America/Sao_Paulo"
AMBIENTES = ("local", "aws")


# Faz o Spark cruzar balde a balde duas tabelas Iceberg divididas do mesmo jeito, sem embaralhar
# (storage-partitioned join). Usado na unicidade global de id_transacao (published_ids.py).
CONFIGURACAO_DE_BALDES = {
    "spark.sql.sources.v2.bucketing.enabled": "true",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled": "true",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
}


def criar_spark(nome_app: str, ambiente: str, warehouse: str) -> SparkSession:
    """Cria a sessão Spark com Iceberg habilitado e o catálogo do ambiente pedido.

    ``ambiente`` e ``warehouse`` são obrigatórios e explícitos: não há valor padrão, para que
    um job no Glue nunca suba por engano com o catálogo local.

    Deve ser a primeira sessão do processo: ``spark.sql.extensions`` é configuração estática
    e seria ignorada se já existisse uma sessão.
    """
    if ambiente not in AMBIENTES:
        raise ValueError(f"Ambiente inválido: {ambiente!r} (use 'local' ou 'aws').")
    if not (warehouse or "").strip():
        raise ValueError("Informe o warehouse (pasta local ou s3://bucket/prefixo) das tabelas Iceberg.")

    prefixo = f"spark.sql.catalog.{CATALOGO}"
    construtor = (
        SparkSession.builder.appName(nome_app)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(prefixo, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{prefixo}.warehouse", warehouse)
        # Fuso fixo: o resultado não depende de onde o job roda.
        .config("spark.sql.session.timeZone", FUSO_HORARIO)
        # Modo ANSI fixo (já é o padrão do Spark 4, desde o Glue 6.0): estouro numa soma da gold falha
        # o job. Desligado, a soma viraria nulo em silêncio.
        .config("spark.sql.ansi.enabled", "true")
    )

    if ambiente == "aws":
        construtor = construtor.config(
            f"{prefixo}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"
        ).config(f"{prefixo}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    else:
        construtor = (
            construtor.master("local[*]")
            .config(f"{prefixo}.type", "hadoop")
            # Volume pequeno: o padrão de 200 partições de shuffle só criaria tarefas vazias.
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", "false")
            # Sem barra de progresso: ela sairia misturada às linhas de log JSON do job.
            .config("spark.ui.showConsoleProgress", "false")
        )

    for chave, valor in CONFIGURACAO_DE_BALDES.items():
        construtor = construtor.config(chave, valor)

    spark = construtor.getOrCreate()
    if ambiente == "local":
        # Na primeira execução o catálogo de arquivos emite avisos longos e inofensivos
        # (tabela ainda sem histórico); só erros interessam no terminal.
        spark.sparkContext.setLogLevel("ERROR")
    return spark

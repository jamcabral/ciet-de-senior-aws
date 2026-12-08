"""Silver: lançamentos válidos e tipados, quarentena dos reprovados e métricas de qualidade."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from saldo_contrato.quality_rules import REGRAS
from saldo_contrato.schemas import CAMPOS_ORIGEM, COLUNA_PARTICAO

_LINHAGEM = "_run_id STRING, _arquivo_origem STRING, _processado_em TIMESTAMP"

DDL_SILVER = f"""
    id_transacao STRING, id_contrato STRING, id_conta STRING, cod_agencia STRING,
    tipo_contrato STRING, tipo_lancamento STRING,
    valor_lancamento DECIMAL(18,2),
    dt_lancamento TIMESTAMP, dt_processamento DATE, cod_cosif STRING, flag_estorno BOOLEAN,
    id_lote STRING, {_LINHAGEM}
"""

# Quarentena: os 12 campos em texto, como chegaram, mais a partição (dia da execução) e os motivos.
DDL_QUARENTENA = (
    ", ".join(f"{c} STRING" for c in CAMPOS_ORIGEM)
    + f", {COLUNA_PARTICAO} DATE, motivos_rejeicao ARRAY<STRING>, {_LINHAGEM}"
)

DDL_METRICAS = """
    dt_processamento DATE, regra STRING, linhas_avaliadas BIGINT, linhas_reprovadas BIGINT,
    pct_reprovadas DECIMAL(9,6), linhas_dominio_cosif BIGINT, _run_id STRING, _processado_em TIMESTAMP
"""

TOTAL_QUARENTENA = "total_em_quarentena"


def _linhagem(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn("_run_id", F.lit(run_id)).withColumn("_processado_em", F.current_timestamp())


def validas(classificado: DataFrame, run_id: str) -> DataFrame:
    """Linhas sem nenhuma regra violada, já com os tipos do contrato."""
    df = classificado.filter(F.size("motivos_rejeicao") == 0).select(
        "id_transacao",
        "id_contrato",
        "id_conta",
        "cod_agencia",
        "tipo_contrato",
        "tipo_lancamento",
        F.col("_valor").alias("valor_lancamento"),
        F.col("_dt_lancamento").alias("dt_lancamento"),
        COLUNA_PARTICAO,
        "cod_cosif",
        F.col("_estorno").alias("flag_estorno"),
        "id_lote",
        "_arquivo_origem",
    )
    return _linhagem(df, run_id)


def quarentena(classificado: DataFrame, run_id: str) -> DataFrame:
    """Linhas reprovadas, com os valores originais em texto e a lista de motivos."""
    df = classificado.filter(F.size("motivos_rejeicao") > 0).select(
        *CAMPOS_ORIGEM, COLUNA_PARTICAO, "motivos_rejeicao", "_arquivo_origem"
    )
    return _linhagem(df, run_id)


def contar(classificado: DataFrame) -> dict[str, int]:
    """Numa única passada: total de linhas, total em quarentena e reprovadas por regra."""
    por_regra = [
        F.count(F.when(F.array_contains("motivos_rejeicao", regra), 1)).alias(regra) for regra in REGRAS
    ]
    linha = classificado.agg(
        F.count(F.lit(1)).alias("linhas_avaliadas"),
        F.count(F.when(F.size("motivos_rejeicao") > 0, 1)).alias(TOTAL_QUARENTENA),
        *por_regra,
    ).first()
    return linha.asDict()


def variacao_de_volume(spark, tabela_metricas: str, dia: date, avaliadas: int) -> float | None:
    """Quanto o volume do dia mudou em relação ao último dia anterior processado (0.10 = +10%).

    Um job pode terminar com sucesso sobre um arquivo pela metade ou em dobro: a variação do
    volume é o sinal disso. Lê só a tabela de métricas (uma linha por dia e regra). Devolve None
    quando não há dia anterior com que comparar.
    """
    anterior = (
        spark.table(tabela_metricas)
        .filter((F.col(COLUNA_PARTICAO) < F.lit(dia)) & (F.col("regra") == TOTAL_QUARENTENA))
        .orderBy(F.col(COLUNA_PARTICAO).desc())
        .select("linhas_avaliadas")
        .first()
    )
    if not anterior or not anterior[0]:
        return None
    return round(avaliadas / anterior[0] - 1, 6)


def metricas(contagem: dict[str, int], linhas_cosif: int, dia: date, run_id: str, spark) -> DataFrame:
    """Uma linha por regra (e uma do total em quarentena) para a tabela de métricas.

    ``linhas_dominio_cosif`` registra o tamanho do domínio usado na avaliação do dia.
    """
    avaliadas = contagem["linhas_avaliadas"]
    linhas = [(dia, regra, avaliadas, contagem[regra]) for regra in (*REGRAS, TOTAL_QUARENTENA)]
    df = (
        spark.createDataFrame(
            linhas, "dt_processamento DATE, regra STRING, linhas_avaliadas BIGINT, linhas_reprovadas BIGINT"
        )
        .withColumn(
            # try_divide: com zero linhas avaliadas a fração é nula; no modo ANSI a divisão falharia.
            "pct_reprovadas",
            F.try_divide(F.col("linhas_reprovadas"), F.col("linhas_avaliadas")).cast("decimal(9,6)"),
        )
        .withColumn("linhas_dominio_cosif", F.lit(linhas_cosif).cast("bigint"))
    )
    return _linhagem(df, run_id)

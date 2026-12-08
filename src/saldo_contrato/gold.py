"""Gold: saldos por contrato e por conta, classificação COSIF e reconciliação por agência.

É a única camada com regra de negócio: a convenção de sinal do saldo. Todas as tabelas partem
do mesmo ``com_sinal``, então a regra tem uma definição só.
"""

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Convenção de sinal: o que aumenta o saldo soma, o que diminui subtrai.
SINAL_LANCAMENTO = {"CREDITO": 1, "JUROS": 1, "DEBITO": -1, "TARIFA": -1, "IOF": -1}

PARTICAO = "dt_referencia"
VALOR = "DECIMAL(18,2)"

DDL_SALDO_CONTRATO = f"""
    {PARTICAO} DATE, id_contrato STRING, id_conta STRING,
    vl_creditos {VALOR}, vl_debitos {VALOR}, vl_movimento_dia {VALOR}, vl_saldo_acumulado {VALOR},
    qt_lancamentos BIGINT, _run_id STRING, _processado_em TIMESTAMP
"""
DDL_SALDO_CONTA = f"""
    {PARTICAO} DATE, id_conta STRING, qt_contratos BIGINT,
    vl_creditos {VALOR}, vl_debitos {VALOR}, vl_movimento_dia {VALOR}, vl_saldo_acumulado {VALOR},
    qt_lancamentos BIGINT, _run_id STRING, _processado_em TIMESTAMP
"""
DDL_CLASSIFICACAO_COSIF = f"""
    {PARTICAO} DATE, tipo_contrato STRING, cod_cosif STRING, descricao_cosif STRING, natureza STRING,
    tipo_contrato_associado STRING, flag_aderente_dominio BOOLEAN,
    vl_bruto {VALOR}, vl_liquido {VALOR}, qt_lancamentos BIGINT, _run_id STRING, _processado_em TIMESTAMP
"""
DDL_RECONCILIACAO_AGENCIA = f"""
    {PARTICAO} DATE, cod_agencia STRING,
    vl_total_creditos {VALOR}, vl_total_debitos {VALOR}, vl_diferenca {VALOR},
    qt_lancamentos BIGINT, qt_estornos BIGINT, _run_id STRING, _processado_em TIMESTAMP
"""


def valor_assinado() -> Column:
    """Efeito do lançamento no saldo: sinal do tipo, invertido quando é estorno.

    Um estorno desfaz um lançamento do mesmo tipo: o estorno de um DÉBITO devolve o valor
    (soma) e o estorno de um CRÉDITO o retira (subtrai).
    """
    sinais = F.create_map(*[F.lit(x) for par in SINAL_LANCAMENTO.items() for x in par])
    sinal = sinais[F.col("tipo_lancamento")] * F.when(F.col("flag_estorno"), -1).otherwise(1)
    return (F.col("valor_lancamento") * sinal).cast("decimal(18,2)")


def com_sinal(silver_dia: DataFrame) -> DataFrame:
    return silver_dia.withColumn("valor_assinado", valor_assinado())


def _medidas() -> list[Column]:
    """Créditos = tudo que aumentou o saldo; débitos = tudo que diminuiu (em valor positivo)."""
    assinado = F.col("valor_assinado")
    return [
        F.sum(F.when(assinado > 0, assinado).otherwise(0)).cast("decimal(18,2)").alias("vl_creditos"),
        F.sum(F.when(assinado < 0, -assinado).otherwise(0)).cast("decimal(18,2)").alias("vl_debitos"),
        F.sum(assinado).cast("decimal(18,2)").alias("vl_movimento_dia"),
        F.count(F.lit(1)).alias("qt_lancamentos"),
    ]


def movimento_por_contrato(lancamentos: DataFrame) -> DataFrame:
    return lancamentos.groupBy("id_contrato", "id_conta").agg(*_medidas())


def saldo_por_contrato(movimento: DataFrame, saldo_anterior: DataFrame, dia: date) -> DataFrame:
    """Posição de todos os contratos no dia: saldo anterior + movimento do dia.

    Full outer join: contrato sem movimento no dia mantém o saldo (movimento 0); contrato novo
    começa do zero. Depende só do saldo do último dia fechado e do movimento do dia, por isso
    reexecutar dá o mesmo resultado.
    """
    anterior = saldo_anterior.select(
        "id_contrato", "id_conta", F.col("vl_saldo_acumulado").alias("_saldo_anterior")
    )
    zero = F.lit(0).cast("decimal(18,2)")
    return anterior.join(movimento, ["id_contrato", "id_conta"], "full_outer").select(
        F.lit(dia).alias(PARTICAO),
        "id_contrato",
        "id_conta",
        F.coalesce("vl_creditos", zero).alias("vl_creditos"),
        F.coalesce("vl_debitos", zero).alias("vl_debitos"),
        F.coalesce("vl_movimento_dia", zero).alias("vl_movimento_dia"),
        (F.coalesce("_saldo_anterior", zero) + F.coalesce("vl_movimento_dia", zero))
        .cast("decimal(18,2)")
        .alias("vl_saldo_acumulado"),
        F.coalesce("qt_lancamentos", F.lit(0)).alias("qt_lancamentos"),
    )


def saldo_por_conta(saldo_contrato: DataFrame) -> DataFrame:
    """Agrega todos os contratos de cada conta."""

    def soma(coluna):
        return F.sum(coluna).cast("decimal(18,2)").alias(coluna)

    return saldo_contrato.groupBy(PARTICAO, "id_conta").agg(
        F.count(F.lit(1)).alias("qt_contratos"),
        soma("vl_creditos"),
        soma("vl_debitos"),
        soma("vl_movimento_dia"),
        soma("vl_saldo_acumulado"),
        F.sum("qt_lancamentos").alias("qt_lancamentos"),
    )


def classificacao_cosif(lancamentos: DataFrame, cosif: DataFrame, dia: date) -> DataFrame:
    """Classificação contábil COSIF por tipo de contrato.

    ``flag_aderente_dominio`` diz se o tipo de contrato do lançamento é o que o domínio COSIF
    associa àquele código. É informativo: na amostra a maioria não coincide, então não bloqueia.
    """
    # Broadcast: domínio com poucas linhas; evita o shuffle dos lançamentos para o join.
    descricao = F.col("descricao").alias("descricao_cosif")
    dominio = F.broadcast(cosif.select("cod_cosif", descricao, "natureza", "tipo_contrato_associado"))
    return (
        lancamentos.join(dominio, "cod_cosif", "left")
        .groupBy("tipo_contrato", "cod_cosif", "descricao_cosif", "natureza", "tipo_contrato_associado")
        .agg(
            F.sum("valor_lancamento").cast("decimal(18,2)").alias("vl_bruto"),
            F.sum("valor_assinado").cast("decimal(18,2)").alias("vl_liquido"),
            F.count(F.lit(1)).alias("qt_lancamentos"),
        )
        .withColumn("flag_aderente_dominio", F.col("tipo_contrato") == F.col("tipo_contrato_associado"))
        .withColumn(PARTICAO, F.lit(dia))
    )


def reconciliacao_por_agencia(lancamentos: DataFrame, dia: date) -> DataFrame:
    """Total de débitos x créditos por agência; a diferença é o movimento líquido da agência."""
    creditos, debitos, liquido, quantidade = _medidas()
    return (
        lancamentos.groupBy("cod_agencia")
        .agg(
            creditos.alias("vl_total_creditos"),
            debitos.alias("vl_total_debitos"),
            liquido.alias("vl_diferenca"),
            quantidade,
            F.count(F.when(F.col("flag_estorno"), 1)).alias("qt_estornos"),
        )
        .withColumn(PARTICAO, F.lit(dia))
    )


def totais(df: DataFrame, valor: str, quantidade: str = "qt_lancamentos") -> tuple:
    """(soma do valor, soma da quantidade) de uma tabela — usados nos totais de controle."""
    linha = df.agg(F.coalesce(F.sum(valor), F.lit(0)), F.coalesce(F.sum(quantidade), F.lit(0))).first()
    return linha[0], linha[1]

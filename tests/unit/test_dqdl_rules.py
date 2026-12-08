"""Regras do AWS Glue Data Quality da silver (src/saldo_contrato/rules/silver.dqdl).

O serviço só roda na AWS. O que dá para provar aqui é a consulta SQL da regra de data, que é
Spark SQL: ela tem de dar o mesmo resultado no fuso de Brasília e em UTC, porque não se controla
o fuso de quem avalia.
"""

import re
from datetime import date

import pytest

from saldo_contrato import dqdl

DIA = date(2026, 8, 20)


def _consulta_da_regra_de_data() -> str:
    regras = re.findall(r'CustomSql "(select [^"]+)" = 0', dqdl.ler_regras("silver"))
    assert len(regras) == 1, "esperada uma única regra CustomSql no conjunto de regras"
    return regras[0]


@pytest.fixture
def lancamentos(spark):
    """Cinco lançamentos do dia 20, criados no fuso de Brasília; só o último é do dia seguinte."""
    horarios = [
        "2026-08-19 08:00:00",
        "2026-08-20 00:00:00",
        "2026-08-20 21:00:00",  # em UTC já é dia 21
        "2026-08-20 23:59:59",  # em UTC já é dia 21
        "2026-08-21 00:00:00",  # o único com data posterior ao processamento
    ]
    df = spark.createDataFrame([(h, DIA) for h in horarios], "texto STRING, dt_processamento DATE")
    df = df.selectExpr("cast(texto as timestamp) as dt_lancamento", "dt_processamento")
    df.localCheckpoint().createOrReplaceTempView("primary")  # materializa no fuso de Brasília
    yield
    spark.catalog.dropTempView("primary")


@pytest.mark.parametrize("fuso", ["America/Sao_Paulo", "UTC", "Asia/Tokyo"])
def test_regra_de_data_do_dqdl_nao_depende_do_fuso_de_quem_avalia(spark, lancamentos, fuso):
    original = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", fuso)
    try:
        assert spark.sql(_consulta_da_regra_de_data()).first()[0] == 1
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)


def test_regra_de_data_do_dqdl_nao_estoura_depois_de_2038(spark):
    """Em inteiro de 32 bits, os segundos desde 1970 estouram em janeiro de 2038 (a retenção é de 15 anos)."""
    df = spark.createDataFrame(
        [("2040-03-10 23:59:59", date(2040, 3, 10)), ("2040-03-11 00:00:00", date(2040, 3, 10))],
        "texto STRING, dt_processamento DATE",
    ).selectExpr("cast(texto as timestamp) as dt_lancamento", "dt_processamento")
    df.createOrReplaceTempView("primary")
    try:
        assert spark.sql(_consulta_da_regra_de_data()).first()[0] == 1
    finally:
        spark.catalog.dropTempView("primary")


def test_a_comparacao_por_to_date_dependeria_do_fuso(spark, lancamentos):
    """Por que a regra não usa to_date(): em UTC, os lançamentos da noite viram o dia seguinte."""
    ingenua = "select count(*) from primary where to_date(dt_lancamento) > dt_processamento"
    original = spark.conf.get("spark.sql.session.timeZone")
    assert spark.sql(ingenua).first()[0] == 1
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        assert spark.sql(ingenua).first()[0] == 3
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)


def test_dominios_do_dqdl_sao_os_do_codigo():
    from saldo_contrato import gold, quality_rules

    texto = dqdl.ler_regras("silver")
    for coluna, esperado in (
        ("tipo_contrato", quality_rules.TIPOS_CONTRATO),
        ("tipo_lancamento", gold.SINAL_LANCAMENTO),
    ):
        lista = re.search(rf'ColumnValues "{coluna}" in \[([^\]]+)\]', texto).group(1)
        assert set(re.findall(r'"([^"]+)"', lista)) == set(esperado)

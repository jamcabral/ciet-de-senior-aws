from datetime import date

import pytest

from saldo_contrato.iceberg_io import criar_tabela, nome_tabela, sobrescrever_dia, versao_formato

ESQUEMA = "id STRING, dt_processamento DATE"
DIA_1 = date(2026, 8, 20)
DIA_2 = date(2026, 8, 21)


@pytest.fixture
def tabela(spark, request):
    nome = nome_tabela("teste_io", request.node.name)
    criar_tabela(spark, nome, ESQUEMA, "dt_processamento")
    yield nome
    spark.sql(f"DROP TABLE {nome} PURGE")


def _ids(spark, tabela):
    return sorted((linha["id"], linha["dt_processamento"]) for linha in spark.table(tabela).collect())


def test_tabela_e_criada_em_iceberg_v3(spark, tabela):
    assert versao_formato(spark, tabela) == "3"


def test_reexecutar_o_mesmo_dia_nao_duplica(spark, tabela):
    df = spark.createDataFrame([("a", DIA_1), ("b", DIA_1)], ESQUEMA)
    sobrescrever_dia(df, tabela, "dt_processamento", DIA_1)
    sobrescrever_dia(df, tabela, "dt_processamento", DIA_1)
    assert _ids(spark, tabela) == [("a", DIA_1), ("b", DIA_1)]


def test_sobrescrever_um_dia_preserva_os_outros(spark, tabela):
    sobrescrever_dia(spark.createDataFrame([("a", DIA_1)], ESQUEMA), tabela, "dt_processamento", DIA_1)
    sobrescrever_dia(spark.createDataFrame([("b", DIA_2)], ESQUEMA), tabela, "dt_processamento", DIA_2)
    sobrescrever_dia(spark.createDataFrame([("c", DIA_2)], ESQUEMA), tabela, "dt_processamento", DIA_2)
    assert _ids(spark, tabela) == [("a", DIA_1), ("c", DIA_2)]


def test_reexecucao_com_resultado_vazio_limpa_o_dia(spark, tabela):
    sobrescrever_dia(spark.createDataFrame([("a", DIA_1)], ESQUEMA), tabela, "dt_processamento", DIA_1)
    sobrescrever_dia(spark.createDataFrame([], ESQUEMA), tabela, "dt_processamento", DIA_1)
    assert _ids(spark, tabela) == []


def test_recusa_dia_que_nao_e_date(spark, tabela):
    df = spark.createDataFrame([("a", DIA_1)], ESQUEMA)
    with pytest.raises(TypeError, match="datetime.date"):
        sobrescrever_dia(df, tabela, "dt_processamento", "2026-08-20")


def test_recusa_coluna_de_particao_que_nao_e_date(spark, tabela):
    df = spark.createDataFrame([("a", "2026-08-20")], "id STRING, dt_processamento STRING")
    with pytest.raises(TypeError, match="deve ser DATE"):
        sobrescrever_dia(df, tabela, "dt_processamento", DIA_1)


def test_recusa_linhas_de_outro_dia(spark, tabela):
    df = spark.createDataFrame([("a", DIA_1), ("b", DIA_2)], ESQUEMA)
    with pytest.raises(ValueError, match="fora do dia"):
        sobrescrever_dia(df, tabela, "dt_processamento", DIA_1)
    assert _ids(spark, tabela) == []

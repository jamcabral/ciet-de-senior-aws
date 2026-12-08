"""O avaliador local de DQDL (usado fora da AWS) e os arquivos de regras de cada camada."""

import pytest

from saldo_contrato import dqdl


def _avaliar(spark, linhas, esquema, regra):
    df = spark.createDataFrame(linhas, esquema)
    [(_, aprovada, detalhe)] = dqdl.avaliar(df, f"Rules = [\n    {regra}\n]")
    return aprovada, detalhe


CASOS = [
    ("RowCount > 0", [(1,)], True),
    ("RowCount > 1", [(1,)], False),
    ("ColumnCount = 1", [(1,)], True),
    ("ColumnCount = 2", [(1,)], False),
    ('IsComplete "a"', [(1,), (2,)], True),
    ('IsComplete "a"', [(1,), (None,)], False),
    ('IsPrimaryKey "a"', [(1,), (2,)], True),
    ('IsPrimaryKey "a"', [(1,), (1,)], False),
    ('IsPrimaryKey "a"', [(1,), (None,)], False),
    ('ColumnValues "a" > 0', [(1,), (2,)], True),
    ('ColumnValues "a" > 0', [(1,), (0,)], False),
    ('ColumnValues "a" >= 0', [(1,), (0,)], True),
    ('ColumnValues "a" >= 0', [(-1,)], False),
    ('ColumnValues "a" > 0', [(1,), (None,)], False),  # nulo não atende à regra
    ('CustomSql "select count(*) from primary where a > 5" = 0', [(1,)], True),
    ('CustomSql "select count(*) from primary where a > 5" = 0', [(9,)], False),
]


@pytest.mark.parametrize("regra, linhas, esperado", CASOS)
def test_cada_tipo_de_regra(spark, regra, linhas, esperado):
    assert _avaliar(spark, linhas, "a INT", regra)[0] is esperado


def test_dominio_de_texto_e_chave_composta(spark):
    esquema = "dia STRING, id STRING"
    assert _avaliar(spark, [("d1", "x"), ("d2", "x")], esquema, 'IsPrimaryKey "dia" "id"')[0]
    assert not _avaliar(spark, [("d1", "x"), ("d1", "x")], esquema, 'IsPrimaryKey "dia" "id"')[0]
    assert _avaliar(spark, [("d1", "CC")], esquema, 'ColumnValues "id" in ["CC", "POUP"]')[0]
    aprovada, detalhe = _avaliar(spark, [("d1", "XX"), ("d1", None)], esquema, 'ColumnValues "id" in ["CC"]')
    assert not aprovada and detalhe == "2 fora da regra"


@pytest.mark.parametrize(
    "regra",
    [
        'Completeness "a" > 0.9',
        'ColumnValues "a" < 3',
        'ColumnValues "a" in [1, 2]',
        "DetectAnomalies RowCount",
    ],
)
def test_regra_fora_do_subconjunto_e_recusada(regra):
    """O arquivo e o avaliador local não podem se afastar em silêncio."""
    with pytest.raises(ValueError, match="não conhece"):
        dqdl.separar(f"Rules = [\n    {regra}\n]")


def test_texto_fora_do_formato_e_recusado():
    with pytest.raises(ValueError, match="fora do formato"):
        dqdl.separar('IsComplete "a"')


@pytest.mark.parametrize("camada, regras", [("bronze", 6), ("silver", 15), ("gold", 12)])
def test_os_arquivos_de_regras_sao_lidos_do_pacote_e_cabem_no_avaliador(camada, regras):
    assert len(dqdl.separar(dqdl.ler_regras(camada))) == regras


def test_a_view_temporaria_nao_fica_na_sessao(spark):
    dqdl.avaliar(spark.createDataFrame([(1,)], "a INT"), "Rules = [\n    RowCount > 0\n]")
    assert not spark.catalog.tableExists("primary")


@pytest.mark.parametrize(
    "por_conta, fora_da_curva, media_na_faixa",
    [
        ({"a": 3, "b": 3, "c": 4, "d": 4, "e": 5}, True, True),  # tudo dentro
        ({"a": 3, "b": 3, "c": 4, "d": 4, "e": 4, "f": 4, "g": 5, "h": 9}, False, True),  # h: 9 > 4 + 1,5 x 1
        ({"a": 1, "b": 2, "c": 2, "d": 3}, True, False),  # média 2: abaixo da faixa do enunciado
    ],
)
def test_alerta_de_contratos_por_conta(spark, por_conta, fora_da_curva, media_na_faixa):
    """Cerca de Tukey (Q3 + 1,5 x intervalo interquartil) e média entre 3 e 5."""
    # Uma linha por conta, como em gold.saldo_conta_diario.
    df = spark.createDataFrame(list(por_conta.items()), "id_conta STRING, qt_contratos BIGINT")
    resultado = dqdl.avaliar(df, dqdl.ler_regras("gold", alerta=True))
    assert [aprovada for _, aprovada, _ in resultado] == [fora_da_curva, media_na_faixa]


def test_o_bloco_de_estatisticas_para_anomalias_fica_fora_da_avaliacao_local():
    """Analyzers é do serviço (detecção de anomalias); o avaliador local lê só as regras."""
    texto = 'Rules = [\n    RowCount > 0\n]\n\nAnalyzers = [\n    RowCount,\n    Mean "valor"\n]\n'
    assert dqdl.separar(texto) == ["RowCount > 0"]
    for camada, alerta in (("bronze", False), ("silver", False), ("gold", False), ("gold", True)):
        assert "Analyzers = [" in dqdl.ler_regras(camada, alerta=alerta)


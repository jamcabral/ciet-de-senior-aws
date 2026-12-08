"""Regras de qualidade: cada teste monta poucas linhas e confere os motivos de rejeição."""

from datetime import date

import pytest

from saldo_contrato import quality_rules
from saldo_contrato.schemas import COLUNAS_CONTRATO

DIA = date(2026, 8, 20)
# Formato da bronze: 12 campos em texto (a data original em dt_processamento_origem) + partição.
COLUNAS = (*COLUNAS_CONTRATO, "dt_processamento_origem")
ESQUEMA = ", ".join(f"{c} {'DATE' if c == 'dt_processamento' else 'STRING'}" for c in COLUNAS)


def linha(id_transacao="t1", **alteracoes):
    """Uma linha válida da bronze; ``alteracoes`` troca campos para provocar cada regra."""
    base = {
        "id_transacao": id_transacao,
        "id_contrato": "CTA1-CTR0",
        "id_conta": "CTA1",
        "cod_agencia": "0001",
        "tipo_contrato": "CC",
        "tipo_lancamento": "CREDITO",
        "valor_lancamento": "10.00",
        "dt_lancamento": "2026-08-20 10:00:00",
        "dt_processamento": DIA,
        "cod_cosif": "1.1.1.00.0",
        "flag_estorno": "false",
        "id_lote": "LOTE-1",
        "dt_processamento_origem": "2026-08-20",
    }
    return tuple({**base, **alteracoes}[c] for c in COLUNAS)


@pytest.fixture
def classificar(spark):
    cosif = spark.createDataFrame([("1.1.1.00.0",), ("4.1.1.00.0",)], "cod_cosif STRING")

    def _classificar(linhas, ja_publicados=()):
        historico = spark.createDataFrame([(i,) for i in ja_publicados], "id_transacao STRING")
        df = quality_rules.classificar(spark.createDataFrame(linhas, ESQUEMA), cosif, historico)
        return {r["id_transacao"]: r["motivos_rejeicao"] for r in df.collect()}

    return _classificar


def test_linha_valida_nao_tem_motivos(classificar):
    assert classificar([linha()]) == {"t1": []}


CAMPOS_TEXTO = [c for c in COLUNAS if c not in ("id_transacao", "dt_processamento")]


@pytest.mark.parametrize("campo", CAMPOS_TEXTO)
@pytest.mark.parametrize("vazio", [None, "", "   "])
def test_completude_campo_nulo_vazio_ou_so_espacos(classificar, campo, vazio):
    assert quality_rules.CAMPO_OBRIGATORIO_AUSENTE in classificar([linha(**{campo: vazio})])["t1"]


def test_campo_ausente_nao_e_contado_tambem_como_tipo_invalido(classificar):
    assert classificar([linha(valor_lancamento=None)])["t1"] == [quality_rules.CAMPO_OBRIGATORIO_AUSENTE]


@pytest.mark.parametrize(
    "alteracao",
    [
        {"valor_lancamento": "dez"},
        {"valor_lancamento": "10,00"},
        {"valor_lancamento": "1e3"},
        {"valor_lancamento": "10.123"},
        {"valor_lancamento": "12345678901234567890.00"},  # não cabe em decimal(18,2)
        {"dt_lancamento": "20/08/2026 10:00"},
        {"dt_lancamento": "2026-08-20"},
        {"dt_lancamento": "2026-13-45 10:00:00"},
        {"dt_lancamento": "2026-02-30 10:00:00"},  # dia que não existe
        {"dt_lancamento": "2026-08-20 10:00:00\u2028"},  # separador de linha Unicode no fim
        {"valor_lancamento": "10.00\u2028"},
        {"dt_processamento_origem": "20/08/2026"},
        {"dt_processamento_origem": "2026-02-30"},
        {"flag_estorno": "S"},
        {"flag_estorno": "TRUE"},
        {"tipo_contrato": "FGTS"},
        {"tipo_lancamento": "PIX"},
    ],
)
def test_tipo_ou_dominio_invalido(classificar, alteracao):
    assert classificar([linha(**alteracao)])["t1"] == [quality_rules.TIPO_OU_DOMINIO_INVALIDO]


@pytest.mark.parametrize("valor", ["0.00", "-0.01", "-4996.98"])
def test_valor_nao_positivo(classificar, valor):
    assert classificar([linha(valor_lancamento=valor)])["t1"] == [quality_rules.VALOR_NAO_POSITIVO]


def test_estorno_com_valor_positivo_e_valido(classificar):
    assert classificar([linha(flag_estorno="true")])["t1"] == []


def test_lancamento_no_fim_do_proprio_dia_e_valido(classificar):
    # A armadilha: comparar timestamp com date trataria o dia como 00:00 e reprovaria esta linha.
    assert classificar([linha(dt_lancamento="2026-08-20 23:59:59")])["t1"] == []


def test_lancamento_de_dia_anterior_e_valido(classificar):
    assert classificar([linha(dt_lancamento="2026-08-19 08:00:00")])["t1"] == []


def test_lancamento_com_data_posterior_ao_processamento(classificar):
    motivos = classificar([linha(dt_lancamento="2026-08-22 00:00:00")])["t1"]
    assert motivos == [quality_rules.DATA_LANCAMENTO_FUTURA]


def test_cosif_fora_do_dominio(classificar):
    assert classificar([linha(cod_cosif="9.9.9.99.9")])["t1"] == [quality_rules.COSIF_FORA_DO_DOMINIO]


def test_todas_as_regras_violadas_sao_listadas(classificar):
    motivos = classificar([linha(valor_lancamento="-5.00", cod_cosif="9.9.9.99.9", id_conta="")])["t1"]
    assert motivos == [
        quality_rules.CAMPO_OBRIGATORIO_AUSENTE,
        quality_rules.VALOR_NAO_POSITIVO,
        quality_rules.COSIF_FORA_DO_DOMINIO,
    ]


def test_duplicata_no_dia_mantem_o_lancamento_mais_antigo(spark):
    cosif = spark.createDataFrame([("1.1.1.00.0",)], "cod_cosif STRING")
    vazio = spark.createDataFrame([], "id_transacao STRING")
    linhas = [
        linha("dup", dt_lancamento="2026-08-20 15:00:00", id_lote="tarde"),
        linha("dup", dt_lancamento="2026-08-20 09:00:00", id_lote="manha"),
        linha("dup", dt_lancamento="2026-08-20 12:00:00", id_lote="meio"),
    ]
    df = quality_rules.classificar(spark.createDataFrame(linhas, ESQUEMA), cosif, vazio)
    resultado = {r["id_lote"]: r["motivos_rejeicao"] for r in df.collect()}
    assert resultado == {
        "manha": [],
        "meio": [quality_rules.ID_TRANSACAO_DUPLICADO],
        "tarde": [quality_rules.ID_TRANSACAO_DUPLICADO],
    }


def test_id_ja_publicado_em_dia_anterior_e_duplicata(classificar):
    resultado = classificar([linha("antigo"), linha("novo")], ja_publicados=["antigo"])
    assert resultado == {"antigo": [quality_rules.ID_TRANSACAO_DUPLICADO], "novo": []}


def test_linha_invalida_nao_ocupa_o_id(spark):
    # A ocorrência mais antiga é inválida por outra regra: a válida seguinte fica com o id.
    cosif = spark.createDataFrame([("1.1.1.00.0",)], "cod_cosif STRING")
    vazio = spark.createDataFrame([], "id_transacao STRING")
    linhas = [
        linha("dup", dt_lancamento="2026-08-20 09:00:00", valor_lancamento="-1.00", id_lote="invalida"),
        linha("dup", dt_lancamento="2026-08-20 12:00:00", id_lote="valida"),
    ]
    df = quality_rules.classificar(spark.createDataFrame(linhas, ESQUEMA), cosif, vazio)
    resultado = {r["id_lote"]: r["motivos_rejeicao"] for r in df.collect()}
    assert resultado == {"invalida": [quality_rules.VALOR_NAO_POSITIVO], "valida": []}


def test_desempate_com_mesmo_horario_e_deterministico(spark):
    cosif = spark.createDataFrame([("1.1.1.00.0",)], "cod_cosif STRING")
    vazio = spark.createDataFrame([], "id_transacao STRING")
    linhas = [linha("dup", id_lote="A"), linha("dup", id_lote="B")]  # mesmo dt_lancamento

    def vencedor(ordem):
        df = quality_rules.classificar(spark.createDataFrame(ordem, ESQUEMA), cosif, vazio)
        return [r["id_lote"] for r in df.collect() if r["motivos_rejeicao"] == []]

    assert vencedor(linhas) == vencedor(linhas[::-1])
    assert len(vencedor(linhas)) == 1


def test_historico_com_id_repetido_nao_multiplica_a_linha(classificar, spark):
    cosif = spark.createDataFrame([("1.1.1.00.0",)], "cod_cosif STRING")
    historico = spark.createDataFrame([("antigo",), ("antigo",)], "id_transacao STRING")
    df = quality_rules.classificar(spark.createDataFrame([linha("antigo")], ESQUEMA), cosif, historico)
    assert df.count() == 1


def test_escolha_da_duplicata_nao_depende_de_como_o_spark_divide_os_dados(spark):
    """Mesmo vencedor com os dados em 1, 3 ou 8 partições e em qualquer ordem de chegada."""
    import random

    cosif = spark.createDataFrame([("1.1.1.00.0",)], "cod_cosif STRING")
    vazio = spark.createDataFrame([], "id_transacao STRING")
    # Em cada grupo, dois lançamentos DIFERENTES às 09:00 (lotes "a" e "b"): o empate de horário
    # é resolvido pela ordem dos campos da linha, e tem de dar sempre o mesmo vencedor ("a").
    linhas = [
        linha(f"dup{g}", dt_lancamento=f"2026-08-20 {hora}:00:00", id_lote=f"g{g}-h{hora}{sufixo}")
        for g in range(20)
        for hora, sufixo in (("15", ""), ("09", "b"), ("12", ""), ("09", "a"))
    ]

    def vencedores(dados, particoes):
        df = spark.createDataFrame(dados, ESQUEMA).repartition(particoes)
        classificado = quality_rules.classificar(df, cosif, vazio)
        return sorted(r["id_lote"] for r in classificado.collect() if r["motivos_rejeicao"] == [])

    referencia = vencedores(linhas, 1)
    assert len(referencia) == 20 and all(lote.endswith("h09a") for lote in referencia)
    for semente, particoes in ((1, 3), (2, 8), (3, 8)):
        embaralhadas = linhas[:]
        random.Random(semente).shuffle(embaralhadas)
        assert vencedores(embaralhadas, particoes) == referencia


def test_fracao_de_segundo_em_dt_lancamento_e_valida(classificar):
    # Uma origem Parquet com TIMESTAMP pode trazer milissegundos.
    assert classificar([linha(dt_lancamento="2026-08-20 10:00:00.123")])["t1"] == []


def test_linha_sem_data_de_processamento_nao_ganha_motivo_de_data_futura(classificar):
    motivos = classificar([linha(dt_processamento_origem=None, dt_lancamento="2026-08-21 10:00:00")])["t1"]
    assert motivos == [quality_rules.CAMPO_OBRIGATORIO_AUSENTE]

"""Gold: convenção de sinal, agregações e saldo acumulado, com valores conferíveis à mão."""

from datetime import date
from decimal import Decimal as D

import pytest

from saldo_contrato import gold

DIA = date(2026, 8, 21)
ESQUEMA_SILVER = """
    id_contrato STRING, id_conta STRING, cod_agencia STRING, tipo_contrato STRING,
    tipo_lancamento STRING, valor_lancamento DECIMAL(18,2), cod_cosif STRING, flag_estorno BOOLEAN
"""


def lanc(tipo, valor, estorno=False, contrato="C1", conta="A", agencia="0001", cosif="1.1.1.00.0"):
    return (contrato, conta, agencia, "CC", tipo, D(valor), cosif, estorno)


@pytest.fixture
def silver(spark):
    return lambda linhas: gold.com_sinal(spark.createDataFrame(linhas, ESQUEMA_SILVER))


@pytest.mark.parametrize(
    "tipo, estorno, esperado",
    [
        ("CREDITO", False, "100.00"),
        ("JUROS", False, "100.00"),
        ("DEBITO", False, "-100.00"),
        ("TARIFA", False, "-100.00"),
        ("IOF", False, "-100.00"),
        # Estorno inverte: devolver um débito soma; desfazer um crédito subtrai.
        ("DEBITO", True, "100.00"),
        ("TARIFA", True, "100.00"),
        ("IOF", True, "100.00"),
        ("CREDITO", True, "-100.00"),
        ("JUROS", True, "-100.00"),
    ],
)
def test_convencao_de_sinal(silver, tipo, estorno, esperado):
    assert silver([lanc(tipo, "100.00", estorno)]).first()["valor_assinado"] == D(esperado)


def test_movimento_por_contrato(silver):
    linhas = [lanc("CREDITO", "100.00"), lanc("DEBITO", "30.00"), lanc("TARIFA", "5.00", estorno=True)]
    m = gold.movimento_por_contrato(silver(linhas)).first()
    # Créditos: 100 + 5 (tarifa estornada). Débitos: 30. Movimento: +75.
    assert (m["vl_creditos"], m["vl_debitos"], m["vl_movimento_dia"]) == (D("105.00"), D("30.00"), D("75.00"))
    assert m["qt_lancamentos"] == 3


def test_saldo_acumulado_soma_anterior_mantem_parado_e_inicia_novo(spark, silver):
    anterior = spark.createDataFrame(
        [("C1", "A", D("50.00")), ("C2", "A", D("20.00"))],
        "id_contrato STRING, id_conta STRING, vl_saldo_acumulado DECIMAL(18,2)",
    )
    movimento = gold.movimento_por_contrato(
        silver([lanc("CREDITO", "10.00", contrato="C1"), lanc("DEBITO", "7.00", contrato="C3", conta="B")])
    )
    saldo = gold.saldo_por_contrato(movimento, anterior, DIA)
    resultado = {
        r["id_contrato"]: (r["vl_movimento_dia"], r["vl_saldo_acumulado"], r["qt_lancamentos"])
        for r in saldo.collect()
    }
    assert resultado == {
        "C1": (D("10.00"), D("60.00"), 1),  # tinha 50, entrou 10
        "C2": (D("0.00"), D("20.00"), 0),  # sem movimento: saldo mantido
        "C3": (D("-7.00"), D("-7.00"), 1),  # contrato novo: parte de zero
    }
    assert {r[gold.PARTICAO] for r in saldo.collect()} == {DIA}


def test_saldo_por_conta_agrega_os_contratos(spark, silver):
    vazio = spark.createDataFrame([], "id_contrato STRING, id_conta STRING, vl_saldo_acumulado DECIMAL(18,2)")
    linhas = [
        lanc("CREDITO", "100.00", contrato="C1", conta="A"),
        lanc("DEBITO", "40.00", contrato="C2", conta="A"),
        lanc("CREDITO", "1.00", contrato="C3", conta="B"),
    ]
    saldo_contrato = gold.saldo_por_contrato(gold.movimento_por_contrato(silver(linhas)), vazio, DIA)
    contas = {r["id_conta"]: r for r in gold.saldo_por_conta(saldo_contrato).collect()}
    assert (contas["A"]["qt_contratos"], contas["A"]["vl_saldo_acumulado"]) == (2, D("60.00"))
    assert (contas["B"]["qt_contratos"], contas["B"]["vl_saldo_acumulado"]) == (1, D("1.00"))


def test_reconciliacao_por_agencia(silver):
    linhas = [
        lanc("CREDITO", "100.00", agencia="0001"),
        lanc("DEBITO", "30.00", agencia="0001"),
        lanc("DEBITO", "10.00", estorno=True, agencia="0001"),
        lanc("IOF", "2.00", agencia="0002"),
    ]
    agencias = {r["cod_agencia"]: r for r in gold.reconciliacao_por_agencia(silver(linhas), DIA).collect()}
    a1 = agencias["0001"]
    assert (a1["vl_total_creditos"], a1["vl_total_debitos"], a1["vl_diferenca"]) == (
        D("110.00"),
        D("30.00"),
        D("80.00"),
    )
    assert (a1["qt_lancamentos"], a1["qt_estornos"]) == (3, 1)
    assert agencias["0002"]["vl_diferenca"] == D("-2.00")


def test_classificacao_cosif_por_tipo_de_contrato(spark, silver):
    cosif = spark.createDataFrame(
        [("1.1.1.00.0", "Conta Corrente", "ATIVO", "CC"), ("1.2.1.00.0", "Poupanca", "ATIVO", "POUP")],
        "cod_cosif STRING, descricao STRING, natureza STRING, tipo_contrato_associado STRING",
    )
    linhas = [
        lanc("CREDITO", "100.00", cosif="1.1.1.00.0"),
        lanc("DEBITO", "30.00", cosif="1.1.1.00.0"),
        lanc("CREDITO", "5.00", cosif="1.2.1.00.0"),  # contrato CC com código de poupança
    ]
    classes = {r["cod_cosif"]: r for r in gold.classificacao_cosif(silver(linhas), cosif, DIA).collect()}
    cc = classes["1.1.1.00.0"]
    assert (cc["vl_bruto"], cc["vl_liquido"], cc["qt_lancamentos"]) == (D("130.00"), D("70.00"), 2)
    assert (cc["natureza"], cc["flag_aderente_dominio"]) == ("ATIVO", True)
    assert classes["1.2.1.00.0"]["flag_aderente_dominio"] is False


def test_todo_tipo_de_lancamento_aceito_pela_silver_tem_sinal_definido():
    from saldo_contrato.quality_rules import TIPOS_LANCAMENTO

    assert set(gold.SINAL_LANCAMENTO) == set(TIPOS_LANCAMENTO)


def test_soma_que_nao_cabe_em_decimal_18_2_falha_em_vez_de_gravar_nulo(silver):
    """Decisão da migração para o Glue 6.0: modo ANSI ligado, e estouro na gold interrompe o job."""
    from pyspark.errors import ArithmeticException

    maximo = "9999999999999999.99"
    with pytest.raises(ArithmeticException, match="NUMERIC_VALUE_OUT_OF_RANGE"):
        gold.movimento_por_contrato(silver([lanc("CREDITO", maximo), lanc("CREDITO", maximo)])).collect()

"""O pipeline de ponta a ponta (bronze -> silver -> gold) sobre um cenário pequeno de dois dias."""

from datetime import date
from decimal import Decimal as D

import pytest

from saldo_contrato import control
from tests.integration.conftest import avaliar, carregar_job, ingerir, lancamento

silver_job = carregar_job("silver_job")
gold_job = carregar_job("gold_job")

D1, D2 = "2026-08-20", "2026-08-21"


@pytest.fixture
def dois_dias(cenario):
    cenario.gravar_origem(
        [
            lancamento("a", D1, valor_lancamento="100.00"),
            lancamento("b", D1, valor_lancamento="30.00", tipo_lancamento="DEBITO"),
            lancamento("c", D1, valor_lancamento="8.00", id_contrato="CTA2-CTR0", id_conta="CTA2"),
            lancamento("d", D2, valor_lancamento="5.00", tipo_lancamento="TARIFA"),
            lancamento("e", D2, valor_lancamento="5.00", tipo_lancamento="TARIFA", flag_estorno="true"),
            lancamento("f", D2, valor_lancamento="1.00", cod_agencia="0002"),
        ]
    )
    return cenario


def _ate_silver(c, dia):
    ingerir(c, dia)
    silver_job.executar(c.argv(dia, caminho_cosif=c.caminho_cosif, limite_quarentena="0.9"))
    avaliar(c, dia, "silver")


def _fechar(c, dia):
    gold_job.executar(c.argv(dia))
    avaliar(c, dia, "gold")  # é a avaliação aprovada da gold que fecha o dia


def _dia_completo(c, dia):
    _ate_silver(c, dia)
    _fechar(c, dia)


def _saldos(spark, tabela, chave, dia):
    linhas = spark.table(tabela).filter(f"dt_referencia = DATE'{dia}'").collect()
    return {linha[chave]: (linha["vl_movimento_dia"], linha["vl_saldo_acumulado"]) for linha in linhas}


def test_saldo_acumula_entre_dias_e_o_dia_e_fechado(spark, dois_dias):
    _dia_completo(dois_dias, D1)
    _dia_completo(dois_dias, D2)

    assert _saldos(spark, gold_job.SALDO_CONTRATO, "id_contrato", D1) == {
        "CTA1-CTR0": (D("70.00"), D("70.00")),  # +100 - 30
        "CTA2-CTR0": (D("8.00"), D("8.00")),
    }
    assert _saldos(spark, gold_job.SALDO_CONTRATO, "id_contrato", D2) == {
        "CTA1-CTR0": (D("1.00"), D("71.00")),  # tarifa -5, estorno da tarifa +5, crédito +1
        "CTA2-CTR0": (D("0.00"), D("8.00")),  # sem movimento: saldo mantido
    }
    assert _saldos(spark, gold_job.SALDO_CONTA, "id_conta", D2) == {
        "CTA1": (D("1.00"), D("71.00")),
        "CTA2": (D("0.00"), D("8.00")),
    }
    agencias = spark.table(gold_job.RECONCILIACAO_AGENCIA).filter(f"dt_referencia = DATE'{D2}'").collect()
    assert {a["cod_agencia"]: (a["vl_total_creditos"], a["vl_total_debitos"]) for a in agencias} == {
        "0001": (D("5.00"), D("5.00")),
        "0002": (D("1.00"), D("0.00")),
    }
    assert spark.table(gold_job.CLASSIFICACAO_COSIF).filter(f"dt_referencia = DATE'{D1}'").count() == 1
    assert control.dias_concluidos(spark, control.FECHAMENTO) == {date(2026, 8, 20), date(2026, 8, 21)}


def test_reexecutar_a_gold_nao_altera_o_resultado(spark, dois_dias):
    _dia_completo(dois_dias, D1)
    _dia_completo(dois_dias, D2)
    antes = _saldos(spark, gold_job.SALDO_CONTRATO, "id_contrato", D2)
    gold_job.executar(dois_dias.argv(D2))
    gold_job.executar(dois_dias.argv(D2))
    assert _saldos(spark, gold_job.SALDO_CONTRATO, "id_contrato", D2) == antes
    assert spark.table(gold_job.SALDO_CONTRATO).count() == 4  # 2 contratos x 2 dias


def test_gold_fora_de_ordem_e_bloqueada(spark, dois_dias):
    _ate_silver(dois_dias, D1)
    _ate_silver(dois_dias, D2)
    with pytest.raises(gold_job.ErroDeFechamento, match="2026-08-20"):
        gold_job.executar(dois_dias.argv(D2))
    assert spark.table(gold_job.SALDO_CONTRATO).count() == 0
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()


def test_reprocessar_o_primeiro_dia_reabre_o_segundo_e_exige_refazer_em_ordem(spark, dois_dias):
    _dia_completo(dois_dias, D1)
    _dia_completo(dois_dias, D2)

    # Chega uma correção do dia 1: o crédito de 100 passa a 200.
    dois_dias.gravar_origem(
        [lancamento("a", D1, valor_lancamento="200.00"), lancamento("d", D2, valor_lancamento="5.00")]
    )
    _ate_silver(dois_dias, D1)
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()  # dia 1 e dia 2 reabertos

    _fechar(dois_dias, D1)
    _dia_completo(dois_dias, D2)
    assert _saldos(spark, gold_job.SALDO_CONTRATO, "id_contrato", D2) == {
        "CTA1-CTR0": (D("5.00"), D("205.00"))
    }
    assert control.dias_concluidos(spark, control.FECHAMENTO) == {date(2026, 8, 20), date(2026, 8, 21)}


def test_gold_sem_silver_concluida_e_bloqueada(spark, dois_dias):
    _dia_completo(dois_dias, D1)
    ingerir(dois_dias, D2)
    with pytest.raises(gold_job.ErroDeFechamento, match="Silver de 2026-08-21 não está concluída"):
        gold_job.executar(dois_dias.argv(D2))
    assert control.dias_concluidos(spark, control.FECHAMENTO) == {date(2026, 8, 20)}


def test_gold_nao_fecha_o_dia_sobre_silver_que_falhou_no_meio(spark, dois_dias, monkeypatch):
    _dia_completo(dois_dias, D1)
    # Reprocessamento do dia 1: a silver grava a quarentena e cai antes de gravar as válidas.
    ingerir(dois_dias, D1)
    original = silver_job.sobrescrever_dia

    def cai_na_tabela_silver(df, tabela, coluna, dia):
        if tabela == silver_job.SILVER:
            raise RuntimeError("queda simulada")
        original(df, tabela, coluna, dia)

    monkeypatch.setattr(silver_job, "sobrescrever_dia", cai_na_tabela_silver)
    with pytest.raises(RuntimeError, match="queda simulada"):
        silver_job.executar(dois_dias.argv(D1, caminho_cosif=dois_dias.caminho_cosif))

    with pytest.raises(gold_job.ErroDeFechamento, match="não está concluída"):
        gold_job.executar(dois_dias.argv(D1))
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()


def test_reexecutar_a_gold_mantem_as_quatro_tabelas(spark, dois_dias):
    _dia_completo(dois_dias, D1)

    def foto():
        return {
            t: sorted(str(linha) for linha in spark.table(t).drop("_run_id", "_processado_em").collect())
            for t in (
                gold_job.SALDO_CONTRATO,
                gold_job.SALDO_CONTA,
                gold_job.CLASSIFICACAO_COSIF,
                gold_job.RECONCILIACAO_AGENCIA,
            )  # fmt: skip
        }

    antes = foto()
    gold_job.executar(dois_dias.argv(D1))
    assert foto() == antes


def test_reexecutar_so_a_silver_de_um_dia_fechado_reabre_esse_dia_e_os_seguintes(spark, dois_dias):
    _dia_completo(dois_dias, D1)
    _dia_completo(dois_dias, D2)
    # Sem reingerir a bronze: quem tem de invalidar aqui é a própria silver.
    silver_job.executar(dois_dias.argv(D1, caminho_cosif=dois_dias.caminho_cosif, limite_quarentena="0.9"))
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()
    assert control.dias_concluidos(spark, control.SILVER) == {date(2026, 8, 20)}


def test_gold_que_cai_no_meio_da_reexecucao_reabre_o_dia(spark, dois_dias, monkeypatch):
    _dia_completo(dois_dias, D1)
    _dia_completo(dois_dias, D2)
    original, chamadas = gold_job.sobrescrever_dia, []

    def cai_na_terceira_escrita(df, tabela, coluna, dia):
        chamadas.append(tabela)
        if len(chamadas) == 3:
            raise RuntimeError("queda simulada")
        original(df, tabela, coluna, dia)

    monkeypatch.setattr(gold_job, "sobrescrever_dia", cai_na_terceira_escrita)
    with pytest.raises(RuntimeError, match="queda simulada"):
        gold_job.executar(dois_dias.argv(D1))
    # Tabelas do dia 1 ficaram misturadas: o dia 1 e o dia 2 não podem continuar fechados.
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()

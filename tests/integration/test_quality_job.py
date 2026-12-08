"""O portão de qualidade de cada camada: sem aprovação, a etapa seguinte não roda e o dia não fecha."""

import json
from datetime import date

import pytest

from saldo_contrato import control, quality_gate
from tests.integration.conftest import avaliar, carregar_job, ingerir, lancamento

silver_job = carregar_job("silver_job")
gold_job = carregar_job("gold_job")
qualidade_job = carregar_job("quality_job")

D1, D2 = "2026-08-20", "2026-08-21"
DIA1 = date(2026, 8, 20)


@pytest.fixture
def um_dia(cenario):
    cenario.gravar_origem([lancamento("a", D1, valor_lancamento="100.00"), lancamento("b", D2)])
    return cenario


def _silver(c, dia):
    silver_job.executar(c.argv(dia, caminho_cosif=c.caminho_cosif))


def test_cada_avaliacao_aprovada_libera_a_etapa_seguinte_e_a_da_gold_fecha_o_dia(spark, um_dia, capsys):
    ingerir(um_dia, D1)
    assert control.dias_concluidos(spark, control.QUALIDADE_BRONZE) == {DIA1}
    _silver(um_dia, D1)
    avaliar(um_dia, D1, "silver")
    gold_job.executar(um_dia.argv(D1))
    assert control.dias_concluidos(spark, control.GOLD) == {DIA1}
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()  # gold gravada, dia ainda aberto

    capsys.readouterr()
    avaliar(um_dia, D1, "gold")
    assert control.dias_concluidos(spark, control.FECHAMENTO) == {DIA1}
    eventos = [json.loads(linha) for linha in capsys.readouterr().out.splitlines() if linha.startswith("{")]
    assert [e["evento"] for e in eventos] == [
        "job_iniciado",
        "qualidade_avaliada",
        "alerta_de_qualidade",  # o cenário tem menos de 3 contratos por conta: avisa e não bloqueia
        "dia_fechado",
        "job_concluido",
    ]
    assert eventos[1]["regras"] == 12 and eventos[1]["regras_reprovadas"] == 0


def test_gold_sem_a_silver_avaliada_e_bloqueada(spark, um_dia):
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    with pytest.raises(gold_job.ErroDeFechamento, match="não tem a avaliação de qualidade aprovada"):
        gold_job.executar(um_dia.argv(D1))
    assert spark.table(gold_job.SALDO_CONTRATO).count() == 0  # a tabela é criada, nada é gravado


def test_silver_reprovada_nao_libera_a_gold(spark, um_dia, capsys):
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    # Simula um defeito que as regras do job não pegaram: valor negativo gravado na silver.
    spark.sql(f"UPDATE {silver_job.SILVER} SET valor_lancamento = -1 WHERE id_transacao = 'a'")
    with pytest.raises(quality_gate.QualidadeReprovada, match='ColumnValues "valor_lancamento" > 0'):
        avaliar(um_dia, D1, "silver")
    assert control.dias_concluidos(spark, control.QUALIDADE_SILVER) == set()
    saida = [json.loads(linha) for linha in capsys.readouterr().out.splitlines() if linha.startswith("{")]
    assert saida[-1]["evento"] == "job_falhou" and saida[-2]["regras_reprovadas"] == 1
    with pytest.raises(gold_job.ErroDeFechamento, match="avaliação de qualidade"):
        gold_job.executar(um_dia.argv(D1))


def test_gold_reprovada_nao_fecha_o_dia_e_bloqueia_o_dia_seguinte(spark, um_dia):
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    avaliar(um_dia, D1, "silver")
    gold_job.executar(um_dia.argv(D1))
    spark.sql(f"UPDATE {gold_job.SALDO_CONTRATO} SET vl_movimento_dia = vl_movimento_dia + 1")
    with pytest.raises(quality_gate.QualidadeReprovada, match="CustomSql"):
        avaliar(um_dia, D1, "gold")
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()

    ingerir(um_dia, D2)
    _silver(um_dia, D2)
    avaliar(um_dia, D2, "silver")
    with pytest.raises(gold_job.ErroDeFechamento, match="2026-08-20"):
        gold_job.executar(um_dia.argv(D2))


def test_reavaliacao_reprovada_de_um_dia_fechado_reabre_o_dia(spark, um_dia):
    """Uma tabela alterada por fora dos jobs: a aprovação antiga não pode continuar valendo."""
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    avaliar(um_dia, D1, "silver")
    gold_job.executar(um_dia.argv(D1))
    avaliar(um_dia, D1, "gold")
    assert control.dias_concluidos(spark, control.FECHAMENTO) == {DIA1}
    spark.sql(f"UPDATE {gold_job.SALDO_CONTRATO} SET vl_creditos = -1")
    with pytest.raises(quality_gate.QualidadeReprovada):
        avaliar(um_dia, D1, "gold")
    assert control.dias_concluidos(spark, control.FECHAMENTO) == set()


def test_a_avaliacao_olha_so_o_dia_pedido(spark, um_dia):
    """Um defeito em outro dia não reprova este; o defeito no próprio dia reprova."""
    for dia in (D1, D2):
        ingerir(um_dia, dia)
        _silver(um_dia, dia)
    spark.sql(f"UPDATE {silver_job.SILVER} SET valor_lancamento = -1 WHERE dt_processamento = DATE'{D2}'")
    avaliar(um_dia, D1, "silver")
    with pytest.raises(quality_gate.QualidadeReprovada, match="valor_lancamento"):
        avaliar(um_dia, D2, "silver")


def test_camada_refeita_durante_a_avaliacao_nao_e_aprovada(spark, um_dia, monkeypatch):
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    original = quality_gate.avaliar_local

    def avalia_e_alguem_invalida_a_silver(sessao, camada, dia):
        resultado = original(sessao, camada, dia)
        control.invalidar_a_partir_de(sessao, dia, control.SILVER)  # como faz uma silver disparada à mão
        return resultado

    monkeypatch.setattr(quality_gate, "avaliar_local", avalia_e_alguem_invalida_a_silver)
    with pytest.raises(quality_gate.QualidadeReprovada, match="refeita durante a avaliação"):
        avaliar(um_dia, D1, "silver")
    assert control.dias_concluidos(spark, control.QUALIDADE_SILVER) == set()


def test_camada_regravada_por_outra_execucao_durante_a_avaliacao_nao_e_aprovada(spark, um_dia, monkeypatch):
    """A silver roda de novo e termina enquanto a avaliação acontece: a etapa volta a estar
    concluída, mas por outra execução, e o que foi avaliado já não é o que está na tabela."""
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    original = quality_gate.avaliar_local

    def avalia_e_a_silver_roda_de_novo(sessao, camada, dia):
        resultado = original(sessao, camada, dia)
        _silver(um_dia, D1)
        return resultado

    monkeypatch.setattr(quality_gate, "avaliar_local", avalia_e_a_silver_roda_de_novo)
    with pytest.raises(quality_gate.QualidadeReprovada, match="refeita durante a avaliação"):
        avaliar(um_dia, D1, "silver")
    assert control.dias_concluidos(spark, control.QUALIDADE_SILVER) == set()
    assert control.dias_concluidos(spark, control.SILVER) == {DIA1}


def test_reavaliar_uma_camada_reabre_as_etapas_seguintes(spark, um_dia):
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    avaliar(um_dia, D1, "bronze")  # a bronze pode ter mudado: a silver do dia deixa de valer
    assert control.dias_concluidos(spark, control.SILVER) == set()
    assert control.dias_concluidos(spark, control.QUALIDADE_BRONZE) == {DIA1}


@pytest.mark.parametrize("camada, mensagem", [("silver", "ainda não existe"), ("gold", "ainda não existe")])
def test_avaliar_antes_de_a_camada_existir_falha(um_dia, camada, mensagem):
    ingerir(um_dia, D1)
    with pytest.raises(quality_gate.QualidadeReprovada, match=mensagem):
        avaliar(um_dia, D1, camada)


def test_avaliar_um_dia_que_nao_foi_carregado_falha(spark, um_dia):
    """Sem linhas do dia na tabela não há o que avaliar: o portão não aprova."""
    ingerir(um_dia, D1)
    with pytest.raises(quality_gate.QualidadeReprovada, match="não tem linhas de 2026-08-21"):
        avaliar(um_dia, D2, "bronze")
    assert control.dias_concluidos(spark, control.QUALIDADE_BRONZE) == {DIA1}


def test_avaliar_camada_cuja_etapa_foi_invalidada_falha(spark, um_dia):
    ingerir(um_dia, D1)
    _silver(um_dia, D1)
    control.invalidar_a_partir_de(spark, DIA1, control.SILVER)  # como faz uma silver que cai no meio
    with pytest.raises(
        quality_gate.QualidadeReprovada, match="etapa silver de 2026-08-20 não está concluída"
    ):
        avaliar(um_dia, D1, "silver")


def test_camada_invalida_falha(um_dia):
    with pytest.raises(ValueError, match="--camada"):
        qualidade_job.executar(um_dia.argv(D1, camada="platina"))

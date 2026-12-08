from datetime import date

from saldo_contrato import silver


def test_metricas_com_zero_linhas_avaliadas_tem_fracao_nula(spark):
    """No modo ANSI (Spark 4, Glue 6.0) uma divisão por zero derrubaria o job."""
    contagem = {"linhas_avaliadas": 0, silver.TOTAL_QUARENTENA: 0, **dict.fromkeys(silver.REGRAS, 0)}
    linhas = silver.metricas(contagem, 8, date(2026, 8, 20), "run-1", spark).collect()
    assert len(linhas) == len(silver.REGRAS) + 1
    assert {linha["pct_reprovadas"] for linha in linhas} == {None}

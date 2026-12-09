"""A chamada ao AWS Glue Data Quality, com um cliente simulado (o serviço só existe na AWS)."""

from datetime import date

import pytest

from saldo_contrato import quality_gate


class GlueSimulado:
    def __init__(self, estados, regras=(("RowCount > 0", "PASS"),), ids=("dqresult-1",)):
        self.estados, self.regras, self.ids = list(estados), regras, list(ids)
        self.pedido, self.pedidos, self.alerta_em = None, [], "SUCCEEDED"

    def start_data_quality_ruleset_evaluation_run(self, **pedido):
        self.pedidos.append(pedido)
        if pedido["RulesetNames"][0].endswith("-alerta"):
            return {"RunId": "dqrun-alerta"}
        self.pedido = pedido
        return {"RunId": "dqrun-1"}

    def get_data_quality_ruleset_evaluation_run(self, RunId):
        if RunId == "dqrun-alerta":
            return {"Status": self.alerta_em, "ResultIds": ["dqresult-alerta"]}
        estado = self.estados.pop(0) if len(self.estados) > 1 else self.estados[0]
        return {"Status": estado, "ResultIds": self.ids if estado == "SUCCEEDED" else []}

    def get_data_quality_result(self, ResultId):
        if ResultId == "dqresult-alerta":
            return {
                "RulesetName": "saldo-contrato-hml-gold-alerta",
                "RuleResults": [{"Name": "Rule_1", "Description": "3 violações", "Result": "FAIL"}],
            }
        return {
            "RuleResults": [
                {"Name": f"Rule_{i}", "Description": d, "Result": r} for i, (d, r) in enumerate(self.regras)
            ]
        }


def _avaliar(glue, camada="silver"):
    return quality_gate.avaliar_no_glue(
        glue,
        camada,
        date(2026, 8, 20),
        f"saldo-contrato-hml-{camada}",
        "arn:role/qualidade",
        workers=7,
        dormir=lambda s: None,
    )


def test_pede_a_avaliacao_da_tabela_da_camada_e_devolve_o_resultado_de_cada_regra():
    glue = GlueSimulado(
        ["STARTING", "RUNNING", "SUCCEEDED"], regras=(("RowCount > 0", "PASS"), ("IsComplete x", "FAIL"))
    )
    resultado, alertas = _avaliar(glue, "gold")
    assert glue.pedido == {
        # Só o dia avaliado: o tempo da avaliação não cresce com o histórico da tabela.
        "DataSource": {
            "DataQualityGlueTable": {
                "DatabaseName": "gold",
                "TableName": "saldo_contrato_diario",
                "PreProcessingQuery": (
                    "SELECT * FROM `gold.saldo_contrato_diario` WHERE dt_referencia = DATE'2026-08-20'"
                ),
            }
        },
        "Role": "arn:role/qualidade",
        "RulesetNames": ["saldo-contrato-hml-gold"],  # o serviço aceita um conjunto por avaliação
        "NumberOfWorkers": 7,
        "Timeout": quality_gate.PRAZO_MINUTOS,
        "AdditionalRunOptions": {"CloudWatchMetricsEnabled": True},
    }
    assert [(aprovada) for _, aprovada, _ in resultado] == [True, False]
    with pytest.raises(quality_gate.QualidadeReprovada, match="reprovada em 1 regra"):
        quality_gate.exigir_aprovacao("gold", resultado)


def test_regra_com_erro_conta_como_reprovacao():
    resultado, _ = _avaliar(GlueSimulado(["SUCCEEDED"], regras=(("CustomSql ...", "ERROR"),)))
    with pytest.raises(quality_gate.QualidadeReprovada):
        quality_gate.exigir_aprovacao("silver", resultado)


@pytest.mark.parametrize("estado", ["FAILED", "STOPPED", "TIMEOUT", "RUNNING"])
def test_avaliacao_que_nao_termina_com_sucesso_reprova(estado):
    """RUNNING para sempre: o job desiste depois do prazo, em vez de esperar sem fim."""
    with pytest.raises(quality_gate.QualidadeReprovada, match=f"terminou em {estado}"):
        _avaliar(GlueSimulado([estado]))


def test_avaliacao_sem_resultado_reprova():
    with pytest.raises(quality_gate.QualidadeReprovada, match="sem resultado"):
        _avaliar(GlueSimulado(["SUCCEEDED"], ids=()))
    with pytest.raises(quality_gate.QualidadeReprovada, match="nenhuma regra"):
        _avaliar(GlueSimulado(["SUCCEEDED"], regras=()))


def test_a_consulta_do_dia_usa_a_coluna_de_data_de_cada_camada():
    dia = date(2026, 8, 21)
    assert quality_gate.consulta_do_dia("bronze", dia).endswith(
        "`bronze.lancamento_raw` WHERE dt_processamento = DATE'2026-08-21'"
    )
    assert quality_gate.consulta_do_dia("silver", dia).endswith(
        "`silver.lancamento` WHERE dt_processamento = DATE'2026-08-21'"
    )


def test_tudo_aprovado_nao_levanta():
    resultado, alertas = _avaliar(GlueSimulado(["SUCCEEDED"]), "bronze")
    quality_gate.exigir_aprovacao("bronze", resultado)
    assert alertas == []
    assert _avaliar(GlueSimulado(["SUCCEEDED"]), "silver")[1] == []


def test_alerta_reprovado_vem_separado_e_nao_bloqueia():
    """O conjunto <camada>-alerta vai na mesma avaliação; a reprovação dele não reprova a camada."""
    glue = GlueSimulado(["SUCCEEDED"])
    resultado, alertas = _avaliar(glue, "gold")
    assert [p["RulesetNames"] for p in glue.pedidos] == [
        ["saldo-contrato-hml-gold"],
        ["saldo-contrato-hml-gold-alerta"],
    ]
    # As regras de alerta olham a tabela de saldo por conta, só no dia.
    assert glue.pedidos[1]["DataSource"]["DataQualityGlueTable"] == {
        "DatabaseName": "gold",
        "TableName": "saldo_conta_diario",
        "PreProcessingQuery": (
            "SELECT * FROM `gold.saldo_conta_diario` WHERE dt_referencia = DATE'2026-08-20'"
        ),
    }
    assert alertas == [("Rule_1", False, "3 violações")]
    quality_gate.exigir_aprovacao("gold", resultado)


def test_avaliacao_de_alerta_que_falha_vira_alerta_e_nao_bloqueia():
    glue = GlueSimulado(["SUCCEEDED"])
    glue.alerta_em = "FAILED"
    resultado, alertas = _avaliar(glue, "gold")
    quality_gate.exigir_aprovacao("gold", resultado)
    assert [(nome, aprovada) for nome, aprovada, _ in alertas] == [("saldo-contrato-hml-gold-alerta", False)]


def test_camada_sem_alerta_pede_so_o_conjunto_dela():
    glue = GlueSimulado(["SUCCEEDED"])
    _avaliar(glue, "silver")
    assert [p["RulesetNames"] for p in glue.pedidos] == [["saldo-contrato-hml-silver"]]


def test_no_job_avalia_o_dia_com_as_regras_do_pacote_e_separa_os_alertas(spark, monkeypatch):
    """Motor transform: as mesmas regras DQDL, só as linhas do dia, alerta num contexto próprio."""
    spark.createDataFrame(
        [("2026-08-20", "a", "a-1"), ("2026-08-20", "a", "a-2"), ("2026-08-21", "b", "b-1")],
        "dia STRING, id_conta STRING, id_contrato STRING",
    ).selectExpr("cast(dia as date) as dt_referencia", "id_conta", "id_contrato").createOrReplaceTempView("t")
    monkeypatch.setattr(quality_gate, "nome_tabela", lambda camada, tabela: "t")
    chamadas = []

    def transform(do_dia, regras, contexto):
        chamadas.append((do_dia.count(), regras, contexto))
        return [("RowCount > 0", contexto.endswith("-alerta") is False, "")]

    resultado, alertas = quality_gate.avaliar_no_job(
        spark, "gold", date(2026, 8, 20), "saldo-contrato-hml-gold", transform=transform
    )
    assert [(linhas, contexto) for linhas, _, contexto in chamadas] == [
        (2, "saldo-contrato-hml-gold"),
        (2, "saldo-contrato-hml-gold-alerta"),
    ]
    assert chamadas[0][1] == quality_gate.dqdl.ler_regras("gold")
    assert chamadas[1][1] == quality_gate.dqdl.ler_regras("gold", alerta=True)
    assert resultado == [("RowCount > 0", True, "")] and alertas == [("RowCount > 0", False, "")]


def test_no_job_avaliacao_de_alerta_que_falha_vira_alerta_e_nao_bloqueia(spark, monkeypatch):
    """Motor transform: se a avaliação das regras de alerta levanta erro, o dia não é bloqueado."""
    spark.createDataFrame(
        [("2026-08-20", "a", "a-1")], "dia STRING, id_conta STRING, id_contrato STRING"
    ).selectExpr("cast(dia as date) as dt_referencia", "id_conta", "id_contrato").createOrReplaceTempView("t")
    monkeypatch.setattr(quality_gate, "nome_tabela", lambda camada, tabela: "t")

    def transform(do_dia, regras, contexto):
        if contexto.endswith("-alerta"):
            raise RuntimeError("serviço indisponível")
        return [("RowCount > 0", True, "")]

    dia = date(2026, 8, 20)
    resultado, alertas = quality_gate.avaliar_no_job(spark, "gold", dia, "ctx", transform=transform)
    assert resultado == [("RowCount > 0", True, "")]
    assert alertas == [("ctx-alerta", False, "serviço indisponível")]


def test_no_job_sem_nenhuma_regra_avaliada_reprova(spark, monkeypatch):
    spark.createDataFrame([("2026-08-20",)], "dia STRING").selectExpr(
        "cast(dia as date) as dt_processamento"
    ).createOrReplaceTempView("t")
    monkeypatch.setattr(quality_gate, "nome_tabela", lambda camada, tabela: "t")
    with pytest.raises(quality_gate.QualidadeReprovada, match="nenhuma regra"):
        quality_gate.avaliar_no_job(spark, "silver", date(2026, 8, 20), "ctx", transform=lambda *a: [])


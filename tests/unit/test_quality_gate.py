"""A chamada ao AWS Glue Data Quality, com um cliente simulado (o serviço só existe na AWS)."""

from datetime import date

import pytest

from saldo_contrato import quality_gate


class GlueSimulado:
    def __init__(self, estados, regras=(("RowCount > 0", "PASS"),), ids=("dqresult-1",)):
        self.estados, self.regras, self.ids, self.pedido = list(estados), regras, list(ids), None

    def start_data_quality_ruleset_evaluation_run(self, **pedido):
        self.pedido = pedido
        return {"RunId": "dqrun-1"}

    def get_data_quality_ruleset_evaluation_run(self, RunId):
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
    assert alertas == []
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
        "RulesetNames": ["saldo-contrato-hml-gold", "saldo-contrato-hml-gold-alerta"],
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
    glue = GlueSimulado(["SUCCEEDED"], ids=("dqresult-1", "dqresult-alerta"))
    resultado, alertas = _avaliar(glue, "gold")
    assert glue.pedido["RulesetNames"] == ["saldo-contrato-hml-gold", "saldo-contrato-hml-gold-alerta"]
    assert alertas == [("Rule_1", False, "3 violações")]
    quality_gate.exigir_aprovacao("gold", resultado)


def test_camada_sem_alerta_pede_so_o_conjunto_dela():
    glue = GlueSimulado(["SUCCEEDED"])
    _avaliar(glue, "silver")
    assert glue.pedido["RulesetNames"] == ["saldo-contrato-hml-silver"]

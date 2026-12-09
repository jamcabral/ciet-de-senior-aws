"""Linhagem declarada pelos jobs (PostLineageEvent), com o cliente do Glue simulado."""

import json
from datetime import UTC, date, datetime

from saldo_contrato import lineage
from saldo_contrato.logging_utils import LogJob

DIA = date(2026, 8, 20)


class Glue:
    def __init__(self, erro=None):
        self.eventos, self.erro = [], erro

    def post_lineage_event(self, Event):  # noqa: N803 (nome da API da AWS)
        if self.erro:
            raise self.erro
        self.eventos.append(json.loads(Event))


def _publicar(glue, ambiente="aws"):
    return lineage.publicar(
        LogJob("silver_job", "jr_1", str(DIA)), ambiente, "silver_job", "jr_1", DIA,
        le=["glue_catalog.bronze.lancamento_raw", "s3://dados/landing/cosif_dominio/"],
        grava=["glue_catalog.silver.lancamento", "glue_catalog.controle.fechamento_diario"],
        clientes=lambda: (lambda evento: glue.post_lineage_event(Event=evento), "sa-east-1", "111122223333"),
    )  # fmt: skip


def test_o_evento_identifica_tabelas_e_pastas_como_o_catalogo_espera():
    glue = Glue()
    assert _publicar(glue) is True
    [evento] = glue.eventos
    catalogo = "arn:aws:glue:sa-east-1:111122223333"
    assert evento["eventType"] == "COMPLETE"
    assert evento["job"] == {"namespace": "saldo-contrato", "name": "silver_job"}
    assert evento["inputs"] == [
        {"namespace": catalogo, "name": "table/bronze/lancamento_raw"},
        {"namespace": "s3://dados", "name": "/landing/cosif_dominio"},
    ]
    assert evento["outputs"] == [
        {"namespace": catalogo, "name": "table/silver/lancamento"},
        {"namespace": catalogo, "name": "table/controle/fechamento_diario"},
    ]
    assert evento["schemaURL"].startswith("https://openlineage.io/spec/")


def test_a_mesma_execucao_tem_sempre_o_mesmo_id_e_ele_e_um_uuid():
    a = lineage.montar_evento("gold_job", "jr_9", DIA, [], [], datetime(2026, 8, 21, tzinfo=UTC))
    b = lineage.montar_evento("gold_job", "jr_9", DIA, [], [])
    assert a["run"]["runId"] == b["run"]["runId"] and len(a["run"]["runId"]) == 36
    assert a["eventTime"] == "2026-08-21T00:00:00.000Z"
    assert lineage.montar_evento("gold_job", "jr_10", DIA, [], [])["run"]["runId"] != a["run"]["runId"]


def test_a_pasta_do_dia_fica_de_fora_da_origem():
    assert lineage.pasta_s3("s3://b/landing/fin_contabilidade_saldo_contrato/2026/12/08/") == (
        "s3://b",
        "/landing/fin_contabilidade_saldo_contrato",
    )
    assert lineage.pasta_s3("s3://b/landing/t/dt_processamento=2026-12-08/") == ("s3://b", "/landing/t")
    assert lineage.pasta_s3("s3://b/landing/t/2026-12-08/") == ("s3://b", "/landing/t")
    assert lineage.pasta_s3("s3://b/landing/cosif_dominio/") == ("s3://b", "/landing/cosif_dominio")


def test_fora_da_aws_nao_publica_e_falha_ao_publicar_nao_derruba_o_job(capsys):
    assert _publicar(Glue(), ambiente="local") is False
    assert _publicar(Glue(erro=RuntimeError("AccessDenied"))) is False
    assert "linhagem_nao_publicada" in capsys.readouterr().out

"""Testes de configuração, parâmetros e log (não precisam de Spark)."""

import json
from datetime import date

import pytest

from saldo_contrato.config import criar_spark
from saldo_contrato.logging_utils import LogJob
from saldo_contrato.params import ler_parametros


def test_ambiente_invalido_e_recusado():
    with pytest.raises(ValueError, match="Ambiente inválido"):
        criar_spark("x", "producao", "/tmp/wh")


def test_warehouse_vazio_e_recusado():
    with pytest.raises(ValueError, match="warehouse"):
        criar_spark("x", "local", "")


def test_parametros_por_argumento_ignoram_os_do_glue():
    p = ler_parametros(
        "job",
        extras=("caminho_origem",),
        argv=[
            "--JOB_NAME", "bronze", "--JOB_RUN_ID", "jr_123", "--ambiente", "aws",
            "--warehouse", "s3://b/wh", "--dt_processamento", "2026-08-20", "--caminho_origem", "s3://b/in",
        ],
    )  # fmt: skip
    assert (p.ambiente, p.warehouse, p.run_id, p.caminho_origem) == (
        "aws",
        "s3://b/wh",
        "jr_123",
        "s3://b/in",
    )
    assert p.dt_processamento == date(2026, 8, 20)


def test_parametros_caem_nas_variaveis_de_ambiente(monkeypatch):
    monkeypatch.setenv("SALDO_AMBIENTE", "local")
    monkeypatch.setenv("SALDO_WAREHOUSE", "/tmp/wh")
    p = ler_parametros("job", argv=["--dt_processamento", "2026-08-20"])
    assert (p.ambiente, p.warehouse) == ("local", "/tmp/wh")
    assert len(p.run_id) == 32


@pytest.mark.parametrize(
    "ambiente, warehouse, argv",
    [
        ("", "/tmp/wh", ["--dt_processamento", "2026-08-20"]),  # sem ambiente
        ("local", "", ["--dt_processamento", "2026-08-20"]),  # warehouse vazio
        ("local", "/tmp/wh", []),  # sem dia
        ("local", "/tmp/wh", ["--dt_processamento", "20/08/2026"]),  # dia em formato errado
    ],
)
def test_parametros_obrigatorios(monkeypatch, ambiente, warehouse, argv):
    monkeypatch.setenv("SALDO_AMBIENTE", ambiente)
    monkeypatch.setenv("SALDO_WAREHOUSE", warehouse)
    with pytest.raises(SystemExit) as saida:
        ler_parametros("job", argv=argv)
    assert saida.value.code != 0


def test_log_e_json_com_contexto_e_campos_fixos_protegidos(capsys):
    log = LogJob("teste_log", "run-1", "2026-08-20")
    log.info("leitura_concluida", linhas=10, nivel="FALSO", ts="FALSO")
    evento = json.loads(capsys.readouterr().out.strip())
    assert evento["evento"] == "leitura_concluida"
    assert (evento["job"], evento["run_id"]) == ("teste_log", "run-1")
    assert evento["dt_processamento"] == "2026-08-20"
    assert evento["linhas"] == 10
    assert evento["nivel"] == "INFO" and evento["ts"] != "FALSO"


def test_log_de_erro_traz_stack_trace_e_segue_o_stdout_atual(capsys):
    # Mesmo nome de job do teste anterior: o handler já existe e precisa escrever no stdout atual.
    log = LogJob("teste_log", "run-2")
    try:
        raise RuntimeError("falhou")
    except RuntimeError:
        log.erro("job_falhou", etapa="escrita")
    evento = json.loads(capsys.readouterr().out.strip())
    assert evento["nivel"] == "ERROR" and "RuntimeError: falhou" in evento["erro"]


def test_sessao_tem_o_modo_ansi_ligado(spark):
    # try_cast e try_divide passam com o modo ligado ou desligado; este teste é a trava.
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"

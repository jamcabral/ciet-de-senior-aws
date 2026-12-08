"""O job da bronze de ponta a ponta, sobre um CSV pequeno."""

import importlib.util
import json
from pathlib import Path

import pytest

from saldo_contrato.bronze import ErroDeOrigem
from saldo_contrato.schemas import COLUNAS_CONTRATO

_spec = importlib.util.spec_from_file_location("bronze_job", Path("jobs/bronze_job.py"))
bronze_job = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bronze_job)


def _linha(id_transacao, dt_processamento):
    return (
        f"{id_transacao},CTA1-CTR0,CTA1,0001,CC,CREDITO,10.00,"
        f"{dt_processamento} 10:00:00,{dt_processamento},1.1.1.00.0,false,LOTE"
    )


@pytest.fixture
def origem(tmp_path):
    linhas = [_linha("t1", "2026-08-20"), _linha("t2", "2026-08-20"), _linha("t3", "2026-08-21")]
    arquivo = tmp_path / "origem.csv"
    arquivo.write_text("\r\n".join([",".join(COLUNAS_CONTRATO), *linhas]) + "\r\n", newline="")
    return str(arquivo)


@pytest.fixture
def argv(spark, origem):
    # A sessão dos testes já existe: o job a reutiliza (mesmo warehouse descartável).
    warehouse = spark.conf.get("spark.sql.catalog.glue_catalog.warehouse")
    yield lambda dia: ["--ambiente", "local", "--warehouse", warehouse, "--dt_processamento", dia,
                       "--caminho_origem", origem]  # fmt: skip
    for tabela in (bronze_job.TABELA, bronze_job.REJEITADOS, "glue_catalog.controle.fechamento_diario"):
        spark.sql(f"DROP TABLE IF EXISTS {tabela} PURGE")


def _por_dia(spark):
    linhas = spark.table(bronze_job.TABELA).groupBy("dt_processamento").count().collect()
    return {str(linha["dt_processamento"]): linha["count"] for linha in linhas}


def test_ingere_o_dia_e_reexecutar_nao_duplica(spark, argv, capsys):
    bronze_job.executar(argv("2026-08-20"))
    bronze_job.executar(argv("2026-08-21"))
    bronze_job.executar(argv("2026-08-20"))
    assert _por_dia(spark) == {"2026-08-20": 2, "2026-08-21": 1}

    eventos = [json.loads(linha) for linha in capsys.readouterr().out.splitlines() if linha.startswith("{")]
    concluidos = [e for e in eventos if e["evento"] == "job_concluido"]
    assert len(concluidos) == 3
    assert concluidos[0]["linhas_gravadas"] == 2 and concluidos[0]["versao_iceberg"] == "3"


def test_dia_sem_linhas_falha_registra_e_preserva_a_tabela(spark, argv, capsys):
    bronze_job.executar(argv("2026-08-20"))
    with pytest.raises(ErroDeOrigem, match="Nenhuma linha"):
        bronze_job.executar(argv("2026-09-01"))
    assert _por_dia(spark) == {"2026-08-20": 2}
    ultimo = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert ultimo["evento"] == "job_falhou" and "Nenhuma linha" in ultimo["motivo"]


def test_parametro_invalido_sai_com_codigo_2_e_evento_json(argv, capsys):
    with pytest.raises(SystemExit) as saida:
        bronze_job.executar(argv("20/08/2026"))
    assert saida.value.code == 2
    evento = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert evento["evento"] == "job_falhou" and "data inválida" in evento["motivo"]


def _rejeitadas(spark):
    return [
        (str(r["dt_processamento"]), r["linha_bruta"]) for r in spark.table(bronze_job.REJEITADOS).collect()
    ]


def test_linha_sem_estrutura_vai_para_os_rejeitados_e_o_dia_segue(spark, argv, origem, capsys):
    with open(origem, "a", newline="") as arquivo:
        arquivo.write("t9,CTA1-CTR0,2026-08-21\r\n")  # linha truncada
    bronze_job.executar(argv("2026-08-20") + ["--limite_rejeitadas", "0.5"])
    assert _por_dia(spark) == {"2026-08-20": 2}
    assert _rejeitadas(spark) == [("2026-08-20", "t9,CTA1-CTR0,2026-08-21")]
    evento = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert (evento["evento"], evento["linhas_gravadas"], evento["linhas_rejeitadas"]) == (
        "job_concluido",
        2,
        1,
    )

    # Reexecutar não duplica os rejeitados; arquivo corrigido limpa os rejeitados do dia.
    bronze_job.executar(argv("2026-08-20") + ["--limite_rejeitadas", "0.5"])
    assert len(_rejeitadas(spark)) == 1
    Path(origem).write_bytes(Path(origem).read_bytes().replace(b"t9,CTA1-CTR0,2026-08-21\r\n", b""))
    bronze_job.executar(argv("2026-08-20"))
    assert _rejeitadas(spark) == [] and _por_dia(spark) == {"2026-08-20": 2}


def test_rejeitadas_acima_do_limite_bloqueiam_e_nada_e_gravado(spark, argv, origem, capsys):
    bronze_job.executar(argv("2026-08-20"))
    with open(origem, "a", newline="") as arquivo:
        arquivo.write("t9,CTA1-CTR0,2026-08-21\r\n")  # 1 de 4 linhas = 25%, acima do padrão de 15%
    with pytest.raises(ErroDeOrigem, match="sem a estrutura do contrato"):
        bronze_job.executar(argv("2026-08-20"))
    assert _por_dia(spark) == {"2026-08-20": 2} and _rejeitadas(spark) == []
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["evento"] == "job_falhou"


def test_cabecalho_fora_do_contrato_bloqueia_e_nada_e_gravado(spark, argv, origem):
    bronze_job.executar(argv("2026-08-20"))
    Path(origem).write_bytes(Path(origem).read_bytes().replace(b"id_lote", b"lote", 1))
    with pytest.raises(ErroDeOrigem, match="cabeçalho fora do contrato"):
        bronze_job.executar(argv("2026-08-20"))
    assert _por_dia(spark) == {"2026-08-20": 2}


@pytest.mark.parametrize("limite", ["1.5", "-0.1", "nan", "abc"])
def test_limite_de_rejeitadas_invalido_falha(argv, limite):
    with pytest.raises(ValueError):
        bronze_job.executar(argv("2026-08-20") + ["--limite_rejeitadas", limite])


def test_landing_por_dia_le_so_a_pasta_do_dia_pedido(spark, argv, tmp_path):
    for dia in ("2026-08-20", "2026-08-21"):
        pasta = tmp_path / "landing" / dia
        pasta.mkdir(parents=True)
        (pasta / "lancamentos.csv").write_text(
            "\r\n".join([",".join(COLUNAS_CONTRATO), _linha(f"t-{dia}", dia)]) + "\r\n", newline=""
        )
    argumentos = argv("2026-08-21")
    argumentos[argumentos.index("--caminho_origem") + 1] = str(tmp_path / "landing" / "{dt_processamento}")
    bronze_job.executar(argumentos)
    linhas = spark.table(bronze_job.TABELA).collect()
    assert [linha["id_transacao"] for linha in linhas] == ["t-2026-08-21"]
    assert linhas[0]["_arquivo_origem"].endswith("landing/2026-08-21/lancamentos.csv")


def test_landing_por_ano_mes_dia_le_as_subpastas_de_agencia(spark, argv, tmp_path):
    """Uma subpasta por agência dentro do dia: todas são lidas; o dia vizinho, não."""
    for dia, agencia in (("2026-08-21", "0026"), ("2026-08-21", "0417"), ("2026-08-20", "0026")):
        pasta = tmp_path / "landing" / dia.replace("-", "/") / agencia
        pasta.mkdir(parents=True)
        (pasta / "lancamentos.csv").write_text(
            "\r\n".join([",".join(COLUNAS_CONTRATO), _linha(f"t-{dia}-{agencia}", dia)]) + "\r\n", newline=""
        )
    argumentos = argv("2026-08-21")
    argumentos[argumentos.index("--caminho_origem") + 1] = str(tmp_path / "landing" / "{ano}/{mes}/{dia}")
    bronze_job.executar(argumentos)
    linhas = spark.table(bronze_job.TABELA).orderBy("id_transacao").collect()
    assert [linha["id_transacao"] for linha in linhas] == ["t-2026-08-21-0026", "t-2026-08-21-0417"]
    assert linhas[1]["_arquivo_origem"].endswith("landing/2026/08/21/0417/lancamentos.csv")


def test_cabecalho_fora_do_contrato_numa_subpasta_bloqueia(argv, tmp_path):
    pasta = tmp_path / "landing" / "2026" / "08" / "21" / "0026"
    pasta.mkdir(parents=True)
    (pasta / "lancamentos.csv").write_text("a,b,c\r\n1,2,3\r\n", newline="")
    argumentos = argv("2026-08-21")
    argumentos[argumentos.index("--caminho_origem") + 1] = str(tmp_path / "landing" / "{ano}/{mes}/{dia}")
    with pytest.raises(Exception, match="cabeçalho fora do contrato"):
        bronze_job.executar(argumentos)

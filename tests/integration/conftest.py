"""Apoio aos testes dos jobs de ponta a ponta: carrega os scripts de jobs/ e monta um cenário pequeno."""

import importlib.util
from pathlib import Path

import pytest

from saldo_contrato.schemas import COLUNAS_CONTRATO


def carregar_job(nome: str):
    spec = importlib.util.spec_from_file_location(nome, Path("jobs") / f"{nome}.py")
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def avaliar(cenario, dia, camada):
    """Portão de qualidade da camada (localmente, o avaliador de DQDL do pacote)."""
    carregar_job("quality_job").executar(cenario.argv(dia, camada=camada))


def ingerir(cenario, dia):
    """Bronze do dia, avaliada e aprovada: o que a silver exige para rodar."""
    carregar_job("bronze_job").executar(cenario.argv(dia, caminho_origem=cenario.caminho_origem))
    avaliar(cenario, dia, "bronze")


def lancamento(id_transacao, dia, **alteracoes):
    """Uma linha válida do CSV de origem; ``alteracoes`` troca campos."""
    base = {
        "id_transacao": id_transacao,
        "id_contrato": "CTA1-CTR0",
        "id_conta": "CTA1",
        "cod_agencia": "0001",
        "tipo_contrato": "CC",
        "tipo_lancamento": "CREDITO",
        "valor_lancamento": "10.00",
        "dt_lancamento": f"{dia} 10:00:00",
        "dt_processamento": dia,
        "cod_cosif": "1.1.1.00.0",
        "flag_estorno": "false",
        "id_lote": f"LOTE-{dia}",
    }
    return ",".join({**base, **alteracoes}[c] for c in COLUNAS_CONTRATO)


@pytest.fixture
def cenario(spark, tmp_path):
    """Grava CSVs de origem e de domínio e devolve como montar o argv de cada job."""
    warehouse = spark.conf.get("spark.sql.catalog.glue_catalog.warehouse")
    origem, cosif = tmp_path / "origem.csv", tmp_path / "cosif.csv"
    cosif.write_text(
        "cod_cosif,descricao,natureza,tipo_contrato_associado\n"
        "1.1.1.00.0,Conta Corrente,ATIVO,CC\n4.1.1.00.0,Tarifas,RECEITA,CC\n"
    )

    class Cenario:
        caminho_origem, caminho_cosif = str(origem), str(cosif)

        @staticmethod
        def gravar_origem(linhas):
            origem.write_text("\r\n".join([",".join(COLUNAS_CONTRATO), *linhas]) + "\r\n", newline="")

        @staticmethod
        def argv(dia, **extras):
            comuns = ["--ambiente", "local", "--warehouse", warehouse, "--dt_processamento", dia]
            return comuns + [x for nome, valor in extras.items() for x in (f"--{nome}", valor)]

    yield Cenario
    # A sessão Spark é compartilhada: cada teste começa com o catálogo limpo.
    for namespace in ("bronze", "silver", "gold", "controle"):
        if spark.catalog.databaseExists(f"glue_catalog.{namespace}"):
            for tabela in spark.sql(f"SHOW TABLES IN glue_catalog.{namespace}").collect():
                spark.sql(f"DROP TABLE glue_catalog.{namespace}.{tabela['tableName']} PURGE")

"""O dicionário de dados chega ao catálogo: toda tabela e toda coluna têm descrição."""

import pytest

from saldo_contrato import control, data_dictionary
from tests.integration.conftest import avaliar, carregar_job, ingerir, lancamento

silver_job = carregar_job("silver_job")
gold_job = carregar_job("gold_job")

D1 = "2026-08-20"


def test_separa_colunas_sem_quebrar_tipos_com_virgula():
    ddl = "a STRING, b DECIMAL(18,2), c ARRAY<STRING>,\n d MAP<STRING, INT>"
    assert data_dictionary.separar_colunas(ddl) == [
        "a STRING",
        "b DECIMAL(18,2)",
        "c ARRAY<STRING>",
        "d MAP<STRING, INT>",
    ]


def test_descricao_com_aspas_nao_quebra_o_sql(monkeypatch):
    monkeypatch.setitem(data_dictionary.COLUNAS, "x", "valor d'água")
    assert (
        data_dictionary.com_descricoes("glue_catalog.silver.t", "x STRING")
        == "x STRING COMMENT 'valor d\\'água'"
    )


def test_todas_as_tabelas_e_colunas_criadas_pelo_pipeline_tem_descricao_no_catalogo(spark, cenario):
    cenario.gravar_origem([lancamento("a", D1)])
    ingerir(cenario, D1)
    silver_job.executar(cenario.argv(D1, caminho_cosif=cenario.caminho_cosif))
    avaliar(cenario, D1, "silver")
    gold_job.executar(cenario.argv(D1))
    avaliar(cenario, D1, "gold")

    tabelas = [
        f"glue_catalog.{linha['namespace']}.{linha['tableName']}"
        for camada in ("bronze", "silver", "gold", "controle")
        for linha in spark.sql(f"SHOW TABLES IN glue_catalog.{camada}").collect()
    ]
    assert sorted(data_dictionary.chave(t) for t in tabelas) == sorted(
        data_dictionary.TABELAS
    )  # nenhuma fora do dicionário

    for tabela in tabelas:
        assert (
            spark.catalog.getTable(tabela).description
            == data_dictionary.TABELAS[data_dictionary.chave(tabela)]
        ), tabela
        if tabela.endswith("cosif_dominio"):
            continue  # recriada a cada execução a partir do arquivo de domínio: só a tabela é descrita
        sem_descricao = [c.name for c in spark.catalog.listColumns(tabela) if not c.description]
        assert sem_descricao == [], f"{tabela}: colunas sem descrição no catálogo: {sem_descricao}"


@pytest.mark.parametrize("coluna", data_dictionary.COLUNAS_PESSOAIS)
def test_colunas_pessoais_estao_marcadas_no_dicionario(coluna):
    assert "Dado pessoal" in data_dictionary.COLUNAS[coluna]


def test_a_tabela_de_controle_tambem_e_descrita(spark, cenario):
    control.dias_concluidos(spark, control.FECHAMENTO)
    colunas = {c.name: c.description for c in spark.catalog.listColumns(control.TABELA)}
    assert colunas["dt_referencia"].startswith("Dia de processamento")

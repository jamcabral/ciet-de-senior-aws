from datetime import date

import pytest
from pyspark.sql import functions as F

from saldo_contrato import bronze
from saldo_contrato.schemas import COLUNA_LINHA_BRUTA, COLUNAS_CONTRATO, MOTIVO_SEM_ESTRUTURA

DIA = date(2026, 8, 20)
CABECALHO = ",".join(COLUNAS_CONTRATO)


def _linha(id_transacao, dt_processamento="2026-08-20", id_conta="CTA1", id_lote="LOTE-1"):
    return (
        f"{id_transacao},CTA1-CTR0,{id_conta},0001,CC,CREDITO,10.00,"
        f"2026-08-20 10:00:00,{dt_processamento},1.1.1.00.0,false,{id_lote}"
    )


def _csv(tmp_path, linhas, cabecalho=CABECALHO, nome="origem.csv"):
    arquivo = tmp_path / nome
    # CRLF, como no arquivo real.
    arquivo.write_bytes(("\r\n".join([cabecalho, *linhas]) + "\r\n").encode())
    return str(arquivo)


def test_le_tudo_como_texto_e_sem_cr_na_ultima_coluna(spark, tmp_path):
    origem = bronze.ler_origem(spark, _csv(tmp_path, [_linha("t1")]))
    linha = origem.first()
    assert origem.columns == [*COLUNAS_CONTRATO, COLUNA_LINHA_BRUTA]
    assert linha[COLUNA_LINHA_BRUTA] is None  # linha íntegra
    assert {campo.dataType.simpleString() for campo in origem.schema} == {"string"}
    assert linha["id_lote"] == "LOTE-1"
    assert linha["valor_lancamento"] == "10.00"


def test_campo_vazio_vira_nulo(spark, tmp_path):
    origem = bronze.ler_origem(spark, _csv(tmp_path, [_linha("t1", id_conta="")]))
    assert origem.first()["id_conta"] is None


def test_cabecalho_diferente_do_contrato_derruba_a_leitura(spark, tmp_path):
    caminho = _csv(tmp_path, [_linha("t1")], cabecalho=CABECALHO.replace("id_lote", "lote"))
    with pytest.raises(bronze.ErroDeOrigem, match="cabeçalho fora do contrato"):
        bronze.ler_origem(spark, caminho)


def test_cabecalho_errado_em_um_de_varios_arquivos_derruba_a_leitura(spark, tmp_path):
    _csv(tmp_path, [_linha("t1")], nome="a.csv")
    _csv(tmp_path, [_linha("t2")], cabecalho=CABECALHO.replace("id_lote", "lote"), nome="b.csv")
    with pytest.raises(bronze.ErroDeOrigem, match="cabeçalho fora do contrato: b.csv"):
        bronze.ler_origem(spark, str(tmp_path))


def test_arquivo_compactado_e_com_marca_de_bytes_tem_o_cabecalho_conferido(spark, tmp_path):
    import gzip

    conteudo = ("\r\n".join([CABECALHO, _linha("t1")]) + "\r\n").encode()
    (tmp_path / "a.csv.gz").write_bytes(gzip.compress(conteudo))
    (tmp_path / "b.csv").write_bytes("\ufeff".encode() + conteudo.replace(b"t1", b"t2"))
    origem = bronze.ler_origem(spark, str(tmp_path))
    assert sorted(r["id_transacao"] for r in bronze.preparar_bronze(origem, DIA, "run-1").collect()) == [
        "t1",
        "t2",
    ]
    assert bronze.contar_origem(origem, DIA)["linhas_rejeitadas"] == 0

    ruim = tmp_path / "ruim"
    ruim.mkdir()
    (ruim / "c.csv.gz").write_bytes(gzip.compress(conteudo.replace(b"id_lote", b"lote")))
    with pytest.raises(bronze.ErroDeOrigem, match="cabeçalho fora do contrato: c.csv.gz"):
        bronze.ler_origem(spark, str(ruim))


@pytest.fixture(params=["por nível", "plana"])
def listagem(spark, request):
    """As duas formas de o Spark listar a pasta: nível a nível (arquivo local, HDFS) e a plana,
    que por padrão ele só usa em ``s3a`` e que aqui é ligada para o sistema de arquivos local."""
    chave = "spark.sql.sources.useListFilesFileSystemList"
    if request.param == "plana":
        spark.conf.set(chave, "file")
    yield request.param
    spark.conf.unset(chave)


@pytest.mark.parametrize(
    ("nome", "spark_le", "conferido"),
    [
        ("_a=b.csv", True, True),  # começa com "_", mas tem "=": o Spark lê
        ("_a=b/x.csv", True, True),
        ("_metadata/x.csv", True, True),  # pasta que o Spark não ignora
        ("_common_metadata/x.csv", True, True),
        ("_metadata", False, False),
        ("_oculto.csv", False, False),
        (".oculto.csv", False, False),
        # O Spark ignora, mas a conferência olha: o erro fica do lado seguro.
        ("x.csv._COPYING_", False, True),
        ("_oculta/x.csv", False, True),
        ("_oculta/ag1/x.csv", False, True),
    ],
)
def test_todo_arquivo_que_o_spark_le_tem_o_cabecalho_conferido(
    spark, tmp_path, listagem, nome, spark_le, conferido
):
    """A conferência nunca pula um arquivo que o Spark lê; o contrário pode acontecer."""
    assert conferido or not spark_le
    _csv(tmp_path, [_linha("t1")], nome="a.csv")
    arquivo = tmp_path / nome
    arquivo.parent.mkdir(parents=True, exist_ok=True)
    conteudo = "\r\n".join([CABECALHO, _linha("t2")]) + "\r\n"
    arquivo.write_bytes(conteudo.encode())
    # O que o Spark faz com esse nome (a premissa da conferência).
    lidos = sorted(r["id_transacao"] for r in bronze.ler_origem(spark, str(tmp_path)).collect())
    assert lidos == (["t1", "t2"] if spark_le else ["t1"])

    arquivo.write_bytes(conteudo.replace("id_lote", "lote").encode())
    if conferido:
        with pytest.raises(bronze.ErroDeOrigem, match="cabeçalho fora do contrato"):
            bronze.ler_origem(spark, str(tmp_path))
    else:
        assert bronze.ler_origem(spark, str(tmp_path)).count() == 1


def test_pasta_de_origem_com_nome_iniciado_por_sublinhado_e_conferida(spark, tmp_path, listagem):
    """O Spark lê a pasta que recebe, qualquer que seja o nome dela."""
    raiz = tmp_path / "_reprocesso"
    (raiz / "ag1").mkdir(parents=True)
    _csv(raiz / "ag1", [_linha("t1")], nome="a.csv")
    _csv(raiz, [_linha("t2")], nome="b.csv")
    lidos = sorted(r["id_transacao"] for r in bronze.ler_origem(spark, str(raiz)).collect())
    assert lidos == ["t1", "t2"]

    _csv(raiz, [_linha("t2")], cabecalho=CABECALHO.replace("id_lote", "lote"), nome="b.csv")
    with pytest.raises(bronze.ErroDeOrigem, match="cabeçalho fora do contrato: b.csv"):
        bronze.ler_origem(spark, str(raiz))


def test_pasta_que_o_spark_le_numa_listagem_e_ignora_na_outra_e_conferida(spark, tmp_path, listagem):
    """Uma pasta terminada em ``._COPYING_`` é ignorada na listagem nível a nível e lida na plana:
    por isso a conferência não decide pelo nome da pasta."""
    _csv(tmp_path, [_linha("t1")], nome="a.csv")
    pasta = tmp_path / "ag1._COPYING_"
    pasta.mkdir()
    _csv(pasta, [_linha("t2")], nome="x.csv")
    lidos = sorted(r["id_transacao"] for r in bronze.ler_origem(spark, str(tmp_path)).collect())
    assert lidos == (["t1", "t2"] if listagem == "plana" else ["t1"])

    _csv(pasta, [_linha("t2")], cabecalho=CABECALHO.replace("id_lote", "lote"), nome="x.csv")
    with pytest.raises(bronze.ErroDeOrigem, match="cabeçalho fora do contrato: x.csv"):
        bronze.ler_origem(spark, str(tmp_path))


def test_pasta_so_com_marcadores_falha_com_mensagem_clara(spark, tmp_path):
    (tmp_path / "_SUCCESS").write_text("")
    with pytest.raises(bronze.ErroDeOrigem, match="sem nenhum arquivo de dados"):
        bronze.ler_origem(spark, str(tmp_path))


def test_origem_inexistente_falha_com_mensagem_clara(spark, tmp_path):
    with pytest.raises(bronze.ErroDeOrigem, match="Origem não encontrada"):
        bronze.ler_origem(spark, str(tmp_path / "nao_existe"))


@pytest.mark.parametrize("malformada", ["t2,CTA1-CTR0,2026-08-20", _linha("t2") + ",coluna_a_mais"])
def test_linha_com_colunas_a_menos_ou_a_mais_vai_para_os_rejeitados(spark, tmp_path, malformada):
    """A quarentena da bronze: a linha sem estrutura é guardada inteira e as demais seguem."""
    origem = bronze.ler_origem(spark, _csv(tmp_path, [_linha("t1"), malformada, _linha("t3")]))
    contagem = bronze.contar_origem(origem, DIA)
    assert contagem == {
        "linhas_arquivo": 3, "linhas_do_dia": 2, "linhas_sem_data_valida": 0, "linhas_rejeitadas": 1
    }  # fmt: skip
    # Fecha a conta: arquivo = do dia + sem data + de outros dias (0) + rejeitadas.
    assert bronze.linhas_a_ingerir(contagem) + contagem["linhas_rejeitadas"] == contagem["linhas_arquivo"]

    assert sorted(r["id_transacao"] for r in bronze.preparar_bronze(origem, DIA, "run-1").collect()) == [
        "t1",
        "t3",
    ]
    rejeitadas = bronze.preparar_rejeitadas(origem, DIA, "run-1").collect()
    assert [r["linha_bruta"] for r in rejeitadas] == [malformada]  # texto original, sem perder nada
    assert rejeitadas[0]["motivo"] == MOTIVO_SEM_ESTRUTURA and rejeitadas[0]["primeiro_campo"] == "t2"
    assert rejeitadas[0]["dt_processamento"] == DIA and rejeitadas[0]["_run_id"] == "run-1"
    assert rejeitadas[0]["_arquivo_origem"].endswith("origem.csv")


def test_rejeitadas_acima_do_limite_bloqueiam_o_dia(spark, tmp_path):
    origem = bronze.ler_origem(
        spark, _csv(tmp_path, [_linha("t1"), "t2,truncada", "t3,truncada", _linha("t4")])
    )
    contagem = bronze.contar_origem(origem, DIA)
    bronze.validar_contagem(
        contagem, DIA, "origem.csv", limite_rejeitadas=0.5
    )  # 50% rejeitadas: no limite, passa
    with pytest.raises(bronze.ErroDeOrigem, match="2 de 4 linhas .* sem a estrutura do contrato"):
        bronze.validar_contagem(contagem, DIA, "origem.csv", limite_rejeitadas=0.49)


def test_linha_sem_estrutura_nao_conta_como_linha_do_dia(spark, tmp_path):
    """Uma linha truncada cujo 9º campo ficou vazio não é 'linha sem data': é rejeitada."""
    origem = bronze.ler_origem(spark, _csv(tmp_path, [_linha("t1"), "t2,CTA1-CTR0"]))
    contagem = bronze.contar_origem(origem, DIA)
    assert (contagem["linhas_do_dia"], contagem["linhas_sem_data_valida"], contagem["linhas_rejeitadas"]) == (
        1,
        0,
        1,
    )


DATAS_INVALIDAS = ["20/08/2026", "", "2026-8-20", "2026-08-20 10:00:00", "2026-08-20 lixo", "2026-08"]
DATAS_INVALIDAS += [" 2026-08-20", "2026-13-45", "2026-02-30"]


@pytest.mark.parametrize("texto", DATAS_INVALIDAS)
def test_data_fora_do_formato_entra_no_dia_com_o_texto_original(spark, tmp_path, texto):
    linhas = [_linha("t1"), _linha("t2", dt_processamento=texto), _linha("t3", dt_processamento="2026-08-21")]
    origem = bronze.ler_origem(spark, _csv(tmp_path, linhas))
    contagem = bronze.contar_origem(origem, DIA)
    assert contagem == {
        "linhas_arquivo": 3, "linhas_do_dia": 1, "linhas_sem_data_valida": 1, "linhas_rejeitadas": 0
    }  # fmt: skip
    bronze.validar_contagem(contagem, DIA, "origem.csv")  # não bloqueia: a silver põe na quarentena

    gravadas = {r["id_transacao"]: r for r in bronze.preparar_bronze(origem, DIA, "run-1").collect()}
    assert sorted(gravadas) == ["t1", "t2"]  # t3 é de outro dia
    assert gravadas["t2"]["dt_processamento"] == DIA  # partição: dia da execução
    assert gravadas["t2"]["dt_processamento_origem"] == (texto or None)  # texto como veio
    assert gravadas["t1"]["dt_processamento_origem"] == "2026-08-20"


def test_dia_sem_linhas_bloqueia(spark, tmp_path):
    linhas = [_linha("t1", dt_processamento="2026-08-21")]
    contagem = bronze.contar_origem(bronze.ler_origem(spark, _csv(tmp_path, linhas)), DIA)
    assert contagem == {
        "linhas_arquivo": 1, "linhas_do_dia": 0, "linhas_sem_data_valida": 0, "linhas_rejeitadas": 0
    }  # fmt: skip
    with pytest.raises(bronze.ErroDeOrigem, match="Nenhuma linha"):
        bronze.validar_contagem(contagem, DIA, "origem.csv")


def test_preparar_bronze_filtra_o_dia_e_acrescenta_linhagem(spark, tmp_path):
    linhas = [_linha("t1"), _linha("t2", dt_processamento="2026-08-21")]
    df = bronze.preparar_bronze(bronze.ler_origem(spark, _csv(tmp_path, linhas)), DIA, "run-1")
    resultado = df.collect()
    assert [linha["id_transacao"] for linha in resultado] == ["t1"]
    assert resultado[0]["dt_processamento"] == DIA
    assert resultado[0]["_run_id"] == "run-1"
    assert resultado[0]["_arquivo_origem"].endswith("origem.csv")
    assert resultado[0]["_ingerido_em"] is not None
    assert dict(df.dtypes)["dt_processamento"] == "date"
    assert resultado[0]["dt_processamento_origem"] == "2026-08-20"


def test_parquet_tipado_vira_texto_igual_ao_csv(spark, tmp_path):
    """O formato de origem do contrato é Parquet particionado por data de processamento."""
    from decimal import Decimal

    tipado = spark.createDataFrame(
        [("t1", "CTA1-CTR0", "CTA1", "0001", "CC", "CREDITO", Decimal("10.00"), "2026-08-20 10:00:00",
          DIA, "1.1.1.00.0", False, "LOTE-1")],
        "id_transacao STRING, id_contrato STRING, id_conta STRING, cod_agencia STRING, "
        "tipo_contrato STRING, tipo_lancamento STRING, valor_lancamento DECIMAL(18,2), "
        "dt_lancamento STRING, dt_processamento DATE, cod_cosif STRING, flag_estorno BOOLEAN, id_lote STRING",
    ).withColumn("dt_lancamento", F.to_timestamp("dt_lancamento"))  # fmt: skip
    base = str(tmp_path / "origem_parquet")
    tipado.write.partitionBy("dt_processamento").parquet(base)

    # Lendo só a pasta do dia, como o job faz em produção ("landing por dia").
    origem = bronze.ler_origem(spark, f"{base}/dt_processamento=2026-08-20", "parquet")
    assert bronze.contar_origem(origem, DIA)["linhas_rejeitadas"] == 0  # Parquet não tem linha sem estrutura
    assert {campo.dataType.simpleString() for campo in origem.schema} == {"string"}
    linha = bronze.preparar_bronze(origem, DIA, "run-1").first()
    assert (linha["valor_lancamento"], linha["flag_estorno"]) == ("10.00", "false")
    assert (linha["dt_lancamento"], linha["dt_processamento_origem"]) == ("2026-08-20 10:00:00", "2026-08-20")


def test_parquet_sem_coluna_do_contrato_e_recusado(spark, tmp_path):
    spark.createDataFrame([("t1",)], "id_transacao STRING").write.parquet(str(tmp_path / "ruim"))
    with pytest.raises(bronze.ErroDeOrigem, match="sem a\\(s\\) coluna"):
        bronze.ler_origem(spark, str(tmp_path / "ruim"), "parquet")

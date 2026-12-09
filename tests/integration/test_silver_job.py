"""O job da silver de ponta a ponta, sobre um cenário pequeno com uma violação de cada tipo."""

import json
from datetime import date

import pytest

from saldo_contrato import control, published_ids
from tests.integration.conftest import carregar_job, ingerir, lancamento

silver_job = carregar_job("silver_job")

D1, D2 = "2026-08-20", "2026-08-21"
CABECALHO_COSIF = "cod_cosif,descricao,natureza,tipo_contrato_associado\n"


def _rodar(cenario, dia, **extras):
    ingerir(cenario, dia)
    silver_job.executar(cenario.argv(dia, caminho_cosif=cenario.caminho_cosif, **extras))


def _ids(spark, tabela, dia=None):
    df = spark.table(tabela)
    if dia:
        df = df.filter(f"dt_processamento = DATE'{dia}'")
    return sorted(linha["id_transacao"] for linha in df.collect())


@pytest.fixture
def origem_com_violacoes(cenario):
    cenario.gravar_origem(
        [
            lancamento("ok1", D1),
            lancamento("ok2", D1, flag_estorno="true"),
            lancamento("sem_conta", D1, id_conta=""),
            lancamento("negativo", D1, valor_lancamento="-5.00"),
            lancamento("futuro", D1, dt_lancamento="2026-08-22 00:00:00"),
            lancamento("cosif", D1, cod_cosif="9.9.9.99.9"),
            lancamento("ok3", D2),
            lancamento("ok1", D2, valor_lancamento="99.00"),  # mesmo id do dia anterior
        ]
    )
    return cenario


def test_separa_validos_de_invalidos_e_fecha_a_conta(spark, origem_com_violacoes):
    _rodar(origem_com_violacoes, D1, limite_quarentena="0.9")

    assert _ids(spark, silver_job.SILVER) == ["ok1", "ok2"]
    quarentena = {
        linha["id_transacao"]: linha["motivos_rejeicao"]
        for linha in spark.table(silver_job.QUARENTENA).collect()
    }
    assert quarentena == {
        "sem_conta": ["campo_obrigatorio_ausente"],
        "negativo": ["valor_nao_positivo"],
        "futuro": ["data_lancamento_futura"],
        "cosif": ["cosif_fora_do_dominio"],
    }
    # A quarentena guarda o valor original em texto, para análise e reenvio.
    originais = spark.table(silver_job.QUARENTENA).filter("id_transacao = 'negativo'").first()
    assert originais["valor_lancamento"] == "-5.00"

    tipos = dict(spark.table(silver_job.SILVER).dtypes)
    assert tipos["valor_lancamento"] == "decimal(18,2)"
    assert (tipos["dt_lancamento"], tipos["flag_estorno"]) == ("timestamp", "boolean")

    metricas = {m["regra"]: m["linhas_reprovadas"] for m in spark.table(silver_job.METRICAS).collect()}
    assert metricas["total_em_quarentena"] == 4 and metricas["valor_nao_positivo"] == 1
    total = spark.table(silver_job.METRICAS).filter("regra = 'total_em_quarentena'").first()
    assert float(total["pct_reprovadas"]) == pytest.approx(4 / 6, abs=1e-6)  # fração, não percentual


def test_id_publicado_em_dia_anterior_vai_para_a_quarentena(spark, origem_com_violacoes):
    _rodar(origem_com_violacoes, D1, limite_quarentena="0.9")
    _rodar(origem_com_violacoes, D2, limite_quarentena="0.9")

    assert _ids(spark, silver_job.SILVER, D2) == ["ok3"]
    duplicada = spark.table(silver_job.QUARENTENA).filter(f"dt_processamento = DATE'{D2}'").first()
    assert duplicada["motivos_rejeicao"] == ["id_transacao_duplicado"]
    assert duplicada["valor_lancamento"] == "99.00"


def test_reexecutar_o_dia_da_o_mesmo_resultado(spark, origem_com_violacoes):
    _rodar(origem_com_violacoes, D1, limite_quarentena="0.9")
    antes = (_ids(spark, silver_job.SILVER), _ids(spark, silver_job.QUARENTENA))
    c = origem_com_violacoes
    silver_job.executar(c.argv(D1, caminho_cosif=c.caminho_cosif, limite_quarentena="0.9"))
    assert (_ids(spark, silver_job.SILVER), _ids(spark, silver_job.QUARENTENA)) == antes
    assert spark.table(silver_job.METRICAS).count() == 7  # 6 regras + total, sem duplicar


def test_quarentena_acima_do_limite_bloqueia_sem_gravar_nem_reabrir(spark, origem_com_violacoes, capsys):
    ingerir(origem_com_violacoes, D1)
    control.concluir(spark, date(2026, 8, 20), control.GOLD, "execucao-anterior")

    with pytest.raises(silver_job.ErroDeQualidade, match="acima do limite"):
        # 4 de 6 linhas reprovadas (67%) contra o limite padrão de 15%.
        silver_job.executar(origem_com_violacoes.argv(D1, caminho_cosif=origem_com_violacoes.caminho_cosif))

    assert spark.table(silver_job.SILVER).count() == 0
    assert spark.table(silver_job.QUARENTENA).count() == 0
    assert control.dias_concluidos(spark, control.GOLD) == {date(2026, 8, 20)}
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["evento"] == "job_falhou"


def test_reprocessar_um_dia_invalida_esse_dia_e_os_posteriores(spark, origem_com_violacoes):
    for dia in (date(2026, 8, 19), date(2026, 8, 20), date(2026, 8, 21)):
        control.concluir(spark, dia, control.SILVER, "execucao-anterior")
        control.concluir(spark, dia, control.GOLD, "execucao-anterior")
    _rodar(origem_com_violacoes, D1, limite_quarentena="0.9")
    assert control.dias_concluidos(spark, control.GOLD) == {date(2026, 8, 19)}
    assert control.dias_concluidos(spark, control.SILVER) == {date(2026, 8, 19), date(2026, 8, 20)}


def test_silver_fora_de_ordem_e_bloqueada(spark, origem_com_violacoes):
    c = origem_com_violacoes
    ingerir(c, D1)
    ingerir(c, D2)
    # A silver do dia 2 antes da do dia 1 deixaria passar o id repetido entre os dois dias.
    with pytest.raises(silver_job.ErroDeQualidade, match="sem silver concluída: 2026-08-20"):
        silver_job.executar(c.argv(D2, caminho_cosif=c.caminho_cosif, limite_quarentena="0.9"))
    assert spark.table(silver_job.SILVER).count() == 0


def test_reingerir_a_bronze_invalida_silver_e_gold_do_dia_em_diante(spark, origem_com_violacoes):
    c = origem_com_violacoes
    _rodar(c, D1, limite_quarentena="0.9")
    _rodar(c, D2, limite_quarentena="0.9")
    ingerir(c, D1)
    assert control.dias_concluidos(spark, control.SILVER) == set()
    assert control.dias_concluidos(spark, control.QUALIDADE_BRONZE) == {date(2026, 8, 20)}  # só o dia refeito


def test_unicidade_e_global_contra_todos_os_dias_anteriores(spark, cenario):
    """Não há janela de dias: um id publicado em qualquer dia anterior é barrado."""
    d3 = "2026-08-22"
    linhas = [lancamento("x", D1), lancamento("y", D2)]
    linhas += [lancamento("x", d3), lancamento("y", d3), lancamento("z", d3)]
    cenario.gravar_origem(linhas)
    for dia in (D1, D2):
        _rodar(cenario, dia, limite_quarentena="0.9")
    _rodar(cenario, d3, limite_quarentena="0.9")
    assert _ids(spark, silver_job.SILVER, d3) == ["z"]
    # A tabela de ids tem exatamente os ids publicados, com o dia de cada um.
    publicados = spark.table(published_ids.PUBLICADOS).orderBy("id_transacao").collect()
    assert [(linha[0], str(linha[1])) for linha in publicados] == [("x", D1), ("y", D2), ("z", d3)]


def test_reprocessar_um_dia_troca_os_ids_publicados_desse_dia(spark, cenario):
    cenario.gravar_origem([lancamento("x", D1), lancamento("y", D1)])
    _rodar(cenario, D1)
    cenario.gravar_origem([lancamento("x", D1)])  # o arquivo do dia foi corrigido: "y" saiu
    ingerir(cenario, D1)
    _rodar(cenario, D1)
    assert [linha[0] for linha in spark.table(published_ids.PUBLICADOS).collect()] == ["x"]


def test_tabela_de_ids_criada_depois_carrega_os_ids_que_a_silver_ja_tinha(spark, cenario):
    """Silver com histórico e sem a tabela de ids (ambiente anterior a ela): a primeira execução
    carrega os ids dos dias anteriores, e a unicidade continua global."""
    cenario.gravar_origem([lancamento("x", D1), lancamento("x", D2), lancamento("w", D2)])
    _rodar(cenario, D1)
    for tabela in (published_ids.PUBLICADOS, published_ids.CANDIDATOS):
        spark.sql(f"DROP TABLE {tabela} PURGE")
    _rodar(cenario, D2, limite_quarentena="0.9")
    assert _ids(spark, silver_job.SILVER, D2) == ["w"]
    assert spark.table(published_ids.PUBLICADOS).count() == 2  # "x" do dia 20 e "w" do dia 21


def test_queda_entre_criar_a_tabela_de_ids_e_carregar_o_historico_nao_pula_a_carga(spark, cenario):
    """O job caiu depois de criar a tabela de ids e antes de carregar o histórico: a nova tentativa
    encontra a tabela criada e vazia. A carga é decidida pelo conteúdo (nenhum commit de dado), não
    pela existência da tabela; decidida pela existência, o id repetido do dia anterior passaria."""
    cenario.gravar_origem([lancamento("x", D1), lancamento("x", D2), lancamento("w", D2)])
    _rodar(cenario, D1)
    for tabela in (published_ids.PUBLICADOS, published_ids.CANDIDATOS):
        spark.sql(f"DROP TABLE {tabela} PURGE")
    # O estado que a queda deixa: as duas tabelas criadas, sem nenhum dado (com uma silver que
    # não existe, preparar cria as tabelas e não carrega nada).
    published_ids.preparar(spark, 16, "glue_catalog.silver.nao_existe")
    assert spark.table(published_ids.PUBLICADOS).count() == 0
    _rodar(cenario, D2, limite_quarentena="0.9")
    assert _ids(spark, silver_job.SILVER, D2) == ["w"]
    assert spark.table(published_ids.PUBLICADOS).count() == 2  # "x" do dia 20 e "w" do dia 21


def test_tabela_de_ids_recriada_carrega_todos_os_dias_da_silver(spark, cenario):
    """A carga inicial traz a silver inteira, não só os dias anteriores ao dia em processamento:
    se a primeira execução depois de recriar a tabela for o reprocesso de um dia do meio, os ids
    dos dias posteriores não ficam de fora."""
    cenario.gravar_origem([lancamento("a", D1), lancamento("b", D2)])
    _rodar(cenario, D1)
    _rodar(cenario, D2)
    for tabela in (published_ids.PUBLICADOS, published_ids.CANDIDATOS):
        spark.sql(f"DROP TABLE {tabela} PURGE")
    published_ids.preparar(spark, 16, silver_job.SILVER)
    assert _ids(spark, published_ids.PUBLICADOS) == ["a", "b"]


def test_o_cruzamento_com_os_ids_publicados_nao_embaralha_o_historico(spark, cenario):
    """As duas tabelas têm a mesma divisão em baldes: o Spark cruza balde a balde. Um Exchange
    no plano significaria reler e embaralhar todos os ids já publicados a cada dia."""
    cenario.gravar_origem([lancamento("x", D1), lancamento("x", D2)])
    _rodar(cenario, D1)
    ingerir(cenario, D2)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # tabela pequena não vale como prova
    try:
        do_dia = spark.table(silver_job.BRONZE).filter(f"dt_processamento = DATE'{D2}'")
        ja, quantos = published_ids.ja_publicados(spark, do_dia, date.fromisoformat(D2))
        plano = ja._jdf.queryExecution().executedPlan().toString()
        assert (quantos, ja.collect()[0][0]) == (1, "x")
        ja.unpersist()
    finally:
        spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    assert "Exchange" not in plano, plano
    assert plano.count("groupedBy=id_transacao_bucket") >= 2


def test_a_configuracao_de_baldes_vale_so_durante_o_cruzamento(spark, cenario):
    """Ligada na sessão inteira, ela faz cada partição de dia ser lida por uma tarefa só."""
    cenario.gravar_origem([lancamento("x", D1)])
    _rodar(cenario, D1)
    for chave in published_ids.CONFIGURACAO:
        assert spark.conf.get(chave, None) != "true" or chave.endswith("bucketing.enabled"), chave
    assert spark.conf.get("spark.sql.iceberg.planning.preserve-data-grouping", "false") == "false"


OPCIONAIS_INVALIDOS = [{"limite_quarentena": "nan"}, {"limite_quarentena": "abc"}]
OPCIONAIS_INVALIDOS += [{"limite_quarentena": "-0.5"}, {"baldes_de_id": "0"}]


@pytest.mark.parametrize("extras", OPCIONAIS_INVALIDOS)
def test_parametro_opcional_invalido_falha_com_evento_json(cenario, capsys, extras):
    cenario.gravar_origem([lancamento("ok1", D1)])
    ingerir(cenario, D1)
    with pytest.raises(ValueError, match="Parâmetros inválidos"):
        silver_job.executar(cenario.argv(D1, caminho_cosif=cenario.caminho_cosif, **extras))
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["evento"] == "job_falhou"


@pytest.mark.parametrize(
    "conteudo, mensagem",
    [
        (CABECALHO_COSIF, "vazia"),
        ("cod_cosif,descricao\n1.1.1.00.0,CC\n", "sem a\\(s\\) coluna"),
        (CABECALHO_COSIF + "1,a,ATIVO,CC\n1,b,ATIVO,CC\n", "repetido"),
    ],
)
def test_dominio_cosif_invalido_bloqueia_a_silver(spark, cenario, tmp_path, conteudo, mensagem):
    cenario.gravar_origem([lancamento("ok1", D1)])
    ingerir(cenario, D1)
    ruim = tmp_path / "cosif_ruim.csv"
    ruim.write_text(conteudo)
    with pytest.raises(silver_job.ErroDeQualidade, match=mensagem):
        silver_job.executar(cenario.argv(D1, caminho_cosif=str(ruim)))
    assert spark.table(silver_job.SILVER).count() == 0


def test_variacao_de_volume_do_dia_vai_para_o_log(cenario, capsys):
    """O job termina com sucesso nos dois dias; o evento diz que o volume do segundo dobrou."""
    cenario.gravar_origem([lancamento("a", D1), lancamento("b", D2), lancamento("c", D2)])

    def variacao(dia):
        capsys.readouterr()
        _rodar(cenario, dia)
        eventos = [
            json.loads(linha) for linha in capsys.readouterr().out.splitlines() if linha.startswith("{")
        ]
        return next(e for e in eventos if e["evento"] == "qualidade_avaliada" and e["job"] == "silver_job")

    assert "variacao_volume" not in variacao(D1)  # primeiro dia: não há com o que comparar
    assert variacao(D2)["variacao_volume"] == 1.0  # de 1 para 2 linhas: +100%
    assert (
        variacao(D2)["variacao_volume"] == 1.0
    )  # reexecutar o dia compara com o dia anterior, não consigo mesmo


def test_silver_sem_bronze_do_dia_bloqueia(cenario):
    cenario.gravar_origem([lancamento("ok1", D1)])
    _rodar(cenario, D1)
    with pytest.raises(
        silver_job.ErroDeQualidade, match="A bronze de 2026-08-21 não tem a avaliação de qualidade"
    ):
        silver_job.executar(cenario.argv(D2, caminho_cosif=cenario.caminho_cosif))


def test_silver_sem_a_bronze_avaliada_e_bloqueada(spark, cenario):
    """O portão está na tabela de controle: não depende de o orquestrador respeitar a ordem."""
    cenario.gravar_origem([lancamento("ok1", D1)])
    carregar_job("bronze_job").executar(cenario.argv(D1, caminho_origem=cenario.caminho_origem))
    # A aprovação da bronze deixou de valer (por exemplo, uma reavaliação reprovada).
    control.invalidar_a_partir_de(spark, date.fromisoformat(D1), control.QUALIDADE_BRONZE)
    with pytest.raises(silver_job.ErroDeQualidade, match="não tem a avaliação de qualidade aprovada"):
        silver_job.executar(cenario.argv(D1, caminho_cosif=cenario.caminho_cosif))
    assert not spark.catalog.tableExists(silver_job.SILVER)


def test_silver_antes_de_existir_a_bronze_orienta_a_rodar_a_bronze(cenario):
    with pytest.raises(silver_job.ErroDeQualidade, match="rode o bronze_job antes"):
        silver_job.executar(cenario.argv(D1, caminho_cosif=cenario.caminho_cosif))


def test_data_de_processamento_vazia_ou_invalida_vai_para_a_quarentena(spark, cenario):
    cenario.gravar_origem(
        [
            lancamento("ok1", D1),
            lancamento("sem_data", D1, dt_processamento=""),
            lancamento("data_ruim", D1, dt_processamento="20/08/2026"),
        ]
    )
    _rodar(cenario, D1, limite_quarentena="0.9")

    assert _ids(spark, silver_job.SILVER) == ["ok1"]
    quarentena = {q["id_transacao"]: q for q in spark.table(silver_job.QUARENTENA).collect()}
    assert quarentena["sem_data"]["motivos_rejeicao"] == ["campo_obrigatorio_ausente"]
    assert quarentena["data_ruim"]["motivos_rejeicao"] == ["tipo_ou_dominio_invalido"]
    assert quarentena["data_ruim"]["dt_processamento_origem"] == "20/08/2026"  # texto como veio
    assert str(quarentena["data_ruim"]["dt_processamento"]) == D1  # partição: dia da execução


def test_tabela_de_ids_apaga_em_merge_on_read_e_e_iceberg_v3(spark, cenario):
    """O DELETE de um dia não pode regravar os arquivos de ids dos outros dias."""
    cenario.gravar_origem([lancamento("x", D1)])
    _rodar(cenario, D1)
    propriedades = {
        linha["key"]: linha["value"]
        for linha in spark.sql(f"SHOW TBLPROPERTIES {published_ids.PUBLICADOS}").collect()
    }
    assert propriedades["write.delete.mode"] == "merge-on-read"
    assert propriedades["format-version"] == "3"


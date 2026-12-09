"""Scripts de conferência manual em homologação (scripts/aws), com clientes AWS simulados."""

import importlib.util
import json
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts" / "aws"


def _carregar(nome):
    especificacao = importlib.util.spec_from_file_location(nome, SCRIPTS / f"{nome}.py")
    modulo = importlib.util.module_from_spec(especificacao)
    especificacao.loader.exec_module(modulo)
    return modulo


validate_hml = _carregar("validate_hml")
split_sample = _carregar("split_sample")
REFERENCIA = json.loads((SCRIPTS / "sample_reference.json").read_text(encoding="utf-8"))
PREFIXO = "saldo-contrato-hml"


class _Paginador:
    def __init__(self, paginas):
        self._paginas = paginas

    def paginate(self, **_):
        return self._paginas


DIAS = ["2026-08-20", "2026-08-21", "2026-08-22"]
CATALOGO = "arn:aws:glue:sa-east-1:111122223333"


def _sequencia(dias=DIAS):
    """(job, dia) na ordem esperada: cada camada seguida do job de qualidade avaliando a camada."""
    return [
        passo
        for dia in dias
        for camada in ("bronze", "silver", "gold")
        for passo in ((f"{PREFIXO}-{camada}", dia), (f"{PREFIXO}-qualidade:{camada}", dia))
    ]


class EntityNotFoundException(Exception):
    """Faz o papel do EntityNotFoundException do Glue para um nó de linhagem que não existe."""


class GlueFalso:
    """Glue simulado: guarda o que foi pedido e devolve o estado configurado por execução."""

    def __init__(self, estados=None, repeticoes=None, sem_linhagem=(), sem_origem=()):
        self.estados = estados or {}  # id da execução -> estado (padrão: SUCCEEDED; RUNNING = não termina)
        self.repeticoes = repeticoes or {}  # id da execução -> id da nova tentativa do Glue
        self.sem_linhagem, self.sem_origem = sem_linhagem, sem_origem  # tabelas "database/tabela"
        self.iniciadas, self.tabelas_apagadas, self.interrompidas, self.linhagens = [], [], [], []
        self.consultas_de_nova_tentativa = 0
        self.sem_o_job = False

    def get_job(self, JobName):  # noqa: N803
        if self.sem_o_job:
            raise LookupError(f"EntityNotFoundException: {JobName}")
        return {"Job": {"Name": JobName}}

    def batch_stop_job_run(self, JobName, JobRunIds):  # noqa: N803
        self.interrompidas += JobRunIds

    def get_paginator(self, _):
        return _Paginador([{"TableList": [{"Name": "tabela_antiga"}]}])

    def delete_table(self, DatabaseName, Name):  # noqa: N803 (nomes da API da AWS)
        self.tabelas_apagadas.append(f"{DatabaseName}.{Name}")

    def start_job_run(self, JobName, Arguments):  # noqa: N803
        assert Arguments.keys() <= {"--dt_processamento", "--camada"}
        assert ("--camada" in Arguments) == JobName.endswith("-qualidade")
        nome = f"{JobName}:{Arguments['--camada']}" if "--camada" in Arguments else JobName
        self.iniciadas.append((nome, Arguments["--dt_processamento"]))
        return {"JobRunId": f"jr_{len(self.iniciadas)}"}

    def get_job_run(self, JobName, RunId):  # noqa: N803
        return {"JobRun": {"JobRunState": self.estados.get(RunId, "SUCCEEDED")}}

    def get_job_runs(self, JobName, MaxResults):  # noqa: N803
        self.consultas_de_nova_tentativa += 1
        return {
            "JobRuns": [{"Id": nova, "PreviousRunId": antiga} for antiga, nova in self.repeticoes.items()]
        }

    def get_lineage_node(self, Identifier):  # noqa: N803
        self.linhagens.append(Identifier)
        tabela = Identifier.split(":table/")[1]
        if tabela in self.sem_linhagem:
            raise EntityNotFoundException(Identifier)
        origens = [] if tabela in self.sem_origem else [{"Id": "no-do-job"}]
        return {
            "Id": "no-1",
            "TypeName": "DatasetLineageNode",
            "UpstreamNodes": origens,
            "DownstreamNodes": [],
        }


BUCKET_DO_LANDING = "saldo-contrato-hml-landing-111122223333"


class _PaginadorPorBucket:
    """Um arquivo em cada bucket de camada; o landing não pode ser listado pela limpeza."""

    def paginate(self, Bucket):  # noqa: N803
        assert Bucket != BUCKET_DO_LANDING
        return [{"Contents": [{"Key": "tabela/a.parquet"}]}, {}]


class S3Falso:
    def __init__(self, erros=()):
        self.apagados, self.erros = [], list(erros)

    def get_paginator(self, _):
        return _PaginadorPorBucket()

    def head_bucket(self, Bucket):  # noqa: N803
        return {}

    def delete_objects(self, Bucket, Delete):  # noqa: N803
        self.apagados += [f"{Bucket}/{objeto['Key']}" for objeto in Delete["Objects"]]
        return {"Errors": self.erros} if self.erros else {}


class LogsFalso:
    """CloudWatch Logs simulado: devolve os eventos da referência, com as alterações pedidas."""

    def __init__(self, alteracoes=None, ausentes=(), antigo=None):
        self.alteracoes, self.ausentes, self.antigo = alteracoes or {}, ausentes, antigo
        self.inicios, self.pedidos = set(), []

    def get_paginator(self, _):
        return self

    def paginate(self, logGroupName, startTime, filterPattern):  # noqa: N803
        assert logGroupName == f"/aws-glue/jobs/{PREFIXO}/output"
        dia = filterPattern.split('$.dt_processamento = "')[1][:10]
        etapa = filterPattern.split('$.job = "')[1].split("_job")[0]
        evento = filterPattern.split('$.evento = "')[1].split('"')[0]
        if etapa == "qualidade":  # o job de qualidade roda três vezes por dia: o filtro leva a camada
            etapa = "qualidade_" + filterPattern.split('$.camada = "')[1].split('"')[0]
        else:
            assert "$.camada" not in filterPattern
        self.pedidos.append((dia, etapa, evento))
        self.inicios.add(startTime)
        if (dia, etapa) in self.ausentes or (dia, etapa, evento) in self.ausentes:
            return [{"events": []}]
        campos = {**REFERENCIA[dia][etapa], **self.alteracoes.get((dia, etapa), {})}
        mensagem = json.dumps({"evento": evento, "dt_processamento": dia, **campos})
        eventos = [{"timestamp": startTime + 5, "message": mensagem}]
        if self.antigo:  # um evento anterior, com outros números, na mesma janela
            velho = json.dumps({"evento": evento, "dt_processamento": dia, **self.antigo})
            eventos.insert(0, {"timestamp": startTime + 1, "message": velho})
        return [{"events": eventos[:1]}, {"events": eventos[1:]}]  # em duas páginas


def _validar(glue=None, logs=None, s3=None, catalogo=CATALOGO):
    glue, s3, registros = glue or GlueFalso(), s3 or S3Falso(), []
    validate_hml.validar(
        glue,
        s3,
        logs or LogsFalso(),
        PREFIXO,
        BUCKET_DO_LANDING,
        REFERENCIA,
        registros.append,
        dormir=lambda _: None,
        catalogo=catalogo,
    )
    return glue, s3, registros


def test_validacao_roda_os_tres_dias_em_ordem_limpa_antes_e_passa_pelo_portao_de_cada_camada():
    logs = LogsFalso()
    glue, s3, registros = _validar(logs=logs)
    assert glue.iniciadas == _sequencia()  # 18 execuções: seis por dia
    assert sorted(glue.tabelas_apagadas) == [f"{c}.tabela_antiga" for c in sorted(validate_hml.CAMADAS)]
    # Um bucket por camada: a limpeza esvazia os quatro e não toca no landing.
    assert sorted(s3.apagados) == [
        f"saldo-contrato-hml-{c}-111122223333/tabela/a.parquet" for c in sorted(validate_hml.CAMADAS)
    ]
    # O dia só conta como fechado com o evento dia_fechado do job de qualidade da gold.
    assert [p for p in logs.pedidos if p[2] == "dia_fechado"] == [
        (dia, "qualidade_gold", "dia_fechado") for dia in DIAS
    ]
    assert glue.linhagens == [
        f"{CATALOGO}:table/silver/lancamento",
        f"{CATALOGO}:table/gold/saldo_contrato_diario",
    ]
    assert registros[-1].startswith("Homologação validada")


def test_referencia_tem_o_numero_de_regras_de_cada_arquivo_dqdl():
    regras = Path(__file__).resolve().parents[2] / "src" / "saldo_contrato" / "rules"
    for camada in ("bronze", "silver", "gold"):
        texto = (regras / f"{camada}.dqdl").read_text(encoding="utf-8")
        # Só o bloco Rules: o bloco Analyzers (estatísticas para anomalias) não é regra.
        do_bloco = texto.split("Analyzers", 1)[0].strip().splitlines()[1:-1]
        quantidade = len([linha for linha in do_bloco if linha.strip()])
        for dia in DIAS:
            assert REFERENCIA[dia][f"qualidade_{camada}"] == {
                "camada": camada, "regras": quantidade, "regras_reprovadas": 0
            }  # fmt: skip


def test_numero_diferente_da_referencia_reprova_e_diz_qual():
    logs = LogsFalso(alteracoes={("2026-08-21", "silver"): {"linhas_quarentena": 5386}})
    with pytest.raises(
        validate_hml.ErroDeValidacao, match="2026-08-21 silver: linhas_quarentena = 5386, esperado 5385"
    ):
        _validar(logs=logs)


def test_saldo_diferente_da_referencia_reprova():
    logs = LogsFalso(alteracoes={("2026-08-22", "gold"): {"saldo_do_dia": "-83299995.15"}})
    with pytest.raises(validate_hml.ErroDeValidacao, match="saldo_do_dia"):
        _validar(logs=logs)


def test_job_que_falha_sem_nova_tentativa_reprova():
    with pytest.raises(validate_hml.ErroDeValidacao, match="saldo-contrato-hml-bronze .* terminou em FAILED"):
        _validar(glue=GlueFalso(estados={"jr_1": "FAILED"}))


def test_nova_tentativa_do_glue_que_da_certo_e_acompanhada():
    glue, _, registros = _validar(
        glue=GlueFalso(estados={"jr_1": "FAILED"}, repeticoes={"jr_1": "jr_1_attempt_1"})
    )
    assert len(glue.iniciadas) == 18 and registros[-1].startswith("Homologação validada")


@pytest.mark.parametrize(
    "execucao, camada, depois",
    [
        ("jr_2", "bronze", "A etapa seguinte não foi executada"),
        ("jr_4", "silver", "A etapa seguinte não foi executada"),
        ("jr_6", "gold", "O dia não foi fechado"),
    ],
)
def test_qualidade_nao_aprovada_para_a_validacao_ali_sem_esperar_nova_tentativa(execucao, camada, depois):
    glue = GlueFalso(estados={execucao: "FAILED"}, repeticoes={execucao: f"{execucao}_attempt_1"})
    with pytest.raises(
        validate_hml.ErroDeValidacao, match=f"a qualidade da {camada} não foi aprovada"
    ) as erro:
        _validar(glue=glue)
    assert depois in str(erro.value)
    assert glue.iniciadas == _sequencia()[: int(execucao[3:])]  # nada roda depois do portão
    assert glue.consultas_de_nova_tentativa == 0  # o job de qualidade não tem nova tentativa
    assert glue.linhagens == []


def test_qualidade_reprovada_no_segundo_dia_fecha_o_primeiro_e_para_no_segundo():
    glue = GlueFalso(estados={"jr_10": "FAILED"})  # qualidade da silver do segundo dia
    logs = LogsFalso()
    with pytest.raises(
        validate_hml.ErroDeValidacao, match=r"\(2026-08-21\): a qualidade da silver não foi aprovada"
    ):
        _validar(glue=glue, logs=logs)
    assert glue.iniciadas == _sequencia()[:10]
    assert [p for p in logs.pedidos if p[2] == "dia_fechado"] == [
        ("2026-08-20", "qualidade_gold", "dia_fechado")
    ]


def test_job_de_qualidade_que_nao_termina_no_prazo_e_interrompido():
    glue = GlueFalso(estados={"jr_2": "RUNNING"})
    with pytest.raises(validate_hml.ErroDeValidacao, match="jr_2 não terminou em 13 min; interrompida"):
        _validar(glue=glue)
    assert glue.interrompidas == ["jr_2"]


def test_numero_de_regras_avaliadas_diferente_do_esperado_reprova():
    logs = LogsFalso(alteracoes={("2026-08-20", "qualidade_silver"): {"regras": 14}})
    with pytest.raises(
        validate_hml.ErroDeValidacao, match="2026-08-20 qualidade da silver: regras = 14, esperado 15"
    ):
        _validar(logs=logs)


def test_dia_sem_o_evento_de_fechamento_reprova():
    logs = LogsFalso(ausentes=[("2026-08-20", "qualidade_gold", "dia_fechado")])
    with pytest.raises(validate_hml.ErroDeValidacao, match="dia_fechado de qualidade_job, camada gold"):
        _validar(logs=logs)


def test_numero_errado_e_qualidade_reprovada_sao_relatados_juntos():
    logs = LogsFalso(alteracoes={("2026-08-20", "bronze"): {"linhas_gravadas": 1}})
    with pytest.raises(validate_hml.ErroDeValidacao) as erro:
        _validar(glue=GlueFalso(estados={"jr_2": "FAILED"}), logs=logs)
    assert "linhas_gravadas = 1, esperado 66666" in str(erro.value)
    assert "a qualidade da bronze não foi aprovada" in str(erro.value)


@pytest.mark.parametrize("problema", ["sem_linhagem", "sem_origem"])
def test_tabela_sem_linhagem_no_catalogo_reprova(problema):
    glue = GlueFalso(**{problema: ["gold/saldo_contrato_diario"]})
    with pytest.raises(
        validate_hml.ErroDeValidacao, match="linhagem: gold.saldo_contrato_diario: sem nó de linhagem"
    ):
        _validar(glue=glue)
    assert len(glue.iniciadas) == 18  # a linhagem é conferida depois dos três dias


def test_linhagem_que_demora_a_aparecer_e_esperada():
    class GlueComAtraso(GlueFalso):
        def get_lineage_node(self, Identifier):  # noqa: N803
            if len(self.linhagens) < 3:
                self.linhagens.append(Identifier)
                raise EntityNotFoundException(Identifier)
            return super().get_lineage_node(Identifier)

    _, _, registros = _validar(glue=GlueComAtraso())
    assert registros[-1].startswith("Homologação validada")


def test_erro_de_permissao_na_linhagem_nao_e_tratado_como_no_ausente():
    class GlueSemPermissao(GlueFalso):
        def get_lineage_node(self, Identifier):  # noqa: N803
            raise PermissionError("AccessDeniedException")

    with pytest.raises(PermissionError):
        _validar(glue=GlueSemPermissao())


def test_job_que_nao_termina_no_prazo_e_interrompido():
    glue = GlueFalso(estados={"jr_1": "RUNNING"})
    with pytest.raises(validate_hml.ErroDeValidacao, match="jr_1 não terminou em 8 min; interrompida"):
        _validar(glue=glue)
    assert glue.interrompidas == ["jr_1"]


def test_nada_e_apagado_se_o_job_de_homologacao_nao_existe_na_conta():
    glue, s3 = GlueFalso(), S3Falso()
    glue.sem_o_job = True  # credenciais de outra conta
    with pytest.raises(LookupError):
        _validar(glue=glue, s3=s3)
    assert glue.tabelas_apagadas == [] and s3.apagados == [] and glue.iniciadas == []


def test_nova_tentativa_que_tambem_falha_reprova():
    glue = GlueFalso(
        estados={"jr_1": "FAILED", "jr_1_attempt_1": "TIMEOUT"}, repeticoes={"jr_1": "jr_1_attempt_1"}
    )
    with pytest.raises(
        validate_hml.ErroDeValidacao, match="a nova tentativa jr_1_attempt_1 terminou em TIMEOUT"
    ):
        _validar(glue=glue)


def test_vale_o_evento_mais_recente_e_so_os_posteriores_ao_inicio_da_validacao():
    # Um evento mais antigo, com números errados, não pode ser o lido.
    antigo = {"linhas_gravadas": 1, "linhas_silver": 1, "contratos": 1, "saldo_do_dia": "0", "regras": 1}
    logs = LogsFalso(antigo=antigo)
    _validar(logs=logs)
    assert len(logs.inicios) == 1  # todas as leituras partem do mesmo instante: o início desta validação


def test_falha_ao_apagar_arquivos_de_uma_camada_reprova():
    with pytest.raises(validate_hml.ErroDeValidacao, match="1 arquivo\\(s\\) não apagado"):
        _validar(s3=S3Falso(erros=[{"Key": "tabela/a.parquet", "Code": "AccessDenied"}]))


def test_evento_que_nao_chega_ao_log_reprova():
    with pytest.raises(validate_hml.ErroDeValidacao, match="não apareceu"):
        _validar(logs=LogsFalso(ausentes=[("2026-08-20", "bronze")]))


@pytest.mark.parametrize(
    "prefixo, bucket, conta, motivo",
    [
        ("saldo-contrato-prd", "saldo-contrato-prd-landing-111122223333", None, "não é de homologação"),
        ("saldo-contrato-hml", "saldo-contrato-prd-landing-111122223333", None, "não é o do landing"),
        ("saldo-contrato-hml", "saldo-contrato-hml-artefatos-111122223333", None, "não é o do landing"),
        ("saldo-contrato-hml", "saldo-contrato-hml-gold-111122223333", None, "não é o do landing"),
        # Credenciais de outra conta (por exemplo, a de produção) com o bucket de homologação.
        ("saldo-contrato-hml", "saldo-contrato-hml-landing-111122223333", "999999999999", "é de outra conta"),
    ],
)
def test_validacao_e_recusada_fora_de_homologacao(prefixo, bucket, conta, motivo):
    assert motivo in validate_hml.recusar(prefixo, bucket, conta)


def test_validacao_e_aceita_na_conta_de_homologacao():
    assert (
        validate_hml.recusar("saldo-contrato-hml", "saldo-contrato-hml-landing-111122223333", "111122223333")
        is None
    )


def test_script_recusa_antes_de_carregar_o_boto3(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["validate_hml.py", "--prefixo", "saldo-contrato-prd", "--bucket", "b"])
    assert validate_hml.main() == 2
    assert "não é de homologação" in capsys.readouterr().err


def test_split_sample_gera_um_arquivo_por_dia_com_cabecalho(tmp_path):
    cabecalho = "a,b,c,d,e,f,g,h,dt_processamento,j,k,l\r\n"
    linha = "1,2,3,4,5,6,7,8,{},10,11,12\r\n"
    amostra = tmp_path / "amostra.csv"
    amostra.write_bytes((cabecalho + linha.format("2026-08-20") * 2 + linha.format("2026-08-21")).encode())
    cosif = tmp_path / "cosif.csv"
    cosif.write_text("cod_cosif\n1\n")

    assert split_sample.dividir(amostra, cosif, tmp_path / "landing") == {"2026-08-20": 2, "2026-08-21": 1}
    pasta = tmp_path / "landing" / "fin_contabilidade_saldo_contrato"
    do_dia = pasta / "2026" / "08" / "20" / "lancamentos.csv"
    assert do_dia.read_bytes() == (cabecalho + linha.format("2026-08-20") * 2).encode()  # CRLF preservado
    assert (tmp_path / "landing" / "cosif_dominio" / "cosif_dominio.csv").read_text() == "cod_cosif\n1\n"


def test_split_sample_recusa_linha_sem_data(tmp_path):
    amostra = tmp_path / "amostra.csv"
    amostra.write_text("a,b,c,d,e,f,g,h,dt,j,k,l\n1,2,3,4,5,6,7,8,20/08/2026,10,11,12\n")
    with pytest.raises(ValueError, match="Linha 2"):
        split_sample.dividir(amostra, amostra, tmp_path / "landing")

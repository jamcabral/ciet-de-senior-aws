"""Máquina de estados do fechamento diário (AWS Step Functions): infra/pipeline/orchestration.asl.json.

O Step Functions só roda na AWS. Aqui a definição é percorrida por um interpretador mínimo, só com
as construções que ela usa (Task com Parameters, ResultPath e Catch; Wait; Choice; Fail; Succeed),
e com o Glue simulado. Prova a lógica do fluxo, não a integração com o serviço.
"""

import json
import re
from pathlib import Path

import pytest

DEFINICAO = Path(__file__).resolve().parents[2] / "infra" / "pipeline" / "orchestration.asl.json"
VALORES = {"prefixo": "saldo-contrato-prd"}
CAMADAS = ["bronze", "silver", "gold"]
# A sequência completa: cada camada seguida do seu portão de qualidade.
ORDEM = ["bronze", "qualidade:bronze", "silver", "qualidade:silver", "gold", "qualidade:gold"]
DIA = "2026-08-20"


@pytest.fixture(scope="module")
def maquina():
    texto = DEFINICAO.read_text(encoding="utf-8")
    assert set(re.findall(r"\$\{(\w+)\}", texto)) == set(VALORES)  # só os valores que o Terraform fornece
    for nome, valor in VALORES.items():
        texto = texto.replace("${" + nome + "}", valor)
    return json.loads(texto)


class ErroDeTarefa(Exception):
    """Erro devolvido por uma tarefa: nome (como o Step Functions o chama) e causa (texto)."""

    def __init__(self, nome, causa):
        super().__init__(nome)
        self.nome, self.causa = nome, causa


class ExecucaoFalhou(Exception):
    """Erro que nenhum Catch pega: no Step Functions, a execução termina em FAILED."""


def _ler(dados, caminho):
    """Subconjunto de JSONPath: $.a.b e $.a.b[0].c. Caminho inexistente falha a execução."""
    valor = dados
    try:
        for parte in re.findall(r"[^.\[\]$]+|\[\d+\]", caminho):
            valor = valor[int(parte[1:-1])] if parte.startswith("[") else valor[parte]
    except (KeyError, IndexError, TypeError) as erro:
        raise ExecucaoFalhou(f"caminho inexistente: {caminho}") from erro
    return valor


def _calcular(expressao, dados):
    """Caminho ou uma das três funções intrínsecas que a definição usa."""
    if expressao.startswith("States.StringToJson("):
        try:
            return json.loads(_ler(dados, expressao[len("States.StringToJson(") : -1]))
        except json.JSONDecodeError as erro:
            raise ExecucaoFalhou("States.StringToJson: o texto não é JSON") from erro
    if expressao.startswith("States.Format("):
        modelo, caminho = re.fullmatch(r"States\.Format\('([^']*)', (.+)\)", expressao).groups()
        return modelo.replace("{}", str(_ler(dados, caminho)))
    if expressao.startswith("States.MathAdd("):
        caminho, parcela = re.fullmatch(r"States\.MathAdd\((.+), (\d+)\)", expressao).groups()
        return _ler(dados, caminho) + int(parcela)
    return _ler(dados, expressao)


def _montar(parametros, dados):
    if isinstance(parametros, dict):
        return {
            (chave[:-2] if chave.endswith(".$") else chave): (
                _calcular(valor, dados) if chave.endswith(".$") else _montar(valor, dados)
            )
            for chave, valor in parametros.items()
        }
    return parametros


def _vale(regra, dados):
    if "And" in regra:
        return all(_vale(r, dados) for r in regra["And"])
    if "Or" in regra:
        return any(_vale(r, dados) for r in regra["Or"])
    valor = _ler(dados, regra["Variable"])
    if "StringEquals" in regra:
        return valor == regra["StringEquals"]
    if "StringEqualsPath" in regra:
        return valor == _ler(dados, regra["StringEqualsPath"])
    numero = isinstance(valor, int | float) and not isinstance(valor, bool)
    if "NumericEquals" in regra:
        return numero and valor == regra["NumericEquals"]
    if "NumericGreaterThan" in regra:
        return numero and valor > regra["NumericGreaterThan"]
    if "NumericLessThan" in regra:
        return numero and valor < regra["NumericLessThan"]
    raise NotImplementedError(regra)


def _captura(estado, erro):
    """Primeiro Catch que casa. States.ALL casa com qualquer erro; States.TaskFailed, com qualquer
    erro de tarefa: aqui, todos os erros simulados são de tarefa."""
    for captura in estado.get("Catch", []):
        if erro.nome in captura["ErrorEquals"] or {"States.TaskFailed", "States.ALL"} & set(
            captura["ErrorEquals"]
        ):
            return captura
    return None


def executar(maquina, servico, limite=400):
    """Percorre a máquina; devolve (estado final, erro do Fail ou None, chamadas feitas)."""
    dados, nome, chamadas = {"dt_processamento": DIA}, maquina["StartAt"], []
    for _ in range(limite):
        estado = maquina["States"][nome]
        tipo = estado["Type"]
        if tipo == "Succeed":
            return nome, None, chamadas
        if tipo == "Fail":
            return nome, estado["Error"], chamadas
        if tipo == "Wait":
            nome = estado["Next"]
        elif tipo == "Choice":
            nome = next((r["Next"] for r in estado["Choices"] if _vale(r, dados)), estado["Default"])
        elif tipo == "Pass":
            dados[estado["ResultPath"][2:]] = _montar(estado["Parameters"], dados)
            nome = estado["Next"]
        elif tipo == "Task":
            acao = estado["Resource"].rsplit(":", 1)[-1]
            parametros = _montar(estado["Parameters"], dados)
            chamadas.append((acao, parametros))
            try:
                dados[estado["ResultPath"][2:]] = servico(acao, parametros)
                nome = estado["Next"]
            except ErroDeTarefa as erro:
                captura = _captura(estado, erro)
                if captura is None:
                    raise ExecucaoFalhou(erro.nome) from erro
                dados[captura["ResultPath"][2:]] = {"Error": erro.nome, "Cause": erro.causa}
                nome = captura["Next"]
        else:
            raise NotImplementedError(tipo)
    raise AssertionError("a máquina não terminou: laço sem saída?")


class Glue:
    """Glue simulado. Por padrão, todo job termina bem (inclusive os de qualidade)."""

    def __init__(
        self, falham=(), nao_iniciam=(), novas_tentativas=None, demora=0, reprovam=(), qualidade_nao_inicia=()
    ):
        self.falham = set(falham)  # camadas cuja primeira execução falha
        self.nao_iniciam = set(nao_iniciam)  # camadas cujo início é recusado (nenhuma execução criada)
        self.novas_tentativas = novas_tentativas or {}  # camada -> estados sucessivos da nova tentativa
        self.demora = demora  # consultas até a nova tentativa aparecer
        self.reprovam = set(reprovam)  # camadas cujo job de qualidade falha (regra reprovada)
        self.qualidade_nao_inicia = set(qualidade_nao_inicia)

    def __call__(self, acao, p):
        camada = p.get("JobName", "").rsplit("-", 1)[-1]
        if acao == "startJobRun.sync" and camada == "qualidade":
            assert p["Arguments"].keys() == {"--dt_processamento", "--camada"}
            assert p["Arguments"]["--dt_processamento"] == DIA
            avaliada = p["Arguments"]["--camada"]
            if avaliada in self.qualidade_nao_inicia:
                raise ErroDeTarefa("Glue.ConcurrentRunsExceededException", "Concurrent runs exceeded")
            if avaliada in self.reprovam:
                raise ErroDeTarefa(
                    "States.TaskFailed", json.dumps({"Id": "jr_qualidade", "JobRunState": "FAILED"})
                )
            return {"JobRunState": "SUCCEEDED"}
        if acao == "startJobRun.sync":
            assert p["Arguments"] == {"--dt_processamento": DIA}
            if camada in self.nao_iniciam:
                raise ErroDeTarefa("Glue.ConcurrentRunsExceededException", "Concurrent runs exceeded")
            if camada in self.falham:
                raise ErroDeTarefa(
                    "States.TaskFailed", json.dumps({"Id": f"jr_{camada}", "JobRunState": "FAILED"})
                )
            return {"JobRunState": "SUCCEEDED"}
        if acao == "getJobRun":
            assert camada != "qualidade"  # o job de qualidade não tem nova tentativa a procurar
            estados = self.novas_tentativas.get(camada)
            if p["RunId"] != f"jr_{camada}_attempt_1" or not estados or self.demora > 0:
                self.demora -= 1
                raise ErroDeTarefa("Glue.EntityNotFoundException", "not found")
            estado = estados.pop(0) if len(estados) > 1 else estados[0]
            return {"JobRun": {"Id": p["RunId"], "PreviousRunId": f"jr_{camada}", "JobRunState": estado}}
        raise NotImplementedError(acao)


def _jobs(chamadas):
    """Jobs disparados, na ordem; o de qualidade aparece com a camada que avaliou."""
    nomes = []
    for acao, p in chamadas:
        if acao == "startJobRun.sync":
            job = p["JobName"].rsplit("-", 1)[-1]
            nomes.append(f"qualidade:{p['Arguments']['--camada']}" if job == "qualidade" else job)
    return nomes


def _ate(etapa):
    return ORDEM[: ORDEM.index(etapa) + 1]


def test_todo_destino_existe_e_todo_estado_e_alcancavel(maquina):
    estados = maquina["States"]
    destinos = {maquina["StartAt"]}
    for estado in estados.values():
        destinos |= {estado[c] for c in ("Next", "Default") if c in estado}
        destinos |= {r["Next"] for r in estado.get("Choices", []) + estado.get("Catch", [])}
    assert destinos == set(estados)
    assert maquina["TimeoutSeconds"] == 4 * 60 * 60  # a janela do fechamento


def test_caminho_normal_roda_na_ordem_e_fecha_o_dia(maquina):
    final, erro, chamadas = executar(maquina, Glue())
    assert (final, erro) == ("dia fechado", None)
    assert [acao for acao, _ in chamadas] == ["startJobRun.sync"] * 6  # só dispara jobs
    assert _jobs(chamadas) == ORDEM
    assert {p["JobName"] for _, p in chamadas} == {
        f"saldo-contrato-prd-{job}" for job in ("bronze", "silver", "gold", "qualidade")
    }


def test_a_maquina_so_fala_com_o_glue_por_jobs(maquina):
    """Quem chama o Glue Data Quality é o job de qualidade: a máquina só roda e consulta jobs."""
    recursos = {e["Resource"] for e in maquina["States"].values() if e["Type"] == "Task"}
    assert recursos == {"arn:aws:states:::glue:startJobRun.sync", "arn:aws:states:::aws-sdk:glue:getJobRun"}
    assert len(maquina["States"]) == 37


@pytest.mark.parametrize("camada", CAMADAS)
def test_qualidade_reprovada_nao_roda_a_etapa_seguinte(maquina, camada):
    final, erro, chamadas = executar(maquina, Glue(reprovam=[camada]))
    assert (final, erro) == (f"qualidade da {camada} não aprovada", "QualidadeNaoAprovada")
    assert _jobs(chamadas) == _ate(f"qualidade:{camada}")
    # Sem nova tentativa: a falha do job de qualidade para a execução na hora.
    assert "getJobRun" not in [acao for acao, _ in chamadas]


def test_gold_reprovada_nao_fecha_o_dia(maquina):
    final, erro, chamadas = executar(maquina, Glue(reprovam=["gold"]))
    assert final != "dia fechado" and erro == "QualidadeNaoAprovada" and _jobs(chamadas) == ORDEM


@pytest.mark.parametrize("camada", CAMADAS)
def test_job_de_qualidade_que_nem_inicia_para_a_execucao(maquina, camada):
    final, erro, chamadas = executar(maquina, Glue(qualidade_nao_inicia=[camada]))
    assert erro == "QualidadeNaoAprovada" and _jobs(chamadas) == _ate(f"qualidade:{camada}")


@pytest.mark.parametrize("camada", ["bronze", "silver", "gold"])
def test_job_que_falha_e_tem_nova_tentativa_bem_sucedida_segue(maquina, camada):
    glue = Glue(falham=[camada], novas_tentativas={camada: ["STARTING", "RUNNING", "SUCCEEDED"]})
    final, erro, chamadas = executar(maquina, glue)
    assert (final, erro) == ("dia fechado", None) and _jobs(chamadas) == ORDEM


@pytest.mark.parametrize("camada", CAMADAS)
def test_job_que_falha_sem_nova_tentativa_para_a_execucao(maquina, camada):
    final, erro, chamadas = executar(maquina, Glue(falham=[camada]))
    assert (final, erro) == (f"{camada} falhou", "JobFalhou") and _jobs(chamadas) == _ate(camada)


def test_nova_tentativa_que_tambem_falha_para_a_execucao(maquina):
    final, erro, chamadas = executar(
        maquina, Glue(falham=["silver"], novas_tentativas={"silver": ["RUNNING", "FAILED"]})
    )
    assert erro == "JobFalhou" and _jobs(chamadas) == _ate("silver")  # a silver não é avaliada


def test_nova_tentativa_que_demora_a_aparecer_e_esperada(maquina):
    glue = Glue(falham=["bronze"], novas_tentativas={"bronze": ["SUCCEEDED"]}, demora=5)
    final, erro, chamadas = executar(maquina, glue)
    assert (final, erro) == ("dia fechado", None)
    assert [acao for acao, _ in chamadas].count("getJobRun") == 6  # cinco sem achar, a sexta acha


def test_nova_tentativa_que_nao_aparece_em_dois_minutos_para_a_execucao(maquina):
    final, erro, chamadas = executar(
        maquina, Glue(falham=["bronze"], novas_tentativas={"bronze": ["SUCCEEDED"]}, demora=99)
    )
    assert erro == "JobFalhou" and [acao for acao, _ in chamadas].count("getJobRun") == 8


@pytest.mark.parametrize("camada", CAMADAS)
def test_job_que_nem_inicia_para_a_execucao_mesmo_com_nova_tentativa_antiga_bem_sucedida(maquina, camada):
    """O início recusado (por exemplo, outra execução em andamento)
    não pode ser confundido com uma falha seguida de nova tentativa, nem aproveitar a nova
    tentativa bem-sucedida de outro dia."""
    glue = Glue(nao_iniciam=[camada], novas_tentativas={camada: ["SUCCEEDED"]})
    with pytest.raises(ExecucaoFalhou, match="StringToJson"):
        executar(maquina, glue)

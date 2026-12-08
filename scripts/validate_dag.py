"""Valida a DAG sem ambiente MWAA: importa, confere a ordem das tarefas e os parâmetros.

Roda dentro da imagem oficial do Airflow (make dag-test).
"""

from datetime import UTC, datetime, timedelta
from unittest import mock

from airflow.dag_processing.dagbag import DagBag  # Airflow 3
from airflow.exceptions import AirflowException
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.sdk.api.datamodels._generated import DagRun as DagRunDoSdk  # o dag_run do contexto

dagbag = DagBag(dag_folder="dags")  # os exemplos ficam de fora por AIRFLOW__CORE__LOAD_EXAMPLES=False
assert not dagbag.import_errors, f"Erros de importação: {dagbag.import_errors}"

# dagbag.dags (em memória) em vez de get_dag, que consultaria o banco de metadados do Airflow.
assert "fin_saldo_contrato_diario" in dagbag.dags, "DAG fin_saldo_contrato_diario não encontrada"
dag = dagbag.dags["fin_saldo_contrato_diario"]

ORDEM = ["bronze", "qualidade_bronze", "silver", "qualidade_silver", "gold", "qualidade_gold"]
assert [t.task_id for t in dag.topological_sort()] == ORDEM
# Sequência linear: cada tarefa depende só da anterior, e só roda se ela terminar bem.
for anterior, tarefa in zip([None, *ORDEM], ORDEM, strict=False):
    assert dag.get_task(tarefa).upstream_task_ids == ({anterior} if anterior else set()), tarefa
    assert dag.get_task(tarefa).trigger_rule == "all_success"
assert all(t.deferrable is False for t in dag.tasks)  # adiadas, as tarefas contornariam a subclasse

# Portão de qualidade depois de cada camada: o mesmo job Glue, com a camada a avaliar. É o job
# que chama o AWS Glue Data Quality e registra a aprovação; a DAG só o dispara e espera.
classe_com_nova_tentativa = type(dag.get_task("bronze"))
assert classe_com_nova_tentativa.__name__ == "GlueJobComNovaTentativa"
for camada in ("bronze", "silver", "gold"):
    portao = dag.get_task(f"qualidade_{camada}")
    assert portao.job_name == "saldo-contrato-dev-qualidade", portao.job_name
    assert portao.script_args.keys() == {"--dt_processamento", "--camada"}
    assert portao.script_args["--camada"] == camada
    # O job de qualidade não tem nova tentativa no Glue: operador padrão, falha na hora.
    assert type(portao) is GlueJobOperator
    assert portao.execution_timeout == timedelta(minutes=14)
    assert (
        portao.script_args["--dt_processamento"] == dag.get_task("bronze").script_args["--dt_processamento"]
    )

# O agendamento vem da variável SALDO_AGENDAMENTO (o make dag-test define a de produção).
assert dag.schedule == "0 22 * * *", dag.schedule
assert dag.catchup is False and dag.max_active_runs == 1
assert dag.dagrun_timeout == timedelta(hours=4)
assert str(dag.timezone) == "America/Sao_Paulo"

for camada in ("bronze", "silver", "gold"):
    tarefa = dag.get_task(camada)
    assert type(tarefa) is classe_com_nova_tentativa
    assert tarefa.job_name == f"saldo-contrato-dev-{camada}", tarefa.job_name
    assert set(tarefa.script_args) == {"--dt_processamento"}
for tarefa in dag.tasks:
    assert tarefa.depends_on_past is False and tarefa.retries == 0  # quem repete é o job Glue
    assert tarefa.stop_job_run_on_kill is True
    assert tarefa.wait_for_completion is True

# Pior caso da janela: o limite de cada tarefa já cobre as duas tentativas do job no Glue.
pior_caso = sum((t.execution_timeout for t in dag.tasks), timedelta())
assert pior_caso == timedelta(minutes=237), pior_caso
assert pior_caso <= dag.dagrun_timeout, f"pior caso {pior_caso} estoura a janela {dag.dagrun_timeout}"


# A tarefa acompanha a nova tentativa que o Glue cria quando a primeira execução falha.
class _GlueFalso:
    """Simula o Glue: a 1ª execução falha; a nova tentativa (PreviousRunId) termina bem."""

    def __init__(self, repete, nova_falha=False):
        self.repete, self.nova_falha, self.acompanhadas = repete, nova_falha, []
        self.conn = self

    def get_job_runs(self, JobName, MaxResults):  # noqa: N803 (nomes da API da AWS)
        return {"JobRuns": [{"Id": "jr_1_attempt_1", "PreviousRunId": "jr_1"}] if self.repete else []}

    def job_completion(self, job_name, run_id, verbose=False):
        self.acompanhadas.append(run_id)
        if self.nova_falha:
            raise AirflowException("a nova tentativa também falhou")
        return {"JobRunState": "SUCCEEDED", "JobRunId": run_id}


def executar_com_falha_na_primeira(repete, nova_falha=False, run_id="jr_1"):
    tarefa = dag.get_task("silver")
    falso = _GlueFalso(repete, nova_falha)
    tarefa.hook = falso  # cached_property: substituível na instância
    tarefa._job_run_id = run_id
    tarefa.ESPERA_S = 0
    falha = AirflowException("primeira tentativa falhou")
    with mock.patch.object(GlueJobOperator, "execute", side_effect=falha):
        try:
            return tarefa.execute({}), falso.acompanhadas
        except AirflowException:
            return None, falso.acompanhadas


assert executar_com_falha_na_primeira(repete=True) == ("jr_1_attempt_1", ["jr_1_attempt_1"])
assert executar_com_falha_na_primeira(repete=False) == (None, [])  # sem nova tentativa: falha
# A nova tentativa também falha: a tarefa falha.
assert executar_com_falha_na_primeira(repete=True, nova_falha=True) == (None, ["jr_1_attempt_1"])
# Falha antes de o job ser iniciado: não acompanha execução nenhuma.
assert executar_com_falha_na_primeira(repete=True, run_id=None) == (None, [])


# O portão de qualidade usa o operador padrão: a falha do job é a falha da tarefa, sem procurar
# uma nova tentativa que o Glue não fará.
def executar_portao_com_falha():
    portao = dag.get_task("qualidade_silver")
    falso = _GlueFalso(repete=True)
    portao.hook = falso
    with mock.patch.object(GlueJobOperator, "execute", side_effect=AirflowException("qualidade reprovada")):
        try:
            portao.execute({})
        except AirflowException as erro:
            return str(erro), falso.acompanhadas


assert executar_portao_com_falha() == ("qualidade reprovada", [])


def dia_processado(data_logica, conf=None, disparo=None):
    """Renderiza --dt_processamento como o Airflow 3 faz: ambiente Jinja da própria DAG e, no
    contexto, o objeto de execução que o Task SDK entrega (datas em datetime comum, UTC).

    O contexto só tem dag_run: num disparo manual sem data lógica o Airflow 3 não fornece
    data_interval_end, e o ambiente da DAG recusa variável inexistente.
    """
    execucao = DagRunDoSdk.model_construct(
        conf=conf, logical_date=data_logica, run_after=disparo or data_logica
    )
    tarefa = dag.get_task("bronze")
    return tarefa.render_template(tarefa.script_args, {"dag_run": execucao})["--dt_processamento"]


def utc(*partes):
    return datetime(*partes, tzinfo=UTC)  # datetime comum, não pendulum: é o que o Airflow 3 entrega


# A execução agendada das 22:00 de Brasília do dia 20 (01:00 UTC do dia 21) processa o dia 20.
assert dia_processado(utc(2026, 8, 21, 1, 0)) == "2026-08-20"
# Disparo manual com o dia informado: vale o informado.
assert dia_processado(utc(2026, 8, 21, 1, 0), {"dt_processamento": "2026-08-18"}) == "2026-08-18"
# Disparo manual sem data lógica e sem o dia: o dia do disparo, no horário de Brasília.
assert dia_processado(None, disparo=utc(2026, 8, 25, 13, 0)) == "2026-08-25"
assert dia_processado(None, disparo=utc(2026, 8, 26, 2, 0)) == "2026-08-25"  # 23:00 do dia 25
assert dia_processado(None, {}, utc(2026, 8, 25, 13, 0)) == "2026-08-25"  # conf vazio
assert dia_processado(None, {"dt_processamento": "2026-08-18"}, utc(2026, 8, 25, 13, 0)) == "2026-08-18"

print("DAG válida:", " -> ".join(ORDEM), f"({len(dag.tasks)} tarefas);")
print("pior caso da janela:", pior_caso)

# Sem a variável (Airflow local), a DAG não tem agendamento: só disparo manual.
with mock.patch.dict("os.environ", {"SALDO_AGENDAMENTO": ""}):
    sem_agenda = DagBag(dag_folder="dags").dags["fin_saldo_contrato_diario"]
assert sem_agenda.schedule is None, sem_agenda.schedule
print("sem SALDO_AGENDAMENTO: sem agendamento, só disparo manual")

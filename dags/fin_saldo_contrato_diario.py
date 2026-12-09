"""DAG do fechamento diário de saldo por contrato (Amazon MWAA).

bronze -> silver -> gold, um dia por execução. A DAG só orquestra: dispara os jobs Glue na ordem e
espera cada um terminar. Regras de negócio, quarentena e idempotência ficam nos jobs; a nova
tentativa em caso de falha é do próprio job Glue (max_retries = 1 no Terraform); alertas ficam no
EventBridge/CloudWatch (Terraform).

O portão de qualidade de cada camada roda dentro do job dela: depois de gravar, o job avalia o
dia com o AWS Glue Data Quality (regras em DQDL, no mesmo cluster) e, se todas as regras passam,
registra a aprovação na tabela de controle. Com regra reprovada o job falha, a tarefa falha, a
camada seguinte não roda e sai um alerta. O dia só está fechado quando a gold é aprovada.
O portão não depende desta DAG: sem a aprovação registrada, o job seguinte se recusa a rodar.

Agendamento: só existe se a variável SALDO_AGENDAMENTO estiver definida (num MWAA de produção,
"0 22 * * *": 22:00 de Brasília, o início da janela). Sem ela, a DAG só roda por disparo manual;
é o caso do Airflow local.

Reprocessar um dia: disparar a DAG com {"dt_processamento": "AAAA-MM-DD"}. Como saldo acumulado
e unicidade dependem dos dias anteriores, reprocessar um dia exige reprocessar os seguintes,
em ordem. Quem impõe a ordem são os próprios jobs (tabela de controle): fora de ordem, bloqueiam.

Disparo manual SEM dt_processamento processa o dia do próprio disparo (horário de Brasília).
Em disparo manual, informe sempre o dia.
"""

import os
import time
from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowException
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.sdk import DAG, Asset  # Airflow 3: a definição de DAG e de ativo vem do Task SDK

FUSO = pendulum.timezone("America/Sao_Paulo")
# Sem valor padrão: num ambiente sem a variável, a DAG falha na importação em vez de chamar os
# jobs de outro ambiente. No MWAA, a variável é definida no script de inicialização do ambiente.
PREFIXO_JOBS = f"saldo-contrato-{os.environ['SALDO_AMBIENTE_AWS']}"

# Sem a variável, não há agendamento: a DAG só roda quando alguém dispara. Assim, despausar a DAG
# num Airflow local não cria execuções sozinhas na AWS.
AGENDAMENTO = os.environ.get("SALDO_AGENDAMENTO") or None

# Dia a processar: o informado no disparo manual ou, sem ele, o dia da execução no horário de
# Brasília (a agendada das 22:00 do dia D processa o dia D). Os dois valores vêm do objeto da
# execução: no Airflow 3, um disparo manual pode não ter data lógica, e aí vale o momento do
# disparo (run_after). As datas desse objeto são datetime comuns, em UTC; o filtro abaixo as
# leva para o fuso de Brasília.
DT_PROCESSAMENTO = (
    "{{ (dag_run.conf or {}).get('dt_processamento') "
    "or ((dag_run.logical_date or dag_run.run_after) | dia_em_brasilia) }}"
)


# Ativo (Asset, Airflow 3) que a última tarefa atualiza quando termina bem: "o dia fechou".
# Outra DAG pode ser agendada por ele (schedule=[DIA_FECHADO]) e rodar quando o saldo do dia
# estiver aprovado, em vez de por horário; a interface mostra quem produz e quem consome.
# Nenhuma DAG deste repositório o consome ainda.
DIA_FECHADO = Asset("saldo_contrato_dia_fechado")


def dia_em_brasilia(instante) -> str:
    """Dia (AAAA-MM-DD) de um instante com fuso, visto de Brasília."""
    return instante.astimezone(FUSO).strftime("%Y-%m-%d")


class GlueJobComNovaTentativa(GlueJobOperator):
    """Dispara o job Glue e acompanha também a nova tentativa que o próprio Glue faz.

    O operador padrão acompanha só a execução que ele iniciou. Quando ela falha e o job tem
    max_retries = 1, o Glue cria OUTRA execução (com PreviousRunId apontando para a primeira).
    Sem isto, a tarefa falharia na primeira tentativa enquanto o Glue ainda repete, e as etapas
    seguintes não rodariam mesmo que a repetição desse certo.
    """

    ESPERA_S, VERIFICACOES = 15, 8  # até 2 minutos para a nova execução aparecer

    def execute(self, context):
        try:
            return super().execute(context)
        except AirflowException:
            if self._job_run_id is None:
                raise  # falhou antes de o job ser iniciado: não há execução para acompanhar
            nova = self._nova_tentativa()
            if nova is None:
                raise  # o Glue não repetiu (ou já era a última tentativa): falha de verdade
            self.log.info("Primeira tentativa falhou; acompanhando a nova tentativa do Glue: %s", nova)
            self._job_run_id = nova  # para on_kill interromper a execução certa
            self.hook.job_completion(self.job_name, nova, self.verbose)
            return nova

    def _nova_tentativa(self) -> str | None:
        for _ in range(self.VERIFICACOES):
            execucoes = self.hook.conn.get_job_runs(JobName=self.job_name, MaxResults=10)
            for execucao in execucoes["JobRuns"]:
                if execucao.get("PreviousRunId") == self._job_run_id:
                    return execucao["Id"]
            time.sleep(self.ESPERA_S)
        return None


with DAG(
    dag_id="fin_saldo_contrato_diario",
    description="Fechamento diário do saldo por contrato: bronze, silver e gold, cada um com o seu portão",
    schedule=AGENDAMENTO,
    start_date=pendulum.datetime(2026, 8, 20, tz=FUSO),
    user_defined_filters={"dia_em_brasilia": dia_em_brasilia},
    catchup=False,  # dias passados são reprocessados de propósito, não por acúmulo
    max_active_runs=1,  # um dia de cada vez
    dagrun_timeout=timedelta(hours=4),  # janela 22:00 -> 02:00; depois disso, a execução é dada como falha
    default_args={
        "owner": "squad-contabil",
        # Sem depends_on_past: ele prenderia o reprocessamento manual depois de uma falha.
        # A ordem entre os dias é imposta pelos jobs, que bloqueiam se um dia anterior estiver aberto.
        # Sem retries aqui: quem repete é o job Glue (max_retries = 1). Repetir nos dois lugares
        # multiplicaria as tentativas (2 x 2 = 4) e estouraria a janela.
        "retries": 0,
    },
    tags=["financas", "contabilidade", "saldo-contrato"],
) as dag:

    def camada(tarefa: str, nome: str, limite: timedelta, produz: list | None = None) -> GlueJobOperator:
        return GlueJobComNovaTentativa(
            # O id diz o que a tarefa faz (verbo + camada). Trocar o id depois de a DAG ter
            # histórico faz o Airflow tratá-la como tarefa nova: o nome é escolhido antes.
            task_id=tarefa,
            job_name=f"{PREFIXO_JOBS}-{nome}",
            outlets=produz or [],
            # Os demais argumentos (warehouse, caminhos, limites) estão na definição do job.
            script_args={"--dt_processamento": DT_PROCESSAMENTO},
            wait_for_completion=True,
            deferrable=False,  # adiada, a tarefa não passaria pelo acompanhamento da nova tentativa
            stop_job_run_on_kill=True,  # tarefa interrompida também interrompe o job no Glue
            execution_timeout=limite,
        )

    # Limite da tarefa = duas tentativas do job no Glue (timeouts de 25, 40 e 25 min) com folga.
    # O portão de qualidade está dentro do job e do limite dele. Pior caso: 55 + 85 + 55 = 195 min,
    # dentro da janela de 240.
    bronze = camada("ingerir_bronze", "bronze", timedelta(minutes=55))
    silver = camada("validar_silver", "silver", timedelta(minutes=85))
    # Só a gold aprovada fecha o dia: é ela que atualiza o ativo.
    gold = camada("consolidar_gold", "gold", timedelta(minutes=55), produz=[DIA_FECHADO])

    bronze >> silver >> gold

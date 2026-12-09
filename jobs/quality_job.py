"""Job Glue (PySpark): reavaliação avulsa do portão de qualidade de uma camada, um dia por execução.

No fechamento do dia o portão roda dentro do job de cada camada (quality_gate.portao_da_camada),
sem cluster à parte. Este job fica para reavaliar uma camada à mão, sem regravá-la: depois de
mudar uma regra, por exemplo. Atenção: reavaliar reabre o portão do dia ANTES de avaliar, e isso
invalida as etapas seguintes desse dia e dos dias posteriores, mesmo que a avaliação aprove; eles
têm de ser refeitos em ordem. Avalia a tabela principal da camada com as regras DQDL
(src/saldo_contrato/rules/<camada>.dqdl) e, se todas passarem, registra no controle a etapa
qualidade_<camada>. Sem essa etapa, o job seguinte não roda: a silver exige qualidade_bronze, a
gold exige qualidade_silver, e o dia só está fechado com qualidade_gold.

Na AWS a avaliação é do AWS Glue Data Quality: com --motor_qualidade transform, pelo transform
EvaluateDataQuality dentro deste job; com catalogo (o padrão), por uma avaliação que o job pede
ao serviço e espera. Localmente, a avaliação é a do avaliador em saldo_contrato.dqdl.

Uso local:  python jobs/quality_job.py --dt_processamento 2026-08-20 --camada silver
No Glue:    os mesmos argumentos, mais --ambiente aws, --warehouse s3://..., --prefixo_regras
            (os conjuntos de regras se chamam <prefixo_regras>-<camada>) e --role_qualidade
            (a role que o Glue Data Quality assume para ler as tabelas).
"""

import time

from saldo_contrato import control, dqdl, quality_gate
from saldo_contrato.config import criar_spark
from saldo_contrato.iceberg_io import nome_tabela
from saldo_contrato.logging_utils import LogJob
from saldo_contrato.params import ler_parametros

JOB = "qualidade_job"
# Etapa que tem de estar concluída antes de avaliar a camada (None: a bronze não grava etapa).
EXIGE = {"bronze": None, "silver": control.SILVER, "gold": control.GOLD}
ETAPA = quality_gate.ETAPA


def cliente_glue():
    import boto3  # só existe no ambiente do Glue; localmente a avaliação não usa a AWS

    return boto3.client("glue")


def executar(argv: list[str] | None = None) -> None:
    p = ler_parametros(
        JOB,
        extras=("camada",),
        opcionais={
            "prefixo_regras": "",
            "role_qualidade": "",
            "workers_avaliacao": "5",
            "motor_qualidade": "catalogo",
        },
        argv=argv,
    )
    dia, camada = p.dt_processamento, p.camada
    log = LogJob(JOB, p.run_id, dia.isoformat())
    inicio = time.monotonic()

    try:
        if camada not in dqdl.CAMADAS:
            raise ValueError(f"--camada deve ser uma de {dqdl.CAMADAS} (veio {camada!r}).")
        if p.motor_qualidade not in ("catalogo", "transform"):
            raise ValueError(
                f"--motor_qualidade deve ser catalogo ou transform (veio {p.motor_qualidade!r})."
            )
        log.info("job_iniciado", ambiente=p.ambiente, camada=camada, motor=p.motor_qualidade)
        spark = criar_spark(JOB, p.ambiente, p.warehouse)

        tabela = nome_tabela(camada, dqdl.TABELA_AVALIADA[camada])
        if not spark.catalog.tableExists(tabela):
            raise quality_gate.QualidadeReprovada(
                f"A tabela {tabela} ainda não existe: rode o job da {camada} antes."
            )
        if spark.table(tabela).filter(f"{dqdl.COLUNA_DO_DIA[camada]} = DATE'{dia}'").isEmpty():
            raise quality_gate.QualidadeReprovada(
                f"{tabela} não tem linhas de {dia}: rode o job da {camada} antes."
            )
        # Qual execução do job da camada gravou o que vai ser avaliado (a bronze não registra etapa).
        avaliada = control.execucao_da_etapa(spark, dia, EXIGE[camada]) if EXIGE[camada] else None
        if EXIGE[camada] and avaliada is None:
            raise quality_gate.QualidadeReprovada(
                f"A etapa {EXIGE[camada]} de {dia} não está concluída: rode o job da {camada} antes."
            )

        # O portão fica aberto enquanto a tabela é avaliada: se reprovar (ou o job cair), a etapa
        # seguinte não roda e, na gold, o dia deixa de estar fechado. As etapas seguintes do dia e
        # os dias posteriores também deixam de valer até serem refeitos.
        control.invalidar_a_partir_de(spark, dia, ETAPA[camada])

        if p.ambiente == "aws" and p.motor_qualidade == "transform":
            resultado, alertas = quality_gate.avaliar_no_job(
                spark, camada, dia, f"{p.prefixo_regras}-{camada}"
            )
        elif p.ambiente == "aws":
            resultado, alertas = quality_gate.avaliar_no_glue(
                cliente_glue(),
                camada,
                dia,
                f"{p.prefixo_regras}-{camada}",
                p.role_qualidade,
                workers=int(p.workers_avaliacao),
            )
        else:
            resultado, alertas = quality_gate.avaliar_local(spark, camada, dia)
        reprovadas = sum(1 for _, aprovada, _ in resultado if not aprovada)
        log.info("qualidade_avaliada", camada=camada, regras=len(resultado), regras_reprovadas=reprovadas)
        # Regra de alerta reprovada avisa e não bloqueia: fica no log, e na AWS o resultado do
        # conjunto de alerta dispara o aviso por e-mail (EventBridge -> SNS).
        for regra, aprovada, detalhe in alertas:
            if not aprovada:
                log.info("alerta_de_qualidade", camada=camada, regra=regra[:300], detalhe=detalhe[:300])
        quality_gate.exigir_aprovacao(camada, resultado)

        # A avaliação leva minutos. Se nesse intervalo o job da camada caiu no meio ou rodou de
        # novo (outra execução concluiu a etapa), o que foi avaliado já não é o que está na
        # tabela, e a aprovação não vale.
        if EXIGE[camada] and control.execucao_da_etapa(spark, dia, EXIGE[camada]) != avaliada:
            raise quality_gate.QualidadeReprovada(
                f"A etapa {EXIGE[camada]} de {dia} foi refeita durante a avaliação: avalie de novo."
            )
        control.concluir(spark, dia, ETAPA[camada], p.run_id)  # aprovada: a etapa seguinte pode rodar

        if camada == "gold":
            log.info("dia_fechado", camada=camada)  # é este evento que alimenta a métrica de fechamento
        log.info(
            "job_concluido",
            camada=camada,
            regras=len(resultado),
            regras_reprovadas=0,
            duracao_s=round(time.monotonic() - inicio, 1),
        )
    except Exception as erro:
        log.erro(
            "job_falhou", camada=camada, motivo=str(erro)[:500], duracao_s=round(time.monotonic() - inicio, 1)
        )
        raise


if __name__ == "__main__":
    executar()

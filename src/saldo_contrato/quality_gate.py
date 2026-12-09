"""Portão de qualidade de uma camada: avalia o dia com as regras DQDL e devolve o resultado.

A avaliação olha só as linhas do dia processado, e não a tabela inteira: o tempo dela não cresce
com o histórico. A unicidade de id_transacao contra todos os dias anteriores é garantida pelo
job da silver; aqui a regra de chave confere o dia.

Na AWS quem avalia é o AWS Glue Data Quality, de um de dois jeitos (--motor_qualidade):

- ``transform``: o transform EvaluateDataQuality roda dentro deste job, sobre as linhas do dia que
  o job já leu. É o modo que a AWS indica para pipelines (o dado já está na memória, não há um
  segundo cluster), e o resultado é publicado no serviço do mesmo jeito.
- ``catalogo``: o job pede ao serviço uma avaliação da tabela registrada no Glue Data Catalog,
  espera e lê o resultado. O serviço sobe um cluster próprio e lê a tabela de novo.

Nos dois, a nota e o resultado de cada regra ficam no Glue Data Quality e uma reprovação gera
evento no EventBridge. Fora da AWS, a avaliação é a do avaliador local (dqdl.py).
"""

import time
from datetime import date

from pyspark.sql import SparkSession

from saldo_contrato import control, dqdl
from saldo_contrato.iceberg_io import nome_tabela

# Etapa do controle que cada portão conclui. Sem ela, a camada seguinte não roda; o dia só está
# fechado com a da gold.
ETAPA = {
    "bronze": control.QUALIDADE_BRONZE,
    "silver": control.QUALIDADE_SILVER,
    "gold": control.QUALIDADE_GOLD,
}

ESTADOS_FINAIS = {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"}
PRAZO_MINUTOS = 8  # prazo da avaliação no Glue Data Quality


class QualidadeReprovada(Exception):
    """A tabela da camada não passou nas regras; a etapa seguinte não pode rodar."""


Resultado = list[tuple[str, bool, str]]  # (regra, aprovada, detalhe)
SUFIXO_ALERTA = "-alerta"  # o conjunto de regras de alerta se chama <conjunto da camada>-alerta


def avaliar_local(spark: SparkSession, camada: str, dia: date) -> tuple[Resultado, Resultado]:
    """Devolve (regras que bloqueiam, regras de alerta)."""
    alertas = []
    if camada in dqdl.CAMADAS_COM_ALERTA:
        alertas = dqdl.avaliar(_do_dia(spark, camada, dia, alerta=True), dqdl.ler_regras(camada, alerta=True))
    return dqdl.avaliar(_do_dia(spark, camada, dia), dqdl.ler_regras(camada)), alertas


def _do_dia(spark: SparkSession, camada: str, dia: date, alerta: bool = False):
    """As linhas do dia na tabela avaliada: a principal da camada ou a das regras de alerta."""
    tabela = dqdl.TABELA_DE_ALERTA[camada] if alerta else dqdl.TABELA_AVALIADA[camada]
    return spark.table(nome_tabela(camada, tabela)).filter(f"{dqdl.COLUNA_DO_DIA[camada]} = DATE'{dia}'")


def consulta_do_dia(camada: str, dia: date, alerta: bool = False) -> str:
    """Consulta de pré-processamento do Glue Data Quality: só as linhas do dia avaliado.

    O formato da referência à tabela, com database e tabela dentro de um único par de crases, é
    o que a documentação exige (Glue Developer Guide, "Getting started with AWS Glue Data Quality
    for the Data Catalog", seção "Using preprocessing queries": "The table reference must be
    formatted as `databaseName.tableName` using backticks").
    """
    tabela = f"{camada}.{dqdl.TABELA_DE_ALERTA[camada] if alerta else dqdl.TABELA_AVALIADA[camada]}"
    return f"SELECT * FROM `{tabela}` WHERE {dqdl.COLUNA_DO_DIA[camada]} = DATE'{dia}'"


def avaliar_no_glue(
    glue, camada: str, dia: date, regras: str, role: str, workers: int = 5, dormir=time.sleep
) -> tuple[Resultado, Resultado]:
    """Pede ao Glue Data Quality a avaliação do dia na tabela da camada.

    Devolve (regras que bloqueiam, regras de alerta), cada uma como (regra, aprovada, detalhe).
    ``glue`` é o cliente boto3 do Glue; ``regras`` é o nome do conjunto de regras registrado
    pelo Terraform; ``role`` é a role que o serviço assume para ler a tabela; ``workers`` é o
    número de workers de cada avaliação (o padrão do serviço é 5).

    O serviço aceita um conjunto de regras por avaliação ("You can only specify up to one
    ruleset name"). Nas camadas com alerta, o conjunto ``<regras>-alerta`` é uma segunda
    avaliação, pedida junto com a primeira para as duas rodarem ao mesmo tempo.
    """
    conjuntos = [regras, *([regras + SUFIXO_ALERTA] if camada in dqdl.CAMADAS_COM_ALERTA else [])]
    avaliacoes = [
        glue.start_data_quality_ruleset_evaluation_run(
            DataSource={
                "DataQualityGlueTable": {
                    "DatabaseName": camada,
                    "TableName": (
                        dqdl.TABELA_DE_ALERTA[camada]
                        if conjunto.endswith(SUFIXO_ALERTA)
                        else dqdl.TABELA_AVALIADA[camada]
                    ),
                    "PreProcessingQuery": consulta_do_dia(camada, dia, conjunto.endswith(SUFIXO_ALERTA)),
                }
            },
            Role=role,
            RulesetNames=[conjunto],
            NumberOfWorkers=workers,
            Timeout=PRAZO_MINUTOS,
            # Publica no CloudWatch quantas regras passaram e quantas falharam (painel do pipeline).
            AdditionalRunOptions={"CloudWatchMetricsEnabled": True},
        )["RunId"]
        for conjunto in conjuntos
    ]
    resultado = _esperar_resultado(glue, avaliacoes[0], dormir)
    if not resultado:
        raise QualidadeReprovada(
            f"Avaliação {avaliacoes[0]} do Glue Data Quality não trouxe nenhuma regra."
        )
    try:
        alertas = _esperar_resultado(glue, avaliacoes[1], dormir) if len(avaliacoes) > 1 else []
    except QualidadeReprovada as erro:
        # A avaliação de alerta que não termina não bloqueia o dia: vira ela mesma um alerta.
        alertas = [(conjuntos[1], False, str(erro))]
    return resultado, alertas


def _esperar_resultado(glue, avaliacao: str, dormir) -> Resultado:
    """Espera a avaliação terminar e devolve (regra, aprovada, detalhe) de cada regra."""
    resposta = {"Status": "STARTING"}
    for _ in range((PRAZO_MINUTOS + 1) * 4):  # consulta a cada 15 s, um minuto além do prazo do serviço
        resposta = glue.get_data_quality_ruleset_evaluation_run(RunId=avaliacao)
        if resposta["Status"] in ESTADOS_FINAIS:
            break
        dormir(15)
    if resposta["Status"] != "SUCCEEDED":
        raise QualidadeReprovada(
            f"Avaliação {avaliacao} do Glue Data Quality terminou em {resposta['Status']}."
        )
    if not resposta.get("ResultIds"):
        raise QualidadeReprovada(f"Avaliação {avaliacao} do Glue Data Quality terminou sem resultado.")
    return [
        # O que não é PASS (FAIL ou ERROR) conta como reprovação.
        (regra["Name"], regra["Result"] == "PASS", regra.get("Description", ""))
        for id_resultado in resposta["ResultIds"]
        for regra in glue.get_data_quality_result(ResultId=id_resultado)["RuleResults"]
    ]


def _avaliar_com_o_transform(do_dia, regras: str, contexto: str) -> Resultado:
    """Chama o transform EvaluateDataQuality do Glue. Só existe dentro de um job Glue."""
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.transforms import SelectFromCollection
    from awsgluedq.transforms import EvaluateDataQuality

    quadro = DynamicFrame.fromDF(do_dia, GlueContext(do_dia.sparkSession.sparkContext), "do_dia")
    avaliado = EvaluateDataQuality().process_rows(
        frame=quadro,
        ruleset=regras,
        publishing_options={
            # Nome sob o qual o resultado, as estatísticas e as métricas aparecem no Glue Data
            # Quality e no CloudWatch. É também a série que a detecção de anomalias acompanha.
            "dataQualityEvaluationContext": contexto,
            "enableDataQualityCloudWatchMetrics": True,
            "enableDataQualityResultsPublishing": True,
        },
        additional_options={
            # Detecção de anomalias: o serviço guarda as estatísticas das regras e do bloco
            # Analyzers a cada execução e, com pelo menos três pontos, passa a apontar o valor
            # que foge do previsto. Anomalia é observação: não reprova regra nem bloqueia o dia.
            "observations.scope": "ALL",
            "performanceTuning.caching": "CACHE_NOTHING",  # o job não reusa o quadro avaliado
        },
    )
    resultado = SelectFromCollection.apply(dfc=avaliado, key="ruleOutcomes").toDF()
    return [
        (linha["Rule"], linha["Outcome"] == "Passed", linha["FailureReason"] or "")
        for linha in resultado.collect()
    ]


def avaliar_no_job(
    spark: SparkSession, camada: str, dia: date, contexto: str, transform=_avaliar_com_o_transform
) -> tuple[Resultado, Resultado]:
    """Avalia o dia dentro do próprio job, com o transform do Glue Data Quality.

    Devolve (regras que bloqueiam, regras de alerta). As regras são os mesmos arquivos DQDL do
    pacote. ``contexto`` é o nome do conjunto da camada; o das regras de alerta leva o sufixo
    ``-alerta`` e avalia a tabela das regras de alerta (dqdl.TABELA_DE_ALERTA).
    """
    resultado = transform(_do_dia(spark, camada, dia), dqdl.ler_regras(camada), contexto)
    alertas = []
    if camada in dqdl.CAMADAS_COM_ALERTA:
        try:
            alertas = transform(
                _do_dia(spark, camada, dia, alerta=True),
                dqdl.ler_regras(camada, alerta=True),
                contexto + SUFIXO_ALERTA,
            )
        except Exception as erro:
            # Como no caminho por catálogo: a avaliação de alerta que não termina não bloqueia o
            # dia, vira ela mesma um alerta.
            alertas = [(contexto + SUFIXO_ALERTA, False, str(erro)[:500])]
    if not resultado:
        raise QualidadeReprovada(f"A avaliação da {camada} no job não trouxe nenhuma regra.")
    return resultado, alertas


def portao_da_camada(spark, log, camada: str, dia: date, run_id: str, ambiente: str, contexto: str) -> int:
    """Portão de qualidade dentro do job da camada: é o último passo do job, depois de gravar.

    Avalia as linhas do dia que o job acabou de gravar (na AWS, pelo transform do Glue Data
    Quality, neste mesmo cluster; fora dela, pelo avaliador local) e, com todas as regras
    aprovadas, conclui a etapa ``qualidade_<camada>`` no controle. Reprovada, levanta
    ``QualidadeReprovada``: o job termina em falha, a etapa não é concluída e a camada seguinte
    não roda. Devolve o número de regras avaliadas.

    Regra de alerta reprovada avisa e não bloqueia: fica no log e, na AWS, o resultado
    publicado dispara o aviso (EventBridge -> SNS).
    """
    if ambiente == "aws":
        resultado, alertas = avaliar_no_job(spark, camada, dia, contexto)
    else:
        resultado, alertas = avaliar_local(spark, camada, dia)
    reprovadas = sum(1 for _, aprovada, _ in resultado if not aprovada)
    log.info("portao_de_qualidade", camada=camada, regras=len(resultado), regras_reprovadas=reprovadas)
    for regra, aprovada, detalhe in alertas:
        if not aprovada:
            log.info("alerta_de_qualidade", camada=camada, regra=regra[:300], detalhe=detalhe[:300])
    exigir_aprovacao(camada, resultado)
    control.concluir(spark, dia, ETAPA[camada], run_id)
    if camada == "gold":
        log.info("dia_fechado", camada=camada)  # é este evento que alimenta a métrica de fechamento
    return len(resultado)


def exigir_aprovacao(camada: str, resultado: list[tuple[str, bool, str]]) -> None:
    reprovadas = [f"{regra} ({detalhe})" for regra, aprovada, detalhe in resultado if not aprovada]
    if reprovadas:
        raise QualidadeReprovada(
            f"Qualidade da {camada} reprovada em {len(reprovadas)} regra(s): " + "; ".join(reprovadas)
        )

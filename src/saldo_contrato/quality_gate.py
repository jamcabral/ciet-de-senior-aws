"""Portão de qualidade de uma camada: avalia o dia com as regras DQDL e devolve o resultado.

A avaliação olha só as linhas do dia processado, e não a tabela inteira: o tempo dela não cresce
com o histórico. A unicidade de id_transacao contra todos os dias anteriores é garantida pelo
job da silver; aqui a regra de chave confere o dia.

Na AWS quem avalia é o AWS Glue Data Quality: o job pede a avaliação ao serviço, espera e lê o
resultado (nota e resultado de cada regra ficam no Glue Data Catalog, e uma reprovação gera
evento no EventBridge). Fora da AWS, a avaliação é a do avaliador local (dqdl.py).
"""

import time
from datetime import date

from pyspark.sql import SparkSession

from saldo_contrato import dqdl
from saldo_contrato.iceberg_io import nome_tabela

ESTADOS_FINAIS = {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"}
PRAZO_MINUTOS = 8  # prazo da avaliação no Glue Data Quality


class QualidadeReprovada(Exception):
    """A tabela da camada não passou nas regras; a etapa seguinte não pode rodar."""


Resultado = list[tuple[str, bool, str]]  # (regra, aprovada, detalhe)
SUFIXO_ALERTA = "-alerta"  # o conjunto de regras de alerta se chama <conjunto da camada>-alerta


def avaliar_local(spark: SparkSession, camada: str, dia: date) -> tuple[Resultado, Resultado]:
    """Devolve (regras que bloqueiam, regras de alerta)."""
    tabela = spark.table(nome_tabela(camada, dqdl.TABELA_AVALIADA[camada]))
    do_dia = tabela.filter(f"{dqdl.COLUNA_DO_DIA[camada]} = DATE'{dia}'")
    alertas = []
    if camada in dqdl.CAMADAS_COM_ALERTA:
        alertas = dqdl.avaliar(do_dia, dqdl.ler_regras(camada, alerta=True))
    return dqdl.avaliar(do_dia, dqdl.ler_regras(camada)), alertas


def consulta_do_dia(camada: str, dia: date) -> str:
    """Consulta de pré-processamento do Glue Data Quality: só as linhas do dia avaliado.

    O formato da referência à tabela, com database e tabela dentro de um único par de crases, é
    o que a documentação exige (Glue Developer Guide, "Getting started with AWS Glue Data Quality
    for the Data Catalog", seção "Using preprocessing queries": "The table reference must be
    formatted as `databaseName.tableName` using backticks").
    """
    tabela = f"{camada}.{dqdl.TABELA_AVALIADA[camada]}"
    return f"SELECT * FROM `{tabela}` WHERE {dqdl.COLUNA_DO_DIA[camada]} = DATE'{dia}'"


def avaliar_no_glue(
    glue, camada: str, dia: date, regras: str, role: str, workers: int = 5, dormir=time.sleep
) -> tuple[Resultado, Resultado]:
    """Pede ao Glue Data Quality a avaliação do dia na tabela da camada.

    Devolve (regras que bloqueiam, regras de alerta), cada uma como (regra, aprovada, detalhe).
    Nas camadas com alerta, o conjunto ``<regras>-alerta`` vai na mesma avaliação (um pedido, uma
    cobrança); o serviço devolve um resultado por conjunto, com o nome do conjunto.

    ``glue`` é o cliente boto3 do Glue; ``regras`` é o nome do conjunto de regras registrado
    pelo Terraform; ``role`` é a role que o serviço assume para ler a tabela; ``workers`` é o
    número de workers da avaliação (o padrão do serviço é 5).
    """
    avaliacao = glue.start_data_quality_ruleset_evaluation_run(
        DataSource={
            "DataQualityGlueTable": {
                "DatabaseName": camada,
                "TableName": dqdl.TABELA_AVALIADA[camada],
                "PreProcessingQuery": consulta_do_dia(camada, dia),
            }
        },
        Role=role,
        RulesetNames=[regras, *([regras + SUFIXO_ALERTA] if camada in dqdl.CAMADAS_COM_ALERTA else [])],
        NumberOfWorkers=workers,
        Timeout=PRAZO_MINUTOS,
        # Publica no CloudWatch quantas regras passaram e quantas falharam (painel do pipeline).
        AdditionalRunOptions={"CloudWatchMetricsEnabled": True},
    )["RunId"]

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

    resultado, alertas = [], []
    for id_resultado in resposta["ResultIds"]:
        do_conjunto = glue.get_data_quality_result(ResultId=id_resultado)
        # Sem o nome do conjunto, a regra conta como das que bloqueiam (o lado seguro).
        destino = alertas if do_conjunto.get("RulesetName", "").endswith(SUFIXO_ALERTA) else resultado
        for regra in do_conjunto["RuleResults"]:
            # O que não é PASS (FAIL ou ERROR) conta como reprovação.
            destino.append((regra["Name"], regra["Result"] == "PASS", regra.get("Description", "")))
    if not resultado:
        raise QualidadeReprovada(f"Avaliação {avaliacao} do Glue Data Quality não trouxe nenhuma regra.")
    return resultado, alertas


def exigir_aprovacao(camada: str, resultado: list[tuple[str, bool, str]]) -> None:
    reprovadas = [f"{regra} ({detalhe})" for regra, aprovada, detalhe in resultado if not aprovada]
    if reprovadas:
        raise QualidadeReprovada(
            f"Qualidade da {camada} reprovada em {len(reprovadas)} regra(s): " + "; ".join(reprovadas)
        )

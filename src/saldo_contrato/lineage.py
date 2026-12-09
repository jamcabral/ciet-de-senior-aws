"""Linhagem completa de cada job, publicada no AWS Glue Data Catalog.

No Glue 6.1 o Spark já envia a linhagem sozinho, uma vez por escrita, com o que consegue deduzir
do plano de execução. Essa dedução não é completa: quando o DataFrame gravado vem de um cache, ou
quando a tabela lida é a mesma que será gravada, parte das origens não aparece (foi o que se viu
em homologação: a bronze não aparecia como origem da silver).

Por isso cada job também declara, ao terminar bem, tudo o que leu e tudo o que gravou, num único
evento, pela API que a AWS oferece para isso (``PostLineageEvent``, eventos no formato
OpenLineage). As tabelas são identificadas do jeito que o catálogo espera, para o evento se juntar
ao mesmo grafo da captura automática (Glue Developer Guide, "Publishing lineage from third-party
and open-source sources", seção "Dataset identity"):

- tabela do Data Catalog: namespace ``arn:aws:glue:<região>:<conta>`` e nome ``table/<database>/<tabela>``;
- pasta no S3: namespace ``s3://<bucket>`` e nome ``/<caminho>``.

A linhagem é informação sobre o job, não parte do resultado: uma falha ao publicar vira aviso no
log e não derruba o job.
"""

import json
import re
import uuid
from datetime import UTC, date, datetime

PRODUTOR = "urn:saldo-contrato:jobs"
ESQUEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
NAMESPACE_DOS_JOBS = "saldo-contrato"


def pasta_s3(caminho: str) -> tuple[str, str]:
    """``s3://bucket-do-landing/tabela/2026/12/08/`` -> (``s3://bucket-do-landing``, ``/tabela``).

    A pasta do dia (e a da partição, em Parquet) fica de fora: a origem é a pasta do conjunto de
    dados, a mesma em todos os dias.
    """
    bucket, _, resto = caminho.removeprefix("s3://").removeprefix("s3a://").partition("/")
    partes = []
    for parte in resto.strip("/").split("/"):
        if re.fullmatch(r"\d+|\d{4}-\d{2}-\d{2}|\w+=.*", parte):
            break
        partes.append(parte)
    return f"s3://{bucket}", "/" + "/".join(partes)


def montar_evento(
    job: str,
    run_id: str,
    dia: date,
    entradas: list[tuple[str, str]],
    saidas: list[tuple[str, str]],
    agora: datetime | None = None,
) -> dict:
    """Evento OpenLineage de execução concluída. ``entradas`` e ``saidas`` são (namespace, nome)."""
    return {
        "eventType": "COMPLETE",
        "eventTime": (agora or datetime.now(UTC)).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        # O id da execução no Glue não é um UUID; este é sempre o mesmo para a mesma execução.
        "run": {"runId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{PRODUTOR}/{job}/{run_id}/{dia}"))},
        "job": {"namespace": NAMESPACE_DOS_JOBS, "name": job},
        "inputs": [{"namespace": namespace, "name": nome} for namespace, nome in entradas],
        "outputs": [{"namespace": namespace, "name": nome} for namespace, nome in saidas],
        "producer": PRODUTOR,
        "schemaURL": ESQUEMA,
    }


def _clientes():
    """Devolve (função que envia o evento, região, conta), com as credenciais da role do job."""
    import boto3  # só existe no ambiente do Glue

    sessao = boto3.session.Session()
    regiao = sessao.region_name
    conta = sessao.client("sts").get_caller_identity()["Account"]
    glue = sessao.client("glue")
    if hasattr(glue, "post_lineage_event"):
        return (lambda evento: glue.post_lineage_event(Event=evento)), regiao, conta
    # O boto3 que vem no Glue 6.1 é anterior à operação PostLineageEvent (visto em homologação:
    # "'Glue' object has no attribute 'post_lineage_event'"). A API é a mesma; aqui a chamada é
    # feita direto, assinada com as credenciais da sessão (Signature Version 4).
    return (lambda evento: _enviar_assinado(sessao, regiao, evento)), regiao, conta


def _enviar_assinado(sessao, regiao: str, evento: str) -> None:
    import urllib.request

    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest

    url = f"https://glue.{regiao}.amazonaws.com/"
    corpo = json.dumps({"Event": evento}).encode("utf-8")
    cabecalhos = {"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AWSGlue.PostLineageEvent"}
    pedido = AWSRequest(method="POST", url=url, data=corpo, headers=cabecalhos)
    SigV4Auth(sessao.get_credentials().get_frozen_credentials(), "glue", regiao).add_auth(pedido)
    envio = urllib.request.Request(url, data=corpo, headers=dict(pedido.headers), method="POST")  # noqa: S310
    with urllib.request.urlopen(envio, timeout=20) as resposta:  # noqa: S310 (endereço fixo do Glue)
        resposta.read()


def publicar(
    log, ambiente: str, job: str, run_id: str, dia: date, le: list[str], grava: list[str], clientes=_clientes
) -> bool:
    """Publica a linhagem do job: ``le`` e ``grava`` são tabelas (``database.tabela``) ou pastas
    do S3 (``s3://...``). Só na AWS. Devolve se publicou; nunca levanta exceção."""
    if ambiente != "aws":
        return False
    try:
        enviar, regiao, conta = clientes()
        catalogo = f"arn:aws:glue:{regiao}:{conta}"

        def conjunto(item: str) -> tuple[str, str]:
            if item.startswith(("s3://", "s3a://")):
                return pasta_s3(item)
            database, tabela = item.split(".")[-2:]
            return catalogo, f"table/{database}/{tabela}"

        evento = montar_evento(job, run_id, dia, [conjunto(i) for i in le], [conjunto(i) for i in grava])
        enviar(json.dumps(evento, ensure_ascii=False))
        log.info("linhagem_publicada", origens=len(le), destinos=len(grava))
        return True
    except Exception as erro:  # noqa: BLE001 (a linhagem não pode derrubar o job)
        log.aviso("linhagem_nao_publicada", motivo=str(erro)[:300])
        return False

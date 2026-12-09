"""Validação do pipeline em homologação, com a amostra do desafio.

Conferência manual: a esteira de deploy não chama este script (ela só implanta). Quem quer ver os
três dias da amostra rodando nos jobs Glue, com os números conferidos, roda à mão.

Passos:
1. Limpa o que a validação anterior deixou: tabelas das quatro camadas no catálogo e os
   arquivos do bucket de cada camada. (A expiração de 7 dias do S3 apaga arquivos, não a tabela
   no catálogo; uma tabela sem arquivos deixaria de abrir.) A limpeza é pela API do Glue e do S3, e não por
   DROP TABLE ... PURGE, porque aqui não há Spark e as roles dos jobs não podem apagar tabela.
   No bucket versionado, apagar só marca o arquivo como excluído; quem apaga de vez é a
   expiração do bucket.
2. Para cada dia da amostra, em ordem, nos jobs Glue de homologação: bronze, reavaliação da
   bronze, silver, reavaliação da silver, gold, reavaliação da gold. Cada job de camada já termina
   no portão de qualidade (é a sequência de três jobs da máquina de estados e da DAG); aqui o job
   de reavaliação roda depois de cada um, para exercitar também esse caminho. Ele pede a avaliação
   ao AWS Glue Data Quality e só termina bem com todas as regras aprovadas.
3. Qualquer job que falhe (inclusive o de qualidade, por regra reprovada) encerra a validação ali.
4. Lê do CloudWatch Logs os eventos que os jobs registraram e compara com os números de
   referência da amostra. (O Athena não lê Iceberg V3, então a conferência é pelo log dos jobs.)
5. Confere a linhagem: os jobs rodam no AWS Glue 6.1, que registra no Glue Data Catalog de onde
   cada tabela veio. As tabelas publicadas da silver e da gold têm de aparecer no grafo de
   linhagem com origem registrada.

Qualquer diferença encerra com código 1.

Uso: python scripts/aws/validate_hml.py --prefixo saldo-contrato-hml --bucket <bucket do landing>
As credenciais vêm do ambiente (perfil da conta de homologação). Precisa do boto3.
"""

import argparse
import json
import sys
import time
from pathlib import Path

CAMADAS = ("bronze", "silver", "gold", "controle")
LANDING = "landing"
ETAPAS = ("bronze", "silver", "gold")
# Tabelas publicadas cuja linhagem é conferida ao fim (database, tabela).
TABELAS_COM_LINHAGEM = (("silver", "lancamento"), ("gold", "saldo_contrato_diario"))
ESTADOS_FINAIS = {"SUCCEEDED", "FAILED", "TIMEOUT", "STOPPED", "ERROR", "EXPIRED"}
REFERENCIA = Path(__file__).with_name("sample_reference.json")


class ErroDeValidacao(Exception):
    """A homologação não reproduziu o esperado."""


def bucket_da_camada(bucket_do_landing: str, camada: str) -> str:
    """Cada camada tem o seu bucket, com o mesmo nome do landing e a camada no lugar de "landing"."""
    return bucket_do_landing.replace(f"-{LANDING}-", f"-{camada}-", 1)


def limpar(glue, s3, bucket_do_landing: str) -> None:
    """Apaga as tabelas das quatro camadas no catálogo e os arquivos do bucket de cada uma.
    O landing não é tocado."""
    for camada in CAMADAS:
        for pagina in glue.get_paginator("get_tables").paginate(DatabaseName=camada):
            for tabela in pagina["TableList"]:
                glue.delete_table(DatabaseName=camada, Name=tabela["Name"])
        bucket = bucket_da_camada(bucket_do_landing, camada)
        for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            chaves = [{"Key": objeto["Key"]} for objeto in pagina.get("Contents", [])]
            if chaves:  # cada página tem até 1.000 objetos, o limite de delete_objects
                resposta = s3.delete_objects(Bucket=bucket, Delete={"Objects": chaves, "Quiet": True})
                if resposta.get("Errors"):  # no modo "Quiet" a resposta só traz o que falhou
                    raise ErroDeValidacao(
                        f"Limpeza da camada {camada}: {len(resposta['Errors'])} arquivo(s) não apagado(s)."
                    )


def _esperar(consultar, limite_s: int, intervalo_s: int, dormir):
    """Chama ``consultar`` até devolver algo diferente de None ou o limite estourar."""
    for _ in range(max(1, limite_s // intervalo_s)):
        resultado = consultar()
        if resultado is not None:
            return resultado
        dormir(intervalo_s)
    return None


def executar_job(
    glue, nome: str, dia: str, limite_s: int = 480, dormir=time.sleep, camada: str | None = None
) -> str:
    """Dispara o job para o dia e espera terminar; devolve o id da execução que deu certo.

    Se a execução falha, o próprio Glue tenta de novo uma vez (max_retries = 1), em outra
    execução, com PreviousRunId apontando para a primeira: esta função acompanha essa também.

    Com ``camada``, é o job de qualidade avaliando aquela camada. Ele não tem nova tentativa
    (max_retries = 0: repetir não muda um dado reprovado), então a falha encerra na hora.
    """
    argumentos = {"--dt_processamento": dia} | ({"--camada": camada} if camada else {})
    execucao = glue.start_job_run(JobName=nome, Arguments=argumentos)["JobRunId"]

    def estado_final(run_id):
        estado = glue.get_job_run(JobName=nome, RunId=run_id)["JobRun"]["JobRunState"]
        return estado if estado in ESTADOS_FINAIS else None

    def nova_tentativa():
        execucoes = glue.get_job_runs(JobName=nome, MaxResults=10)["JobRuns"]
        return next((e["Id"] for e in execucoes if e.get("PreviousRunId") == execucao), None)

    def esperar_o_fim(run_id):
        estado = _esperar(lambda: estado_final(run_id), limite_s, 30, dormir)
        if estado is None:
            # Não deixa o job rodando: a próxima execução esbarraria nele (um job por vez).
            glue.batch_stop_job_run(JobName=nome, JobRunIds=[run_id])
            minutos = limite_s // 60
            raise ErroDeValidacao(
                f"{nome} ({dia}): execução {run_id} não terminou em {minutos} min; interrompida."
            )
        return estado

    estado = esperar_o_fim(execucao)
    if estado != "SUCCEEDED" and camada:
        raise ErroDeValidacao(
            f"{nome} ({dia}): a qualidade da {camada} não foi aprovada (execução {execucao} terminou em "
            f"{estado}). As regras reprovadas estão no evento job_falhou do log do job."
        )
    if estado != "SUCCEEDED":
        repeticao = _esperar(nova_tentativa, 120, 15, dormir)
        if repeticao is None:
            raise ErroDeValidacao(f"{nome} ({dia}): execução {execucao} terminou em {estado}.")
        execucao = repeticao
        estado = esperar_o_fim(execucao)
        if estado != "SUCCEEDED":
            raise ErroDeValidacao(f"{nome} ({dia}): a nova tentativa {execucao} terminou em {estado}.")
    return execucao


def ler_evento(
    logs,
    grupo: str,
    job: str,
    evento: str,
    dia: str,
    desde_ms: int,
    dormir=time.sleep,
    camada: str | None = None,
) -> dict:
    """Último evento JSON registrado pelo job para o dia, a partir do início desta validação.

    ``camada`` separa as três execuções diárias do job de qualidade.
    """
    da_camada = f' && $.camada = "{camada}"' if camada else ""
    filtro = f'{{ $.evento = "{evento}" && $.job = "{job}" && $.dt_processamento = "{dia}"{da_camada} }}'

    def procurar():
        encontrados = []
        paginas = logs.get_paginator("filter_log_events").paginate(
            logGroupName=grupo, startTime=desde_ms, filterPattern=filtro
        )
        for pagina in paginas:
            encontrados.extend(pagina["events"])
        return max(encontrados, key=lambda e: e["timestamp"]) if encontrados else None

    # O log leva alguns segundos para chegar ao CloudWatch depois que o job termina.
    registro = _esperar(procurar, 300, 15, dormir)
    if registro is None:
        de_qual = f"{job}, camada {camada}" if camada else job
        raise ErroDeValidacao(f"Evento {evento} de {de_qual} ({dia}) não apareceu em {grupo}.")
    return json.loads(registro["message"])


def conferir(esperado: dict, obtido: dict, contexto: str) -> list[str]:
    """Compara só os campos da referência; devolve uma frase por diferença."""
    return [
        f"{contexto}: {campo} = {obtido.get(campo)!r}, esperado {valor!r}"
        for campo, valor in esperado.items()
        if str(obtido.get(campo)) != str(valor)
    ]


def conferir_linhagem(glue, catalogo: str, limite_s: int = 300, dormir=time.sleep) -> list[str]:
    """Confere que as tabelas publicadas estão no grafo de linhagem do Glue Data Catalog.

    ``catalogo`` é o início do ARN das tabelas (arn:aws:glue:<região>:<conta>). Para cada tabela,
    GetLineageNode tem de devolver o nó do dataset com pelo menos uma origem (UpstreamNodes): a
    execução do job que a gravou. Devolve uma frase por tabela sem linhagem.
    """
    faltas = []
    for database, tabela in TABELAS_COM_LINHAGEM:
        arn = f"{catalogo}:table/{database}/{tabela}"

        def consultar(arn=arn):
            try:
                no = glue.get_lineage_node(Identifier=arn)
            except Exception as erro:  # o nó ainda não existe: a linhagem chega depois do job
                if "NotFound" not in type(erro).__name__:
                    raise
                return None
            return no if no.get("UpstreamNodes") else None

        if _esperar(consultar, limite_s, 15, dormir) is None:
            faltas.append(
                f"{database}.{tabela}: sem nó de linhagem com origem registrada no Glue Data Catalog"
            )
    return faltas


def validar(
    glue,
    s3,
    logs,
    prefixo: str,
    bucket: str,
    referencia: dict,
    registrar=print,
    dormir=time.sleep,
    catalogo: str | None = None,
) -> None:
    grupo = f"/aws-glue/jobs/{prefixo}/output"
    inicio_ms = int(time.time() * 1000)

    # Antes de apagar qualquer coisa: o job e o bucket de homologação têm de existir nesta conta.
    # Com credenciais de outra conta, as duas chamadas falham e nada é apagado.
    glue.get_job(JobName=f"{prefixo}-bronze")
    s3.head_bucket(Bucket=bucket)

    registrar("Limpando o catálogo e os buckets das camadas de homologação")
    limpar(glue, s3, bucket)

    # Cada job de camada (que já termina no portão de qualidade, como na máquina de estados e na
    # DAG) e, em seguida, o job de reavaliação da mesma camada. Sem a aprovação de uma camada, a
    # seguinte não roda.
    diferencas = []
    for dia in sorted(d for d in referencia if not d.startswith("_")):
        for etapa in ETAPAS:
            registrar(f"{dia}: {etapa}")
            executar_job(glue, f"{prefixo}-{etapa}", dia, dormir=dormir)
            concluido = ler_evento(logs, grupo, f"{etapa}_job", "job_concluido", dia, inicio_ms, dormir)
            obtido = dict(concluido)
            if etapa == "gold":  # o saldo do dia está no evento dos totais de controle
                obtido.update(
                    ler_evento(logs, grupo, "gold_job", "totais_de_controle", dia, inicio_ms, dormir)
                )
            diferencas += conferir(referencia[dia][etapa], obtido, f"{dia} {etapa}")

            registrar(f"{dia}: qualidade da {etapa} (AWS Glue Data Quality)")
            try:
                # 13 minutos: um a mais que o timeout do job de qualidade.
                executar_job(glue, f"{prefixo}-qualidade", dia, limite_s=780, dormir=dormir, camada=etapa)
            except ErroDeValidacao as erro:
                # Relata junto o que já divergiu: uma reprovação não esconde a outra.
                depois = (
                    "O dia não foi fechado." if etapa == "gold" else "A etapa seguinte não foi executada."
                )
                raise ErroDeValidacao("\n".join([*_relato(diferencas), f"{erro}\n{depois}"])) from erro
            avaliado = ler_evento(
                logs, grupo, "qualidade_job", "job_concluido", dia, inicio_ms, dormir, camada=etapa
            )
            diferencas += conferir(
                referencia[dia][f"qualidade_{etapa}"], avaliado, f"{dia} qualidade da {etapa}"
            )
        # O dia só está fechado quando o job de qualidade da gold registra o evento dia_fechado.
        ler_evento(logs, grupo, "qualidade_job", "dia_fechado", dia, inicio_ms, dormir, camada="gold")

    if catalogo:
        registrar("Conferindo a linhagem das tabelas no Glue Data Catalog")
        diferencas += [f"linhagem: {falta}" for falta in conferir_linhagem(glue, catalogo, dormir=dormir)]

    if diferencas:
        raise ErroDeValidacao("\n".join(_relato(diferencas)))
    registrar("Homologação validada: números iguais aos da referência, qualidade aprovada e dias fechados.")


def _relato(diferencas: list[str]) -> list[str]:
    return ["Diferenças em relação à referência:\n  " + "\n  ".join(diferencas)] if diferencas else []


def recusar(prefixo: str, bucket: str, conta: str | None = None) -> str | None:
    """Motivo para não rodar, ou None. A limpeza apaga tabelas e arquivos: só vale para homologação.

    Os databases (bronze, silver, gold, controle) não levam o ambiente no nome; o que separa
    homologação de produção é a conta. Por isso não basta o prefixo: o bucket tem de ser o do
    landing de homologação e a conta das credenciais tem de ser a do bucket.
    """
    if not prefixo.endswith("-hml"):
        return f"o prefixo {prefixo!r} não é de homologação."
    if not bucket.startswith(f"{prefixo}-{LANDING}-"):
        return f"o bucket {bucket!r} não é o do landing de {prefixo}."
    if conta is not None and not bucket.endswith(f"-{conta}"):
        return f"as credenciais são da conta {conta}, e o bucket {bucket!r} é de outra conta."
    return None


def main() -> int:
    argumentos = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    argumentos.add_argument(
        "--prefixo", required=True, help="Prefixo dos recursos, por exemplo saldo-contrato-hml"
    )
    argumentos.add_argument("--bucket", required=True, help="Bucket do landing de homologação")
    p = argumentos.parse_args()
    motivo = recusar(p.prefixo, p.bucket)
    if motivo:
        print(f"Recusado: {motivo}", file=sys.stderr)
        return 2

    import boto3  # só aqui: os testes do script não precisam do boto3

    conta = boto3.client("sts").get_caller_identity()["Account"]
    motivo = recusar(p.prefixo, p.bucket, conta)
    if motivo:
        print(f"Recusado: {motivo}", file=sys.stderr)
        return 2

    try:
        glue = boto3.client("glue")
        validar(
            glue, boto3.client("s3"), boto3.client("logs"),
            p.prefixo, p.bucket, json.loads(REFERENCIA.read_text(encoding="utf-8")),
            catalogo=f"arn:{glue.meta.partition}:glue:{glue.meta.region_name}:{conta}",
        )  # fmt: skip
    except ErroDeValidacao as erro:
        print(f"VALIDAÇÃO REPROVADA: {erro}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

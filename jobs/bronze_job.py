"""Job Glue (PySpark): arquivo de origem -> bronze.lancamento_raw, um dia por execução.

A linha que não tem a estrutura do contrato vai para bronze.lancamento_rejeitado (a quarentena
da bronze); acima de --limite_rejeitadas (fração, padrão 0.15), o dia é bloqueado.

Uso local:  python jobs/bronze_job.py --dt_processamento 2026-08-20 --caminho_origem <csv>
No Glue:    os mesmos argumentos, mais --ambiente aws e --warehouse s3://...

--caminho_origem pode conter {dt_processamento} (AAAA-MM-DD) ou {ano}, {mes} e {dia}, substituídos
pelo dia pedido. Em produção o landing é organizado por dia, para o job não reler arquivos de dias
anteriores. Dentro da pasta do dia os arquivos podem estar em subpastas (uma por agência, por
exemplo): o job lê todas.
--formato_origem: csv (padrão; é o da amostra) ou parquet (o formato de origem do contrato).
"""

import time

from saldo_contrato import bronze, control, lineage, quality_gate
from saldo_contrato.config import criar_spark
from saldo_contrato.iceberg_io import criar_tabela, nome_tabela, sobrescrever_dia, versao_formato
from saldo_contrato.logging_utils import LogJob
from saldo_contrato.params import ler_parametros
from saldo_contrato.schemas import COLUNA_PARTICAO, DDL_BRONZE, DDL_REJEITADOS

JOB = "bronze_job"
TABELA = nome_tabela("bronze", "lancamento_raw")
REJEITADOS = nome_tabela("bronze", "lancamento_rejeitado")
OPCIONAIS = {"formato_origem": "csv", "limite_rejeitadas": "0.15", "prefixo_regras": ""}


def executar(argv: list[str] | None = None) -> None:
    p = ler_parametros(JOB, extras=("caminho_origem",), opcionais=OPCIONAIS, argv=argv)
    dia = p.dt_processamento
    # Landing por dia: "s3://.../{ano}/{mes}/{dia}/" vira a pasta do dia pedido, e o job lê só ela.
    p.caminho_origem = (
        p.caminho_origem.replace("{dt_processamento}", dia.isoformat())
        .replace("{ano}", f"{dia:%Y}")
        .replace("{mes}", f"{dia:%m}")
        .replace("{dia}", f"{dia:%d}")
    )
    log = LogJob(JOB, p.run_id, dia.isoformat())
    inicio = time.monotonic()
    log.info("job_iniciado", ambiente=p.ambiente, origem=p.caminho_origem, tabela=TABELA)

    try:
        limite = float(p.limite_rejeitadas)
        if not (0 <= limite <= 1):  # também barra NaN
            raise ValueError(f"--limite_rejeitadas deve estar entre 0 e 1 (veio {p.limite_rejeitadas!r}).")
        spark = criar_spark(JOB, p.ambiente, p.warehouse)
        # Sem cache: guardar o arquivo inteiro em memória custaria mais do que relê-lo, e o cache
        # perderia o nome do arquivo de origem de cada linha.
        origem = bronze.ler_origem(spark, p.caminho_origem, p.formato_origem)

        contagem = bronze.contar_origem(origem, dia)
        # Linhas com data válida de OUTRO dia: não são deste processamento e não são gravadas.
        de_outros_dias = (
            contagem["linhas_arquivo"] - bronze.linhas_a_ingerir(contagem) - contagem["linhas_rejeitadas"]
        )
        log.info("origem_lida", linhas_de_outros_dias=de_outros_dias, **contagem)
        bronze.validar_contagem(contagem, dia, p.caminho_origem, limite)

        df = bronze.preparar_bronze(origem, dia, p.run_id)
        criar_tabela(spark, TABELA, DDL_BRONZE, COLUNA_PARTICAO)
        criar_tabela(spark, REJEITADOS, DDL_REJEITADOS, COLUNA_PARTICAO)
        # Bronze nova para o dia: todas as etapas desse dia (qualidade, silver, gold) e dos
        # seguintes, que dependem dele, deixam de valer até serem refeitas.
        control.invalidar_a_partir_de(spark, dia)
        if contagem["linhas_rejeitadas"]:
            sobrescrever_dia(
                bronze.preparar_rejeitadas(origem, dia, p.run_id), REJEITADOS, COLUNA_PARTICAO, dia
            )
        else:  # o caso normal: só limpa o que uma execução anterior do dia tenha deixado, sem reler o arquivo
            spark.sql(f"DELETE FROM {REJEITADOS} WHERE {COLUNA_PARTICAO} = DATE'{dia}'")
        sobrescrever_dia(df, TABELA, COLUNA_PARTICAO, dia)

        do_dia = f"{COLUNA_PARTICAO} = DATE'{dia}'"
        esperadas, gravadas = bronze.linhas_a_ingerir(contagem), spark.table(TABELA).filter(do_dia).count()
        rejeitadas = spark.table(REJEITADOS).filter(do_dia).count()
        if gravadas != esperadas or rejeitadas != contagem["linhas_rejeitadas"]:
            raise RuntimeError(
                f"Bronze de {dia} JÁ GRAVADA com {gravadas} linhas (esperado {esperadas}) e {rejeitadas} "
                f"rejeitadas (esperado {contagem['linhas_rejeitadas']}). "
                "Reprocesse o dia ou volte ao snapshot anterior (rollback_to_snapshot)."
            )

        # Marca o fim das escritas: o tempo até 'portao_de_qualidade' é o custo do portão.
        log.info("escritas_concluidas", duracao_s=round(time.monotonic() - inicio, 1))
        # Portão de qualidade da bronze, neste mesmo job: aprovada, a silver pode rodar.
        regras = quality_gate.portao_da_camada(
            spark, log, "bronze", dia, p.run_id, p.ambiente, f"{p.prefixo_regras}-bronze"
        )

        lineage.publicar(
            log, p.ambiente, JOB, p.run_id, dia,
            le=[p.caminho_origem],
            grava=[TABELA, REJEITADOS, control.TABELA],
        )  # fmt: skip

        log.info(
            "job_concluido",
            linhas_gravadas=gravadas,
            linhas_rejeitadas=rejeitadas,
            regras_de_qualidade=regras,
            versao_iceberg=versao_formato(spark, TABELA),
            duracao_s=round(time.monotonic() - inicio, 1),
        )
    except Exception as erro:
        log.erro("job_falhou", motivo=str(erro)[:500], duracao_s=round(time.monotonic() - inicio, 1))
        raise  # exceção não tratada = código de saída != 0 (no Glue, execução FAILED)


if __name__ == "__main__":
    executar()

"""Job Glue (PySpark): silver do dia -> quatro tabelas gold.

Uso local:  python jobs/gold_job.py --dt_processamento 2026-08-20
No Glue:    o mesmo argumento, mais --ambiente aws e --warehouse s3://...

Ordem do job: calcular tudo -> conferir -> gravar as quatro tabelas -> registrar a etapa gold ->
portão de qualidade. O dia só é FECHADO (publicado para consumo) quando o portão, no fim deste
job, avalia a gold com o AWS Glue Data Quality e aprova: gold reprovada não fecha o dia.
"""

import time

from pyspark.sql import functions as F

from saldo_contrato import control, gold, lineage, quality_gate
from saldo_contrato.config import criar_spark
from saldo_contrato.iceberg_io import criar_tabela, nome_tabela, sobrescrever_dia
from saldo_contrato.logging_utils import LogJob
from saldo_contrato.params import ler_parametros

JOB = "gold_job"
SILVER = nome_tabela("silver", "lancamento")
COSIF = nome_tabela("silver", "cosif_dominio")
SALDO_CONTRATO = nome_tabela("gold", "saldo_contrato_diario")
SALDO_CONTA = nome_tabela("gold", "saldo_conta_diario")
CLASSIFICACAO_COSIF = nome_tabela("gold", "classificacao_cosif")
RECONCILIACAO_AGENCIA = nome_tabela("gold", "reconciliacao_agencia")

# Só as colunas que a gold usa: o cache não carrega o que não é lido.
COLUNAS_USADAS = (
    "id_contrato", "id_conta", "cod_agencia", "tipo_contrato", "tipo_lancamento", "cod_cosif",
    "valor_lancamento", "flag_estorno",
)  # fmt: skip


class ErroDeFechamento(Exception):
    """O dia não pode ser fechado."""


def _dia_anterior_fechado(spark, dia):
    """Último dia fechado antes de ``dia`` (None na carga inicial); bloqueia se a ordem for quebrada.

    O saldo acumulado parte do último dia FECHADO, não do dia de calendário anterior: num dia
    sem arquivo, o dia de calendário não existiria e todos os saldos voltariam a zero.
    """
    silver_concluida = control.dias_concluidos(spark, control.SILVER)
    fechados = control.dias_concluidos(spark, control.FECHAMENTO)
    if dia not in silver_concluida:
        raise ErroDeFechamento(f"Silver de {dia} não está concluída: rode o silver_job antes.")
    # Portão de qualidade: qualidade reprovada não sobe nada para a gold.
    if dia not in control.dias_concluidos(spark, control.QUALIDADE_SILVER):
        raise ErroDeFechamento(
            f"A silver de {dia} não tem a avaliação de qualidade aprovada: rode o silver_job de novo."
        )
    pendentes = sorted(d for d in silver_concluida - fechados if d < dia)
    if pendentes:
        raise ErroDeFechamento(
            f"Dia(s) anterior(es) ainda não fechado(s): {', '.join(map(str, pendentes))}. "
            f"Processe-os em ordem antes de {dia}."
        )
    anteriores = [d for d in fechados if d < dia]
    return max(anteriores) if anteriores else None


def executar(argv: list[str] | None = None) -> None:
    p = ler_parametros(JOB, opcionais={"prefixo_regras": ""}, argv=argv)
    dia = p.dt_processamento
    log = LogJob(JOB, p.run_id, dia.isoformat())
    inicio = time.monotonic()
    log.info("job_iniciado", ambiente=p.ambiente)
    em_cache = []

    try:
        spark = criar_spark(JOB, p.ambiente, p.warehouse)

        tabelas = {
            SALDO_CONTRATO: gold.DDL_SALDO_CONTRATO,
            SALDO_CONTA: gold.DDL_SALDO_CONTA,
            CLASSIFICACAO_COSIF: gold.DDL_CLASSIFICACAO_COSIF,
            RECONCILIACAO_AGENCIA: gold.DDL_RECONCILIACAO_AGENCIA,
        }
        for tabela, ddl in tabelas.items():
            criar_tabela(spark, tabela, ddl, gold.PARTICAO)

        anterior = _dia_anterior_fechado(spark, dia)
        log.info("dia_anterior", dt_anterior=anterior, carga_inicial=anterior is None)
        saldo_anterior = spark.table(SALDO_CONTRATO)
        if anterior is None:
            saldo_anterior = saldo_anterior.limit(0)  # carga inicial: todo saldo parte de zero
        else:
            saldo_anterior = saldo_anterior.filter(F.col(gold.PARTICAO) == F.lit(anterior))

        def preparar(df):
            """Acrescenta a linhagem e mantém em cache: cada resultado é conferido e depois gravado."""
            df = df.withColumn("_run_id", F.lit(p.run_id)).withColumn("_processado_em", F.current_timestamp())
            em_cache.append(df.persist())
            return df

        silver_dia = spark.table(SILVER).filter(F.col("dt_processamento") == F.lit(dia))
        lancamentos = gold.com_sinal(silver_dia.select(*COLUNAS_USADAS)).persist()
        em_cache.append(lancamentos)
        movimento = gold.movimento_por_contrato(lancamentos)
        saldo_contrato = preparar(gold.saldo_por_contrato(movimento, saldo_anterior, dia))
        saldo_conta = preparar(gold.saldo_por_conta(saldo_contrato))
        cosif = preparar(gold.classificacao_cosif(lancamentos, spark.table(COSIF), dia))
        agencia = preparar(gold.reconciliacao_por_agencia(lancamentos, dia))

        # --- Verificações que bloqueiam: nada foi gravado até aqui ---
        esperado = gold.totais(lancamentos.withColumn("qt_lancamentos", F.lit(1)), "valor_assinado")
        if esperado[1] == 0:
            raise ErroDeFechamento(f"Silver sem linhas para {dia}: rode o silver_job antes.")
        sem_sinal = lancamentos.filter(F.col("valor_assinado").isNull()).count()
        if sem_sinal:
            raise ErroDeFechamento(
                f"{sem_sinal} lançamento(s) com tipo sem sinal definido em gold.SINAL_LANCAMENTO."
            )

        # O mesmo movimento, visto por quatro tabelas, tem de bater com a silver. Pega linha
        # perdida ou multiplicada num join; não valida a convenção de sinal (essa é validada pelos
        # testes com valores conferidos à mão). Estouro de decimal(18,2) não chega aqui: com o
        # modo ANSI, a própria soma falha antes.
        # Movimento, quantidade, saldo e número de linhas de cada tabela de saldo, numa passada só.
        def resumo(df):
            zero = F.lit(0)
            return df.agg(
                F.coalesce(F.sum("vl_movimento_dia"), zero),
                F.coalesce(F.sum("qt_lancamentos"), zero),
                F.coalesce(F.sum("vl_saldo_acumulado"), zero),
                F.count(F.lit(1)),
            ).first()

        do_contrato, da_conta = resumo(saldo_contrato), resumo(saldo_conta)
        conferencias = {
            "saldo_contrato": (do_contrato[0], do_contrato[1]),
            "saldo_conta": (da_conta[0], da_conta[1]),
            "classificacao_cosif": gold.totais(cosif, "vl_liquido"),
            "reconciliacao_agencia": gold.totais(
                agencia.withColumn("_dif", F.col("vl_total_creditos") - F.col("vl_total_debitos")), "_dif"
            ),
        }
        divergentes = {nome: total for nome, total in conferencias.items() if total != esperado}
        saldo_hoje, saldo_conta_hoje = do_contrato[2], da_conta[2]
        saldo_ontem = gold.totais(saldo_anterior, "vl_saldo_acumulado")[0]
        contratos, contas, agencias = do_contrato[3], da_conta[3], agencia.count()
        log.info(
            "totais_de_controle",
            movimento_silver=esperado[0],
            lancamentos_silver=esperado[1],
            saldo_anterior=saldo_ontem,
            saldo_do_dia=saldo_hoje,
            divergentes=sorted(divergentes),
        )
        if divergentes:
            raise ErroDeFechamento(f"Totais de controle divergem da silver ({esperado}): {divergentes}")
        # Saldo de hoje = saldo do último dia fechado + movimento de hoje, no total.
        if saldo_hoje != saldo_ontem + esperado[0] or saldo_conta_hoje != saldo_hoje:
            raise ErroDeFechamento(
                f"Saldo do dia ({saldo_hoje}; por conta {saldo_conta_hoje}) difere de "
                f"saldo anterior ({saldo_ontem}) + movimento ({esperado[0]})."
            )
        # O grão (um contrato por linha no dia) é conferido pelo portão, na regra de chave
        # (IsPrimaryKey "dt_referencia" "id_contrato"): conferir aqui também seria um segundo
        # embaralhamento de todos os contratos. Grão quebrado reprova o portão e o dia não fecha.

        # --- Escritas. O dia e os posteriores deixam de estar fechados até a nova avaliação. ---
        control.invalidar_a_partir_de(spark, dia, control.GOLD)
        sobrescrever_dia(saldo_conta, SALDO_CONTA, gold.PARTICAO, dia)
        sobrescrever_dia(cosif, CLASSIFICACAO_COSIF, gold.PARTICAO, dia)
        sobrescrever_dia(agencia, RECONCILIACAO_AGENCIA, gold.PARTICAO, dia)
        # SALDO_CONTRATO por último: 'saldo_contrato' lê o dia anterior dessa tabela, e escrever
        # nela invalida o cache de quem a lê (as escritas acima usariam um recálculo).
        sobrescrever_dia(saldo_contrato, SALDO_CONTRATO, gold.PARTICAO, dia)
        control.concluir(spark, dia, control.GOLD, p.run_id)
        # Marca o fim das escritas: o tempo até 'portao_de_qualidade' é o custo do portão.
        log.info("escritas_concluidas", duracao_s=round(time.monotonic() - inicio, 1))
        # O portão relê a gold já gravada, não estes DataFrames: libera a memória antes dele.
        while em_cache:
            em_cache.pop().unpersist()
        # Portão de qualidade da gold, neste mesmo job: aprovada, o dia está fechado.
        regras = quality_gate.portao_da_camada(
            spark, log, "gold", dia, p.run_id, p.ambiente, f"{p.prefixo_regras}-gold"
        )

        # O saldo do dia anterior vem da própria tabela de saldo por contrato: ela fica como destino.
        lineage.publicar(
            log, p.ambiente, JOB, p.run_id, dia,
            le=[SILVER, COSIF],
            grava=[SALDO_CONTRATO, SALDO_CONTA, CLASSIFICACAO_COSIF, RECONCILIACAO_AGENCIA, control.TABELA],
        )  # fmt: skip

        log.info(
            "job_concluido",
            regras_de_qualidade=regras,
            contratos=contratos,
            contas=contas,
            agencias=agencias,
            duracao_s=round(time.monotonic() - inicio, 1),
        )
    except Exception as erro:
        log.erro("job_falhou", motivo=str(erro)[:500], duracao_s=round(time.monotonic() - inicio, 1))
        raise
    finally:
        for df in em_cache:
            df.unpersist()


if __name__ == "__main__":
    executar()

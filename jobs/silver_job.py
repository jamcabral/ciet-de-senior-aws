"""Job Glue (PySpark): bronze do dia -> silver (válidos), quarentena (reprovados) e métricas.

Uso local:  python jobs/silver_job.py --dt_processamento 2026-08-20 --caminho_cosif <csv>
No Glue:    os mesmos argumentos, mais --ambiente aws e --warehouse s3://...

Ordem do job: avaliar tudo -> verificar o que bloqueia -> só então gravar -> registrar a etapa
como concluída. Se uma verificação falhar, nenhuma tabela é alterada.
"""

import math
import time
from datetime import timedelta

from pyspark.sql import functions as F

from saldo_contrato import control, quality_gate, quality_rules, silver
from saldo_contrato.config import criar_spark
from saldo_contrato.iceberg_io import criar_tabela, nome_tabela, sobrescrever_dia, substituir_tabela
from saldo_contrato.logging_utils import LogJob
from saldo_contrato.params import ler_parametros
from saldo_contrato.schemas import COLUNA_PARTICAO

JOB = "silver_job"
BRONZE = nome_tabela("bronze", "lancamento_raw")
SILVER = nome_tabela("silver", "lancamento")
QUARENTENA = nome_tabela("silver", "lancamento_quarentena")
METRICAS = nome_tabela("silver", "dq_metricas")
COSIF = nome_tabela("silver", "cosif_dominio")
COLUNAS_COSIF = {"cod_cosif", "descricao", "natureza", "tipo_contrato_associado"}

# limite_quarentena: fração de linhas reprovadas (0 a 1) acima da qual o dia não é publicado.
# janela_unicidade_dias: quantos dias anteriores entram na checagem de id_transacao duplicado.
#   0 = todo o histórico: unicidade global, como o contrato pede. É o valor em todos os ambientes.
#   Um valor maior que zero limita a leitura do histórico, mas enfraquece a regra (um id repetido
#   fora da janela passaria): só com aceite do dono do dado.
OPCIONAIS = {"limite_quarentena": "0.15", "janela_unicidade_dias": "0", "prefixo_regras": ""}


class ErroDeQualidade(Exception):
    """Os dados do dia não podem ser publicados."""


def _ler_opcionais(p) -> tuple[float, int]:
    try:
        limite, janela = float(p.limite_quarentena), int(p.janela_unicidade_dias)
    except ValueError:
        limite, janela = math.nan, -1
    # 'not (0 <= limite <= 1)' também barra NaN, que tornaria toda comparação falsa.
    if not (0 <= limite <= 1) or janela < 0:
        raise ValueError(
            "Parâmetros inválidos: --limite_quarentena deve estar entre 0 e 1 "
            f"(veio {p.limite_quarentena!r}) e --janela_unicidade_dias deve ser inteiro >= 0 "
            f"(veio {p.janela_unicidade_dias!r})."
        )
    return limite, janela


def _ler_dominio_cosif(spark, caminho):
    """Domínio COSIF validado: colunas esperadas, não vazio e um código por linha."""
    cosif = spark.read.option("header", True).csv(caminho)
    faltando = COLUNAS_COSIF - set(cosif.columns)
    if faltando:
        raise ErroDeQualidade(f"Domínio COSIF em {caminho} sem a(s) coluna(s): {sorted(faltando)}.")
    linhas, codigos = cosif.count(), cosif.select("cod_cosif").distinct().count()
    if linhas == 0:
        raise ErroDeQualidade(f"Tabela de domínio COSIF vazia em {caminho}.")
    if codigos != linhas:
        raise ErroDeQualidade(
            f"Domínio COSIF em {caminho} com cod_cosif repetido ({linhas} linhas, {codigos} códigos)."
        )
    return cosif, linhas


def executar(argv: list[str] | None = None) -> None:
    p = ler_parametros(JOB, extras=("caminho_cosif",), opcionais=OPCIONAIS, argv=argv)
    dia = p.dt_processamento
    log = LogJob(JOB, p.run_id, dia.isoformat())
    inicio = time.monotonic()

    try:
        limite, janela = _ler_opcionais(p)
        log.info("job_iniciado", ambiente=p.ambiente, limite_quarentena=limite, janela_unicidade_dias=janela)
        spark = criar_spark(JOB, p.ambiente, p.warehouse)
        particao = F.col(COLUNA_PARTICAO)

        if not spark.catalog.tableExists(BRONZE):
            raise ErroDeQualidade("A tabela bronze ainda não existe: rode o bronze_job antes.")
        # Portão de qualidade: a bronze do dia tem de ter sido avaliada e aprovada.
        if dia not in control.dias_concluidos(spark, control.QUALIDADE_BRONZE):
            raise ErroDeQualidade(
                f"A bronze de {dia} não tem a avaliação de qualidade aprovada: "
                "rode o qualidade_job da bronze (e, antes dele, o bronze_job)."
            )
        criar_tabela(spark, SILVER, silver.DDL_SILVER, COLUNA_PARTICAO)
        criar_tabela(spark, QUARENTENA, silver.DDL_QUARENTENA, COLUNA_PARTICAO)
        criar_tabela(spark, METRICAS, silver.DDL_METRICAS, COLUNA_PARTICAO)

        # Ordem obrigatória: a unicidade de id_transacao é avaliada contra os dias anteriores.
        # Se algum dia anterior ingerido ainda não tem silver concluída, o resultado de hoje
        # sairia errado sem nenhum erro aparente.
        pendentes = control.dias_com_dados(spark, BRONZE, COLUNA_PARTICAO, dia) - control.dias_concluidos(
            spark, control.SILVER
        )
        if pendentes:
            raise ErroDeQualidade(
                f"Dia(s) anterior(es) sem silver concluída: {', '.join(map(str, sorted(pendentes)))}. "
                f"Processe-os em ordem antes de {dia}."
            )

        bronze_dia = spark.table(BRONZE).filter(particao == F.lit(dia))
        cosif, linhas_cosif = _ler_dominio_cosif(spark, p.caminho_cosif)

        # Ids já publicados em dias ANTERIORES (o próprio dia está sendo refeito).
        ja_publicados = spark.table(SILVER).filter(particao < F.lit(dia))
        if janela > 0:
            ja_publicados = ja_publicados.filter(particao >= F.lit(dia - timedelta(days=janela)))

        # Persistido: o mesmo DataFrame alimenta a contagem e as escritas de silver e quarentena.
        classificado = quality_rules.classificar(bronze_dia, cosif, ja_publicados).persist()
        try:
            contagem = silver.contar(classificado)
            total, em_quarentena = contagem["linhas_avaliadas"], contagem[silver.TOTAL_QUARENTENA]
            fracao = round(em_quarentena / total, 6) if total else 0.0
            # fracao_quarentena e variacao_volume viram métricas no CloudWatch: avisam mesmo quando
            # o job termina com sucesso (quarentena crescendo; arquivo pela metade ou em dobro).
            variacao = silver.variacao_de_volume(spark, METRICAS, dia, total)
            log.info(
                "qualidade_avaliada",
                linhas_dominio_cosif=linhas_cosif,
                fracao_quarentena=fracao,
                **({} if variacao is None else {"variacao_volume": variacao}),
                **contagem,
            )

            # --- Verificações que bloqueiam: nada foi gravado até aqui ---
            if total == 0:
                raise ErroDeQualidade(f"Bronze sem linhas para {dia}: rode o bronze_job antes.")
            if total != bronze_dia.count():
                raise ErroDeQualidade(f"Classificação com {total} linhas difere da bronze de {dia}.")
            if em_quarentena / total > limite:
                raise ErroDeQualidade(
                    f"{em_quarentena} de {total} linhas ({em_quarentena / total:.1%}) em quarentena, "
                    f"acima do limite de {limite:.0%}. O dia não foi publicado."
                )

            # --- Escritas. Da silver em diante, o dia e os posteriores deixam de valer. ---
            control.invalidar_a_partir_de(spark, dia, control.SILVER)
            substituir_tabela(cosif, COSIF)
            df_metricas = silver.metricas(contagem, linhas_cosif, dia, p.run_id, spark)
            sobrescrever_dia(silver.quarentena(classificado, p.run_id), QUARENTENA, COLUNA_PARTICAO, dia)
            sobrescrever_dia(df_metricas, METRICAS, COLUNA_PARTICAO, dia)
            # SILVER por último: 'classificado' lê o histórico dela, e escrever numa tabela
            # invalida o cache de quem a lê (as escritas acima usariam um recálculo).
            sobrescrever_dia(silver.validas(classificado, p.run_id), SILVER, COLUNA_PARTICAO, dia)
        finally:
            classificado.unpersist()

        gravadas = spark.table(SILVER).filter(particao == F.lit(dia)).count()
        na_quarentena = spark.table(QUARENTENA).filter(particao == F.lit(dia)).count()
        if gravadas + na_quarentena != total:
            raise ErroDeQualidade(
                f"JÁ GRAVADO: silver ({gravadas}) + quarentena ({na_quarentena}) != bronze ({total}) "
                f"em {dia}. A etapa não foi marcada como concluída."
            )
        control.concluir(spark, dia, control.SILVER, p.run_id)
        # Portão de qualidade da silver, neste mesmo job: aprovada, a gold pode rodar.
        regras = quality_gate.portao_da_camada(
            spark, log, "silver", dia, p.run_id, p.ambiente, f"{p.prefixo_regras}-silver"
        )

        log.info(
            "job_concluido",
            linhas_silver=gravadas,
            linhas_quarentena=na_quarentena,
            regras_de_qualidade=regras,
            duracao_s=round(time.monotonic() - inicio, 1),
        )
    except Exception as erro:
        log.erro("job_falhou", motivo=str(erro)[:500], duracao_s=round(time.monotonic() - inicio, 1))
        raise


if __name__ == "__main__":
    executar()

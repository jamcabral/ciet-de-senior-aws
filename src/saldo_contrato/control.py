"""Controle de etapas concluídas por dia.

A silver grava 6 tabelas (3 do dia, o domínio COSIF e as 2 de ids) e a gold 4, cada uma num commit próprio:
não existe transação que cubra todas. O controle resolve o que importa:

- Cada etapa grava a linha "concluída" do dia por último, depois de todas as suas tabelas e
  conferências. Se o job cair no meio, a linha não existe.
- A sequência de um dia tem um portão de qualidade em cada camada:
      bronze -> qualidade_bronze -> silver -> qualidade_silver -> gold -> qualidade_gold
  As etapas de qualidade são gravadas pelo job da própria camada, no fim, quando a avaliação
  do AWS Glue Data Quality aprova o dia que ele gravou (e pelo qualidade_job, numa reavaliação
  avulsa). A silver exige qualidade_bronze; a gold exige qualidade_silver: o portão está na
  tabela de controle, não só no orquestrador.
- Um dia está FECHADO (publicado para consumo) quando a etapa qualidade_gold está concluída.
- Ordem entre os dias: a silver de D exige a silver concluída de todos os dias anteriores; a
  gold de D exige todos os dias anteriores fechados.
- Refazer uma etapa de um dia invalida as etapas seguintes desse dia e, nos dias posteriores,
  essa mesma etapa e as seguintes, porque a unicidade de id_transacao e o saldo acumulado dependem dos dias
  anteriores. Eles precisam ser refeitos, em ordem.

Premissas: (1) um job por vez — não há trava contra execuções simultâneas; quem serializa é o
orquestrador e o max_concurrent_runs=1 de cada job. (2) Quem consome lê só dias fechados: um
dia invalidado mantém os dados antigos nas tabelas até ser refeito.
"""

from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from saldo_contrato.iceberg_io import criar_tabela, nome_tabela

TABELA = nome_tabela("controle", "fechamento_diario")
SILVER, GOLD = "silver", "gold"
QUALIDADE_BRONZE, QUALIDADE_SILVER, QUALIDADE_GOLD = "qualidade_bronze", "qualidade_silver", "qualidade_gold"
FECHAMENTO = QUALIDADE_GOLD  # dia fechado = a gold foi avaliada e aprovada
# Na ordem em que acontecem dentro de um dia.
ETAPAS = (QUALIDADE_BRONZE, SILVER, QUALIDADE_SILVER, GOLD, QUALIDADE_GOLD)
_DDL = "dt_referencia DATE, etapa STRING, _run_id STRING, concluido_em TIMESTAMP"


def _criar(spark: SparkSession) -> None:
    criar_tabela(spark, TABELA, _DDL, "dt_referencia")


def invalidar_a_partir_de(spark: SparkSession, dia: date, etapa: str | None = None) -> None:
    """Remove a conclusão de ``etapa`` e das etapas seguintes, para o dia e para os posteriores.

    Sem ``etapa`` (é o caso da bronze, que vem antes de todas), remove todas.
    """
    _criar(spark)
    etapas = ETAPAS[ETAPAS.index(etapa) :] if etapa else ETAPAS
    lista = ", ".join(f"'{e}'" for e in etapas)
    spark.sql(f"DELETE FROM {TABELA} WHERE dt_referencia >= DATE'{dia}' AND etapa IN ({lista})")


def concluir(spark: SparkSession, dia: date, etapa: str, run_id: str) -> None:
    """Registra que a etapa terminou para o dia. Deve ser a última escrita do job."""
    _criar(spark)
    spark.sql(f"DELETE FROM {TABELA} WHERE dt_referencia = DATE'{dia}' AND etapa = '{etapa}'")
    linha = spark.createDataFrame([(dia, etapa, run_id)], "dt_referencia DATE, etapa STRING, _run_id STRING")
    linha.withColumn("concluido_em", F.current_timestamp()).writeTo(TABELA).append()


def execucao_da_etapa(spark: SparkSession, dia: date, etapa: str) -> str | None:
    """Identificador da execução que concluiu a etapa no dia, ou None se não está concluída."""
    _criar(spark)
    filtro = (F.col("dt_referencia") == F.lit(dia)) & (F.col("etapa") == etapa)
    linha = spark.table(TABELA).filter(filtro).select("_run_id").first()
    return linha[0] if linha else None


def dias_concluidos(spark: SparkSession, etapa: str) -> set[date]:
    """Dias em que a etapa está concluída. Para a etapa FECHAMENTO, são os dias fechados."""
    _criar(spark)
    linhas = spark.table(TABELA).filter(F.col("etapa") == etapa).select("dt_referencia").collect()
    return {linha[0] for linha in linhas}


def dias_com_dados(spark: SparkSession, tabela: str, coluna_particao: str, antes_de: date) -> set[date]:
    """Dias anteriores a ``antes_de`` que têm linhas na tabela.

    Lê a tabela de metadados ``.partitions`` do Iceberg: não abre nenhum arquivo de dados.
    """
    particoes = spark.table(f"{tabela}.partitions").filter("record_count > 0")
    dias = {linha[0] for linha in particoes.select(f"partition.{coluna_particao}").collect()}
    return {dia for dia in dias if dia < antes_de}

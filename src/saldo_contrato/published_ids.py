"""Unicidade global de id_transacao sem reler o histórico inteiro a cada dia.

A regra do contrato é global: um id_transacao não pode se repetir em nenhum dia. Conferir isso
contra a silver obriga a ler e embaralhar todos os ids já publicados a cada execução, e essa
leitura cresce todo dia (cerca de 300 milhões de ids por dia em produção).

Aqui os ids publicados ficam numa tabela só deles, ``silver.id_publicado``, dividida em baldes
pelo próprio id (``bucket(N, id_transacao)``). Os ids do dia são gravados numa tabela de apoio
com a mesma divisão (``silver.id_candidato``). Como as duas tabelas estão divididas do mesmo
jeito, o Spark cruza balde com balde, sem embaralhar o histórico (storage-partitioned join): o
único embaralhamento é o dos ids do dia, ao gravar a tabela de apoio. O resultado do cruzamento
é pequeno: só os ids de hoje que já existiam.

Fonte: AWS Prescriptive Guidance, "Using Apache Iceberg on AWS", e AWS Big Data Blog, "How
Ancestry optimizes a 100-billion-row Iceberg table" (storage-partitioned join).
"""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from saldo_contrato.iceberg_io import criar_tabela, nome_tabela
from saldo_contrato.schemas import COLUNA_PARTICAO

PUBLICADOS = nome_tabela("silver", "id_publicado")
CANDIDATOS = nome_tabela("silver", "id_candidato")
_DDL = f"id_transacao STRING, {COLUNA_PARTICAO} DATE"
# A sessão precisa da configuração de config.CONFIGURACAO_DE_BALDES para o Spark aproveitar a
# divisão em baldes; criar_spark já a aplica.


def preparar(spark: SparkSession, baldes: int, silver: str, dia: date) -> None:
    """Cria as duas tabelas, se ainda não existem. Na criação, carrega os ids que a silver já
    tem de dias anteriores (uma vez só: daí em diante, cada execução publica os ids do seu dia).

    O número de baldes vale na criação; mudá-lo depois exige recriar as tabelas.
    """
    nova = not spark.catalog.tableExists(PUBLICADOS)
    em_baldes = f"bucket({baldes}, id_transacao)"
    # Reprocessar um dia apaga os ids desse dia. O dia não é partição desta tabela: no modo padrão
    # do Iceberg (copy-on-write), o DELETE regravaria todo arquivo que tivesse algum id do dia, o
    # que depois de uma compactação pode ser o balde inteiro. Em merge-on-read ele só grava quais
    # linhas saíram (no V3, um vetor de exclusão por arquivo) e não regrava dado nenhum.
    criar_tabela(
        spark, PUBLICADOS, _DDL, COLUNA_PARTICAO, particionamento=em_baldes,
        propriedades={"write.delete.mode": "merge-on-read"},
    )  # fmt: skip
    criar_tabela(spark, CANDIDATOS, _DDL, COLUNA_PARTICAO, particionamento=em_baldes)
    if nova and spark.catalog.tableExists(silver):
        anteriores = spark.table(silver).filter(F.col(COLUNA_PARTICAO) < F.lit(dia))
        anteriores.select("id_transacao", COLUNA_PARTICAO).writeTo(PUBLICADOS).append()


def ja_publicados(spark: SparkSession, do_dia: DataFrame, dia: date) -> DataFrame:
    """Ids do dia que já foram publicados em dias ANTERIORES (o próprio dia está sendo refeito).

    Grava os ids do dia na tabela de apoio e cruza as duas tabelas balde a balde.
    """
    # Sem distinct: seria um embaralhamento de todos os ids do dia só para tirar repetidos, e
    # quem usa o resultado (pequeno) já os tira.
    ids = do_dia.select("id_transacao").filter(F.col("id_transacao").isNotNull())
    ids.withColumn(COLUNA_PARTICAO, F.lit(dia)).writeTo(CANDIDATOS).overwrite(F.lit(True))
    anteriores = spark.table(PUBLICADOS).filter(F.col(COLUNA_PARTICAO) < F.lit(dia))
    return spark.table(CANDIDATOS).select("id_transacao").join(anteriores, "id_transacao", "left_semi")


def publicar(spark: SparkSession, silver: str, dia: date) -> None:
    """Troca os ids publicados do dia pelos da partição do dia já gravada na ``silver``.

    Lê da tabela, e não do DataFrame que a gerou: apagar nesta tabela invalida o cache de quem a
    lê, e gravar a partir dele recalcularia a silver inteira só para escrever duas colunas.

    Apagar e acrescentar, e não substituir por filtro: o dia não é partição desta tabela, e a
    compactação pode juntar dias no mesmo arquivo. São dois commits; se o job cair entre eles, a
    etapa não é concluída e a reexecução refaz os dois.
    """
    spark.sql(f"DELETE FROM {PUBLICADOS} WHERE {COLUNA_PARTICAO} = DATE'{dia}'")
    do_dia = spark.table(silver).filter(F.col(COLUNA_PARTICAO) == F.lit(dia))
    do_dia.select("id_transacao", COLUNA_PARTICAO).writeTo(PUBLICADOS).append()

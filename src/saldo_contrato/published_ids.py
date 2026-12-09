"""Unicidade global de id_transacao sem embaralhar o histórico inteiro a cada dia.

A regra do contrato é global: um id_transacao não pode se repetir em nenhum dia. Conferir isso
contra a silver obriga a ler e embaralhar todos os ids já publicados a cada execução, e essa
leitura cresce todo dia (cerca de 300 milhões de ids por dia em produção).

Aqui os ids publicados ficam numa tabela só deles, ``silver.id_publicado``, dividida em baldes
pelo próprio id (``bucket(N, id_transacao)``). Os ids do dia são gravados numa tabela de apoio
com a mesma divisão (``silver.id_candidato``). Como as duas tabelas estão divididas do mesmo
jeito, o Spark cruza balde com balde, sem embaralhar o histórico (storage-partitioned join): os
ids já publicados são lidos, mas só os ids do dia são embaralhados (ao gravar a tabela de apoio
e, depois, ao acrescentar os válidos à tabela de ids). O resultado do cruzamento é pequeno: só
os ids de hoje que já existiam.

Fonte: AWS Prescriptive Guidance, "Using Apache Iceberg on AWS", e AWS Big Data Blog, "How
Ancestry optimizes a 100-billion-row Iceberg table" (storage-partitioned join).
"""

from contextlib import contextmanager
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from saldo_contrato.iceberg_io import criar_tabela, nome_tabela
from saldo_contrato.schemas import COLUNA_PARTICAO

PUBLICADOS = nome_tabela("silver", "id_publicado")
CANDIDATOS = nome_tabela("silver", "id_candidato")
_DDL = f"id_transacao STRING, {COLUNA_PARTICAO} DATE"
# Configuração que faz o Spark cruzar balde a balde duas tabelas Iceberg divididas do mesmo jeito
# (storage-partitioned join). Vale SÓ durante o cruzamento dos ids. Ligada na sessão inteira, ela
# faz toda leitura de tabela Iceberg virar uma tarefa por partição: numa tabela particionada por
# dia, o dia inteiro era lido por uma tarefa só, sem paralelismo. Foi o que se mediu em
# homologação com 32 milhões de linhas: sete leituras da silver no portão de qualidade, cada uma
# numa única tarefa, 17 minutos no total, com 24 núcleos disponíveis.
CONFIGURACAO = {
    "spark.sql.sources.v2.bucketing.enabled": "true",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled": "true",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
}


@contextmanager
def _cruzando_por_baldes(spark: SparkSession):
    """Liga a configuração de baldes e devolve a sessão ao que era ao sair."""
    antes = {chave: spark.conf.get(chave, None) for chave in CONFIGURACAO}
    for chave, valor in CONFIGURACAO.items():
        spark.conf.set(chave, valor)
    try:
        yield
    finally:
        for chave, valor in antes.items():
            if valor is None:
                spark.conf.unset(chave)
            else:
                spark.conf.set(chave, valor)



def preparar(spark: SparkSession, baldes: int, silver: str) -> None:
    """Cria as duas tabelas, se ainda não existem, e carrega na tabela de ids todos os que a
    silver já tem (uma vez só: daí em diante, cada execução publica os ids do seu dia).

    Carrega a silver inteira, e não só os dias anteriores ao dia em processamento: o cruzamento
    já olha só os dias anteriores, e publicar troca os ids do dia. Assim, se a primeira execução
    depois de recriar a tabela for o reprocesso de um dia do meio, os dias posteriores a ele não
    ficam de fora.

    A carga é decidida pelo conteúdo, não pela existência da tabela: ela acontece enquanto a
    tabela de ids não tiver nenhum commit de dado. Se o job cair entre criar a tabela e carregar
    o histórico, a nova tentativa encontra a tabela criada e vazia e refaz a carga (que é um
    commit só); decidir pela existência pularia a carga e deixaria passar ids repetidos.

    O número de baldes vale na criação; mudá-lo depois exige recriar as tabelas.
    """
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
    sem_carga = spark.table(f"{PUBLICADOS}.snapshots").isEmpty()
    if sem_carga and spark.catalog.tableExists(silver):
        spark.table(silver).select("id_transacao", COLUNA_PARTICAO).writeTo(PUBLICADOS).append()


def ja_publicados(spark: SparkSession, do_dia: DataFrame, dia: date) -> tuple[DataFrame, int]:
    """Ids do dia que já foram publicados em dias ANTERIORES (o próprio dia está sendo refeito).

    Grava os ids do dia na tabela de apoio e cruza as duas tabelas balde a balde. Devolve o
    resultado já calculado e em cache (quem chama faz o unpersist) e quantos ids são: o cálculo
    tem de acontecer aqui dentro, enquanto a configuração de baldes está ligada.
    """
    # Sem distinct: seria um embaralhamento de todos os ids do dia só para tirar repetidos, e
    # quem usa o resultado (pequeno) já os tira.
    ids = do_dia.select("id_transacao").filter(F.col("id_transacao").isNotNull())
    ids.withColumn(COLUNA_PARTICAO, F.lit(dia)).writeTo(CANDIDATOS).overwrite(F.lit(True))
    with _cruzando_por_baldes(spark):
        anteriores = spark.table(PUBLICADOS).filter(F.col(COLUNA_PARTICAO) < F.lit(dia))
        candidatos = spark.table(CANDIDATOS).select("id_transacao")
        repetidos = candidatos.join(anteriores, "id_transacao", "left_semi").persist()
        return repetidos, repetidos.count()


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

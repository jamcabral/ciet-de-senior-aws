"""Criação de tabelas Iceberg V3 e escrita idempotente por dia."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType

from saldo_contrato import data_dictionary
from saldo_contrato.config import CATALOGO

VERSAO_FORMATO = "3"


def nome_tabela(camada: str, tabela: str) -> str:
    return f"{CATALOGO}.{camada}.{tabela}"


def criar_tabela(
    spark: SparkSession,
    tabela: str,
    colunas_ddl: str,
    coluna_particao: str,
    particionamento: str | None = None,
    propriedades: dict[str, str] | None = None,
) -> None:
    """Cria a tabela (e o namespace) se ainda não existir, sempre em Iceberg V3.

    A partição é ``coluna_particao`` (o dia), a não ser que ``particionamento`` diga outra coisa
    (por exemplo, ``bucket(16, id_transacao)``). ``propriedades`` acrescenta propriedades de
    tabela; como tudo aqui, só valem na criação.

    A descrição da tabela e de cada coluna vem do dicionário de dados e fica no catálogo.
    """
    # O caso de todo dia: a tabela já existe. Uma consulta ao catálogo custa menos que os dois
    # comandos de criação, e cada job chama isto várias vezes antes de tocar em dado.
    if spark.catalog.tableExists(tabela):
        return
    namespace = tabela.rsplit(".", 1)[0]
    extras = "".join(f",\n            '{chave}' = '{valor}'" for chave, valor in (propriedades or {}).items())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tabela} ({data_dictionary.com_descricoes(tabela, colunas_ddl)})
        USING iceberg
        PARTITIONED BY ({particionamento or coluna_particao})
        COMMENT '{data_dictionary.descricao_da_tabela(tabela)}'
        TBLPROPERTIES (
            'format-version' = '{VERSAO_FORMATO}',
            -- Agrupa as linhas por partição antes de gravar: poucos arquivos grandes por dia.
            -- Depende do AQE (ligado por padrão) para dividir um dia grande em vários arquivos.
            'write.distribution-mode' = 'hash'{extras}
        )
        """
    )


def sobrescrever_dia(df: DataFrame, tabela: str, coluna_particao: str, dia: date) -> None:
    """Substitui, num único commit, tudo que a tabela tem para o dia pelo conteúdo de ``df``.

    É o que torna a reexecução idempotente: rodar duas vezes o mesmo dia deixa a tabela igual.
    O filtro explícito (em vez de sobrescrita dinâmica de partição) garante que o dia seja
    limpo mesmo quando ``df`` vem vazio — a sobrescrita dinâmica só troca partições que
    aparecem nos dados novos e deixaria sobras de uma execução anterior.

    O Iceberg não confere se as linhas novas pertencem ao filtro; por isso a checagem prévia.
    Ela é uma ação Spark a mais. Quando a partição vem dos dados (silver, gold), passe um
    DataFrame persistido; quando é um literal (bronze), o otimizador a resolve sem ler nada.
    """
    if type(dia) is not date:
        raise TypeError(f"'dia' deve ser datetime.date, veio {type(dia).__name__}.")
    tipo_coluna = df.schema[coluna_particao].dataType
    if not isinstance(tipo_coluna, DateType):
        raise TypeError(
            f"A coluna de partição {coluna_particao!r} deve ser DATE, é {tipo_coluna.simpleString()}."
        )

    fora_do_dia = df.filter(F.col(coluna_particao).isNull() | (F.col(coluna_particao) != F.lit(dia))).limit(1)
    if fora_do_dia.count() > 0:
        raise ValueError(f"Escrita em {tabela} contém linhas fora do dia {dia}; nada foi gravado.")
    df.writeTo(tabela).overwrite(F.col(coluna_particao) == F.lit(dia))


def substituir_tabela(df: DataFrame, tabela: str) -> None:
    """Recria uma tabela pequena de referência (sem partição) com o conteúdo de ``df``, em V3."""
    namespace = tabela.rsplit(".", 1)[0]
    df.sparkSession.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    (
        df.writeTo(tabela)
        .using("iceberg")
        .tableProperty("format-version", VERSAO_FORMATO)
        .tableProperty("comment", data_dictionary.TABELAS.get(data_dictionary.chave(tabela), ""))
        .createOrReplace()
    )


def versao_formato(spark: SparkSession, tabela: str) -> str:
    """Lê do metadado da tabela a versão do formato Iceberg."""
    linhas = spark.sql(f"SHOW TBLPROPERTIES {tabela} ('format-version')").collect()
    return linhas[0]["value"]

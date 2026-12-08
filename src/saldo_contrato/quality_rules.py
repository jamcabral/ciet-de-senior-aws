"""Regras de qualidade do contrato de dados, aplicadas na silver.

Cada regra é uma função que devolve uma condição "linha reprovada". ``classificar`` aplica todas
e anota em ``motivos_rejeicao`` a lista das regras violadas (todas, não só a primeira).
Lista vazia = linha válida.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from saldo_contrato.schemas import CAMPOS_ORIGEM, COLUNA_DATA_ORIGEM, COLUNA_PARTICAO, FORMATO_DATA

TIPOS_CONTRATO = ("CC", "POUP", "CDB", "LCI", "CONSORCIO", "SEGURO")
TIPOS_LANCAMENTO = ("DEBITO", "CREDITO", "TARIFA", "JUROS", "IOF")

# Códigos das regras, na ordem em que aparecem em motivos_rejeicao.
CAMPO_OBRIGATORIO_AUSENTE = "campo_obrigatorio_ausente"
TIPO_OU_DOMINIO_INVALIDO = "tipo_ou_dominio_invalido"
VALOR_NAO_POSITIVO = "valor_nao_positivo"
DATA_LANCAMENTO_FUTURA = "data_lancamento_futura"
COSIF_FORA_DO_DOMINIO = "cosif_fora_do_dominio"
ID_TRANSACAO_DUPLICADO = "id_transacao_duplicado"
REGRAS = (
    CAMPO_OBRIGATORIO_AUSENTE,
    TIPO_OU_DOMINIO_INVALIDO,
    VALOR_NAO_POSITIVO,
    DATA_LANCAMENTO_FUTURA,
    COSIF_FORA_DO_DOMINIO,
    ID_TRANSACAO_DUPLICADO,
)

# Os 12 campos do contrato chegam da bronze como texto (a data de processamento original está
# em dt_processamento_origem; dt_processamento é a partição, já DATE, do dia da execução).
_CAMPOS_TEXTO = CAMPOS_ORIGEM
# dt_lancamento: data e hora, com fração de segundo opcional (uma origem Parquet pode trazê-la).
_FORMATO_DATA_HORA = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?\z"


def _vazio(coluna: str) -> Column:
    return F.col(coluna).isNull() | (F.trim(F.col(coluna)) == "")


def _preenchido(coluna: str) -> Column:
    return ~_vazio(coluna)


def tipar(df: DataFrame) -> DataFrame:
    """Acrescenta as versões tipadas dos campos (nulas quando o texto não é conversível).

    As expressões regulares garantem o formato exato antes do cast, que sozinho é tolerante
    demais (aceitaria '1e3' como número ou '2026-8-2' como data). Terminam em \\z (fim do
    texto) e não em $, que em regex Java também casa antes de uma quebra de linha final.

    try_cast e não cast: no Spark 4 o modo ANSI vem ligado (padrão desde o Glue 6.0) e cast derruba
    o job num valor que não converte (30 de fevereiro, número maior que decimal(18,2)).
    try_cast devolve nulo, e a linha vai para a quarentena, sem desligar o modo ANSI.
    """
    valor, lancamento, estorno = F.col("valor_lancamento"), F.col("dt_lancamento"), F.col("flag_estorno")
    return (
        df.withColumn("_valor", F.when(valor.rlike(r"^-?\d+(\.\d{1,2})?\z"), valor.try_cast("decimal(18,2)")))
        .withColumn(
            "_dt_lancamento",
            # Nulo para data ou hora que não existe (30 de fevereiro, 24:00:00).
            F.when(lancamento.rlike(_FORMATO_DATA_HORA), lancamento.try_cast("timestamp")),
        )
        .withColumn("_estorno", F.when(estorno == "true", True).when(estorno == "false", False))
        .withColumn(
            "_dt_processamento",
            F.when(F.col(COLUNA_DATA_ORIGEM).rlike(FORMATO_DATA), F.col(COLUNA_DATA_ORIGEM).try_cast("date")),
        )
    )


def campo_obrigatorio_ausente() -> Column:
    """Completude: nenhum dos 12 campos do contrato pode vir nulo ou só com espaços."""
    reprovada = F.lit(False)
    for campo in _CAMPOS_TEXTO:
        reprovada = reprovada | _vazio(campo)
    return reprovada


def tipo_ou_dominio_invalido() -> Column:
    """Campo preenchido cujo texto não é do tipo do contrato ou está fora dos valores enumerados."""
    return (
        (_preenchido("valor_lancamento") & F.col("_valor").isNull())
        | (_preenchido("dt_lancamento") & F.col("_dt_lancamento").isNull())
        | (_preenchido("flag_estorno") & F.col("_estorno").isNull())
        | (_preenchido(COLUNA_DATA_ORIGEM) & F.col("_dt_processamento").isNull())
        | (_preenchido("tipo_contrato") & ~F.col("tipo_contrato").isin(*TIPOS_CONTRATO))
        | (_preenchido("tipo_lancamento") & ~F.col("tipo_lancamento").isin(*TIPOS_LANCAMENTO))
    )


def valor_nao_positivo() -> Column:
    """valor_lancamento > 0: o estorno é indicado por flag_estorno, nunca por sinal negativo."""
    return F.col("_valor") <= 0


def data_lancamento_futura() -> Column:
    """dt_lancamento <= dt_processamento, comparando DATAS.

    dt_lancamento tem hora e dt_processamento não: comparar direto trataria o dia de
    processamento como meia-noite e reprovaria todo lançamento feito ao longo do próprio dia.
    """
    # Só quando a data de processamento da linha é válida: sem ela, não há com o que comparar
    # (a linha já está reprovada por completude ou por tipo).
    data_do_lancamento = F.to_date(F.col("_dt_lancamento"))
    return F.col("_dt_processamento").isNotNull() & (data_do_lancamento > F.col(COLUNA_PARTICAO))


def cosif_fora_do_dominio() -> Column:
    """cod_cosif tem de existir na tabela de domínio (``_cosif_ok`` vem do join com ela)."""
    return _preenchido("cod_cosif") & F.col("_cosif_ok").isNull()


def classificar(lancamentos: DataFrame, cosif: DataFrame, ids_ja_publicados: DataFrame) -> DataFrame:
    """Devolve os lançamentos do dia com os campos tipados e ``motivos_rejeicao``.

    ``cosif``: tabela de domínio (coluna ``cod_cosif``).
    ``ids_ja_publicados``: ``id_transacao`` já presentes na silver em dias anteriores.
    """
    # Broadcast: o domínio tem poucas linhas; enviá-lo inteiro a cada executor evita o shuffle
    # da tabela grande de lançamentos.
    dominio = F.broadcast(cosif.select("cod_cosif").distinct().withColumn("_cosif_ok", F.lit(True)))
    df = tipar(lancamentos).join(dominio, "cod_cosif", "left")

    regras_por_linha = {
        CAMPO_OBRIGATORIO_AUSENTE: campo_obrigatorio_ausente(),
        TIPO_OU_DOMINIO_INVALIDO: tipo_ou_dominio_invalido(),
        VALOR_NAO_POSITIVO: valor_nao_positivo(),
        DATA_LANCAMENTO_FUTURA: data_lancamento_futura(),
        COSIF_FORA_DO_DOMINIO: cosif_fora_do_dominio(),
    }
    # when sem otherwise devolve nulo quando a regra passa; array_compact tira os nulos.
    df = df.withColumn(
        "motivos_rejeicao",
        F.array_compact(F.array(*[F.when(cond, F.lit(cod)) for cod, cond in regras_por_linha.items()])),
    )
    return _marcar_duplicados(df, ids_ja_publicados)


def _marcar_duplicados(df: DataFrame, ids_ja_publicados: DataFrame) -> DataFrame:
    """Unicidade global de id_transacao, avaliada só entre as linhas aprovadas nas outras regras.

    Vence a primeira ocorrência: um id já publicado em dia anterior não é desfeito (dia contábil
    fechado); dentro do dia, fica o lançamento mais antigo; com o mesmo horário, a primeira na
    ordem dos campos. As demais vão para a quarentena.
    """
    candidata = F.size("motivos_rejeicao") == 0
    # Ordem total e determinística: o lançamento mais antigo e, em empate de horário, a ordem dos
    # próprios campos da linha. Não depende de como o Spark divide os dados nem da ordem de
    # chegada; duas linhas só empatam se forem idênticas nos 12 campos, e aí tanto faz qual fica.
    # Só as candidatas disputam entre si, por id. As demais (já reprovadas) não entram na disputa:
    # se fossem agrupadas pelo id, todas as de id vazio cairiam num grupo só, numa única tarefa
    # (com 1% de ids vazios em produção, milhões de linhas), e o AQE só trata skew em join. Cada
    # uma ganha uma chave própria, o hash da linha, e o grupo delas se espalha.
    chave = F.when(candidata, F.col("id_transacao")).otherwise(
        F.xxhash64(*[F.col(campo) for campo in CAMPOS_ORIGEM]).cast("string")
    )
    ordem = Window.partitionBy(chave, candidata).orderBy(
        F.col("_dt_lancamento"), *[F.col(campo) for campo in CAMPOS_ORIGEM]
    )
    # dropDuplicates: se o histórico tivesse um id repetido, o join multiplicaria a linha de hoje.
    # ids_ja_publicados chega pequeno: só os ids de hoje que já existiam (published_ids.py).
    ja_publicados = (
        ids_ja_publicados.select("id_transacao").dropDuplicates().withColumn("_ja_publicado", F.lit(True))
    )
    duplicada = candidata & ((F.row_number().over(ordem) > 1) | F.col("_ja_publicado").isNotNull())
    return (
        df.join(ja_publicados, "id_transacao", "left")
        .withColumn(
            "motivos_rejeicao",
            F.when(duplicada, F.array(F.lit(ID_TRANSACAO_DUPLICADO))).otherwise(F.col("motivos_rejeicao")),
        )
        .drop("_ja_publicado", "_cosif_ok")
    )

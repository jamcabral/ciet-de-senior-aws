"""Bronze: ingestão fiel do arquivo de origem, um dia por execução.

A bronze guarda os 12 campos do contrato em texto, exatamente como vieram, numa tabela Iceberg
(com histórico de versões e consulta a uma versão anterior). Não tipa nem julga valores.

Três situações são tratadas de forma diferente:

- Cabeçalho fora do contrato: o arquivo não é o dataset do contrato. O job falha e nada é
  gravado.
- Linha com número de colunas diferente de 12: não dá para saber qual valor é de qual campo.
  A linha vai inteira, como texto, para a tabela de rejeitados da bronze (a quarentena desta
  camada), e as demais seguem. Acima de um limite de linhas rejeitadas, o dia é bloqueado:
  costuma ser sinal de mudança de layout ou de delimitador quebrado na origem.
- Linha com estrutura e valor inválido (valor negativo, COSIF inexistente, campo vazio, inclusive
  dt_processamento vazio ou fora do formato): entra na bronze como veio; quem julga é a silver,
  que a manda para a quarentena.
"""

from datetime import date

from py4j.protocol import Py4JJavaError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from saldo_contrato.schemas import (
    COLUNA_DATA_ORIGEM,
    COLUNA_LINHA_BRUTA,
    COLUNA_PARTICAO,
    COLUNAS_CONTRATO,
    FORMATO_DATA,
    MOTIVO_SEM_ESTRUTURA,
)

FORMATOS = ("csv", "parquet")
_PASTA_PARTICAO = f"{COLUNA_PARTICAO}="


class ErroDeOrigem(Exception):
    """O arquivo de origem não serve para ingestão."""


def ler_origem(spark: SparkSession, caminho: str, formato: str = "csv") -> DataFrame:
    """Lê a origem (CSV ou Parquet) com as 12 colunas do contrato como texto, sem inferir tipos,
    mais a coluna ``_linha_bruta``: nula na linha íntegra; com o texto original na linha cujo
    número de colunas não é 12.

    CSV:
    - O cabeçalho de cada arquivo é conferido contra as colunas do contrato antes da leitura
      (sem diferenciar maiúsculas de minúsculas); se divergir, ``ErroDeOrigem``.
    - ``mode=PERMISSIVE``: a linha com colunas a mais ou a menos não derruba a leitura; o Spark
      põe o texto dela em ``_linha_bruta``.

    Parquet (formato de origem do contrato): as colunas já vêm tipadas pela origem e são
    convertidas para texto, para a bronze ter o mesmo formato nos dois casos. A validação de
    estrutura é a presença das 12 colunas do contrato (nomes exatos); colunas a mais são
    ignoradas e tipos diferentes dos do contrato são julgados pela silver. Não existe linha sem
    estrutura em Parquet. Um TIMESTAMP gravado como instante é escrito em texto no fuso da
    sessão (America/Sao_Paulo): a origem deve gravar em horário de Brasília ou sem fuso.
    """
    if formato == "parquet":
        return _ler_parquet(spark, caminho).withColumn(COLUNA_LINHA_BRUTA, F.lit(None).cast("string"))
    if formato != "csv":
        raise ErroDeOrigem(f"Formato de origem não suportado: {formato!r} (use csv ou parquet).")

    _conferir_cabecalhos(spark, caminho)
    # Com a poda de colunas ligada (padrão), uma contagem leria só as colunas pedidas e o Spark
    # não marcaria a linha com número errado de colunas.
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    colunas = [*COLUNAS_CONTRATO, COLUNA_LINHA_BRUTA]
    return (
        spark.read.option("header", True)
        .option("recursiveFileLookup", True)  # a pasta do dia pode ter uma subpasta por agência
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", COLUNA_LINHA_BRUTA)
        .schema(StructType([StructField(c, StringType()) for c in colunas]))
        .csv(caminho)
    )


def _nao_e_dado_para_o_spark(nome: str) -> bool:
    """Diz se o Spark deixa de ler um arquivo por causa do nome dele.

    É o último filtro do Spark antes da leitura (``isDataPath``), e ele olha só o nome do
    arquivo: não é dado o que começa com ``.`` e o que começa com ``_`` e não tem ``=``
    (``_SUCCESS`` não é dado; ``_a=b.csv`` é). A conferência de cabeçalho pula só esses. O Spark
    também não lê o arquivo de tamanho zero; a conferência o abre e, sem cabeçalho, bloqueia. O nome
    da pasta não entra na conta: o Spark ignora algumas pastas (``_temporary``, por exemplo) e lê
    outras de nome parecido (``_metadata``), e a regra muda com o sistema de arquivos. Por isso
    um arquivo dentro de pasta que o Spark ignora é conferido assim mesmo: conferir a mais pode
    bloquear um dia à toa; conferir a menos deixaria entrar arquivo sem cabeçalho conferido.
    """
    return (nome.startswith("_") and "=" not in nome) or nome.startswith(".")


def _conferir_cabecalhos(spark: SparkSession, caminho: str) -> None:
    """Lê a primeira linha de cada arquivo e exige as 12 colunas do contrato, na ordem.

    No modo PERMISSIVE o Spark só avisa no log quando o cabeçalho diverge e lê as linhas pela
    posição; por isso a conferência é feita aqui, antes. São poucos arquivos por dia (landing
    por dia, um arquivo por agência), e só a primeira linha de cada um é lida. A pasta é
    percorrida com as subpastas.
    """
    jvm, configuracao = spark._jvm, spark._jsc.hadoopConfiguration()
    raiz = jvm.org.apache.hadoop.fs.Path(caminho)
    sistema = raiz.getFileSystem(configuracao)
    try:
        encontrados, arquivos = sistema.listFiles(raiz, True), []  # True: com as subpastas
        while encontrados.hasNext():
            arquivos.append(encontrados.next().getPath())
    except Py4JJavaError as erro:
        raise ErroDeOrigem(f"Origem não encontrada: {caminho}.") from erro
    # Marcadores do Hadoop/Spark (_SUCCESS, .crc) não são dados: o Spark não os lê.
    arquivos = [a for a in arquivos if not _nao_e_dado_para_o_spark(a.getName())]
    if not arquivos:
        raise ErroDeOrigem(f"Origem sem nenhum arquivo de dados: {caminho}.")
    esperado = ",".join(COLUNAS_CONTRATO).lower()
    compactadores = jvm.org.apache.hadoop.io.compress.CompressionCodecFactory(configuracao)
    for arquivo in arquivos:
        fluxo = sistema.open(arquivo)
        # Arquivo compactado (.gz, por exemplo): o Spark o lê pelo compactador do Hadoop; a
        # conferência tem de abrir do mesmo jeito, senão leria os bytes compactados.
        compactador = compactadores.getCodec(arquivo)
        if compactador is not None:
            fluxo = compactador.createInputStream(fluxo)
        leitor = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(fluxo, "UTF-8"))
        try:
            cabecalho = leitor.readLine() or ""
        finally:
            leitor.close()
        # Marca de ordem de bytes (BOM) que alguns sistemas põem no início do arquivo UTF-8.
        if cabecalho.lstrip("\ufeff").strip().lower() != esperado:
            raise ErroDeOrigem(
                f"Arquivo de origem com cabeçalho fora do contrato: {arquivo.getName()}. Nada foi gravado."
            )


def _ler_parquet(spark: SparkSession, caminho: str) -> DataFrame:
    leitor = spark.read
    if _PASTA_PARTICAO in caminho:
        # Origem particionada em pastas "dt_processamento=AAAA-MM-DD": ao ler só a pasta do dia,
        # a coluna da partição não está nos arquivos; basePath faz o Spark recuperá-la do caminho.
        leitor = leitor.option("basePath", caminho.split(_PASTA_PARTICAO)[0])
    df = leitor.parquet(caminho)
    faltando = [c for c in COLUNAS_CONTRATO if c not in df.columns]
    if faltando:
        raise ErroDeOrigem(f"Origem Parquet em {caminho} sem a(s) coluna(s) do contrato: {faltando}.")
    return df.select(*[F.col(c).cast("string").alias(c) for c in COLUNAS_CONTRATO])


def _data_invalida() -> F.Column:
    """Texto de dt_processamento vazio, fora de AAAA-MM-DD ou que não existe no calendário."""
    texto = F.col(COLUNA_PARTICAO)
    # try_cast: no Spark 4 (modo ANSI, padrão desde o Glue 6.0) cast falharia numa data que não existe.
    valida = texto.rlike(FORMATO_DATA) & texto.try_cast("date").isNotNull()
    # coalesce: texto nulo torna a condição nula, e nulo também é "data inválida".
    return ~F.coalesce(valida, F.lit(False))


def contar_origem(origem: DataFrame, dia: date) -> dict[str, int]:
    """Numa única passada: linhas do arquivo, linhas do dia pedido, linhas sem data válida e
    linhas rejeitadas por não terem a estrutura do contrato.

    O dia é selecionado por igualdade de TEXTO com AAAA-MM-DD (e não por conversão para data,
    que aceitaria variações como '2026-8-20' ou '2026-08-20 10:00' e perderia o texto original).
    A linha sem estrutura não entra em nenhuma das duas contagens: seus campos não são confiáveis.
    """
    integra = F.col(COLUNA_LINHA_BRUTA).isNull()
    contagem = origem.agg(
        F.count(F.lit(1)).alias("linhas_arquivo"),
        F.count(F.when(integra & (F.col(COLUNA_PARTICAO) == dia.isoformat()), 1)).alias("linhas_do_dia"),
        F.count(F.when(integra & _data_invalida(), 1)).alias("linhas_sem_data_valida"),
        F.count(F.when(~integra, 1)).alias("linhas_rejeitadas"),
    )
    return contagem.first().asDict()


def linhas_a_ingerir(contagem: dict[str, int]) -> int:
    """Linhas que entram na partição do dia: as do dia e as que vieram sem data válida."""
    return contagem["linhas_do_dia"] + contagem["linhas_sem_data_valida"]


def validar_contagem(
    contagem: dict[str, int], dia: date, caminho: str, limite_rejeitadas: float = 1.0
) -> None:
    """Bloqueia a ingestão se o arquivo não tiver nenhuma linha para o dia, ou se a fração de
    linhas sem estrutura passar do limite (sinal de layout trocado ou de delimitador quebrado)."""
    if linhas_a_ingerir(contagem) == 0:
        raise ErroDeOrigem(f"Nenhuma linha com dt_processamento = {dia} em {caminho}.")
    rejeitadas, total = contagem["linhas_rejeitadas"], contagem["linhas_arquivo"]
    if rejeitadas / total > limite_rejeitadas:
        raise ErroDeOrigem(
            f"{rejeitadas} de {total} linhas ({rejeitadas / total:.1%}) sem a estrutura do contrato em "
            f"{caminho}, acima do limite de {limite_rejeitadas:.0%}. Nada foi gravado."
        )


def preparar_bronze(origem: DataFrame, dia: date, run_id: str) -> DataFrame:
    """Seleciona as linhas do dia e acrescenta a partição e as colunas de linhagem.

    Entram as linhas com dt_processamento igual ao dia pedido e as que vieram sem data válida
    (vazia ou fora do formato): estas ficam na partição do dia da execução, que em produção é o
    dia do arquivo, e a silver as manda para a quarentena. O texto original da data é preservado
    em ``dt_processamento_origem``; a partição ``dt_processamento`` é o dia da execução.
    """
    return (
        origem.filter(F.col(COLUNA_LINHA_BRUTA).isNull())
        .filter((F.col(COLUNA_PARTICAO) == dia.isoformat()) | _data_invalida())
        .drop(COLUNA_LINHA_BRUTA)
        .withColumn(COLUNA_DATA_ORIGEM, F.col(COLUNA_PARTICAO))
        .withColumn(COLUNA_PARTICAO, F.lit(dia))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_arquivo_origem", F.input_file_name())
        .withColumn("_ingerido_em", F.current_timestamp())
    )


def preparar_rejeitadas(origem: DataFrame, dia: date, run_id: str) -> DataFrame:
    """Linhas sem a estrutura do contrato, com o texto original, o motivo e a linhagem.

    Ficam na partição do dia da execução (em produção, o dia do arquivo): sem estrutura, não há
    como ler de que dia a linha diz ser.

    ``primeiro_campo`` é o que o Spark leu na primeira posição da linha (em geral o
    id_transacao): ajuda a localizar o registro na origem. Também é exigência do Spark, que não
    deixa consultar só a coluna da linha bruta direto do arquivo.
    """
    return origem.filter(F.col(COLUNA_LINHA_BRUTA).isNotNull()).select(
        F.col(COLUNA_LINHA_BRUTA).alias("linha_bruta"),
        F.col(COLUNAS_CONTRATO[0]).alias("primeiro_campo"),
        F.lit(MOTIVO_SEM_ESTRUTURA).alias("motivo"),
        F.lit(dia).alias(COLUNA_PARTICAO),
        F.lit(run_id).alias("_run_id"),
        F.input_file_name().alias("_arquivo_origem"),
        F.current_timestamp().alias("_ingerido_em"),
    )

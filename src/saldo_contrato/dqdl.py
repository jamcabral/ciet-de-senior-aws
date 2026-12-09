"""Regras de qualidade de cada camada, em DQDL (a linguagem do AWS Glue Data Quality).

As regras ficam em arquivos ``rules/<camada>.dqdl``, dentro do pacote. Na AWS, o Terraform
registra esses mesmos arquivos como conjuntos de regras do Glue Data Quality, e é o serviço que
avalia as tabelas. Fora da AWS o serviço não existe; para a demonstração local e para os testes
das regras, este módulo avalia o subconjunto de DQDL que os arquivos usam:

    RowCount > N            ColumnCount = N         IsComplete "coluna"
    IsPrimaryKey "c1" "c2"  ColumnValues "c" > N    ColumnValues "c" >= N
    ColumnValues "c" in ["a", "b"]                  CustomSql "select count(*) ..." = 0

Não é uma reimplementação do serviço: não calcula nota, não guarda histórico, não detecta
anomalia (o bloco Analyzers dos arquivos é ignorado aqui). Um tipo de regra fora da lista acima
faz a leitura falhar, para o arquivo e o avaliador local não se afastarem em silêncio.
"""

import re
from importlib import resources

from pyspark.sql import DataFrame

CAMADAS = ("bronze", "silver", "gold")
# Tabela avaliada em cada camada (a principal de cada uma).
TABELA_AVALIADA = {"bronze": "lancamento_raw", "silver": "lancamento", "gold": "saldo_contrato_diario"}
# Coluna do dia em cada tabela avaliada: a avaliação olha só as linhas do dia processado.
COLUNA_DO_DIA = {"bronze": "dt_processamento", "silver": "dt_processamento", "gold": "dt_referencia"}

_REGRA = re.compile(
    r"""^(?:
        (?P<linhas>RowCount)\s*>\s*(?P<minimo>\d+)
      | (?P<colunas>ColumnCount)\s*=\s*(?P<quantidade>\d+)
      | (?P<completa>IsComplete)\s+"(?P<coluna>\w+)"
      | (?P<chave>IsPrimaryKey)\s+(?P<chaves>"\w+"(?:\s+"\w+")*)
      | (?P<valores>ColumnValues)\s+"(?P<campo>\w+)"\s+
            (?:(?P<operador>>=|>)\s*(?P<numero>-?\d+(?:\.\d+)?)
             | in\s+\[(?P<lista>"[^"]*"(?:\s*,\s*"[^"]*")*)\])
      | (?P<sql>CustomSql)\s+"(?P<consulta>[^"]+)"\s*=\s*0
    )$""",
    re.VERBOSE,
)


# Camadas que têm, além das regras que bloqueiam, regras de alerta (rules/<camada>_alerta.dqdl):
# são avaliadas pelo job da camada, logo depois das regras que bloqueiam, e uma reprovação avisa mas
# não impede o fechamento do dia.
#
# Gold, contratos por conta (o enunciado espera de 3 a 5 em média):
# - conta fora da curva: mais contratos que Q3 + 1,5 x (Q3 - Q1), a cerca de Tukey, calculada
#   sobre as contas do próprio dia (não depende de um número fixo nem de distribuição normal);
# - média de contratos por conta fora da faixa de 3 a 5.
# É alerta e não quarentena porque a regra é sobre a conta, não sobre o lançamento: retirar os
# lançamentos de uma conta com muitos contratos deixaria errados o saldo dela e a reconciliação.
# As regras de alerta olham gold.saldo_conta_diario, que já tem uma linha por conta com a
# quantidade de contratos (qt_contratos): não é preciso agrupar os contratos de novo.
CAMADAS_COM_ALERTA = ("gold",)
TABELA_DE_ALERTA = {"gold": "saldo_conta_diario"}


def ler_regras(camada: str, alerta: bool = False) -> str:
    """Texto DQDL da camada, como está no pacote (é o que o Terraform envia ao Glue)."""
    arquivo = f"{camada}_alerta.dqdl" if alerta else f"{camada}.dqdl"
    return resources.files("saldo_contrato").joinpath("rules", arquivo).read_text(encoding="utf-8")


def separar(texto: str) -> list[str]:
    """Uma regra por linha, entre ``Rules = [`` e ``]``.

    O bloco ``Analyzers = [...]``, quando existe, fica de fora: são as estatísticas que o AWS
    Glue Data Quality guarda a cada execução para a detecção de anomalias, que só existe no
    serviço. O avaliador local não as calcula.
    """
    texto = re.split(r"\n\s*Analyzers\s*=", texto, maxsplit=1)[0]
    corpo = re.fullmatch(r"\s*Rules\s*=\s*\[(.*)\]\s*", texto, re.DOTALL)
    if not corpo:
        raise ValueError("DQDL fora do formato esperado: Rules = [ ... ]")
    regras = [linha.strip().rstrip(",") for linha in corpo.group(1).splitlines() if linha.strip()]
    for regra in regras:
        if not _REGRA.match(regra):
            raise ValueError(f"Regra DQDL que o avaliador local não conhece: {regra}")
    return regras


def avaliar(df: DataFrame, texto: str) -> list[tuple[str, bool, str]]:
    """Avalia cada regra sobre a tabela; devolve (regra, aprovada, detalhe)."""
    df.createOrReplaceTempView("primary")  # o nome que o DQDL dá à tabela avaliada
    spark = df.sparkSession
    try:
        return [(regra, *_avaliar_regra(spark, df, _REGRA.match(regra))) for regra in separar(texto)]
    finally:
        spark.catalog.dropTempView("primary")


def _contar(spark, condicao: str) -> int:
    return spark.sql(f"select count(*) from primary where {condicao}").first()[0]


def _avaliar_regra(spark, df: DataFrame, r: re.Match) -> tuple[bool, str]:
    if r["linhas"]:
        linhas = df.count()
        return linhas > int(r["minimo"]), f"{linhas} linhas"
    if r["colunas"]:
        return len(df.columns) == int(r["quantidade"]), f"{len(df.columns)} colunas"
    if r["completa"]:
        nulos = _contar(spark, f"`{r['coluna']}` is null")
        return nulos == 0, f"{nulos} nulos"
    if r["chave"]:
        colunas = re.findall(r'"(\w+)"', r["chaves"])
        lista = ", ".join(f"`{c}`" for c in colunas)
        nulos = _contar(spark, " or ".join(f"`{c}` is null" for c in colunas))
        repetidas = spark.sql(
            f"select count(*) from (select 1 from primary group by {lista} having count(*) > 1)"
        ).first()[0]
        return nulos == 0 and repetidas == 0, f"{repetidas} chaves repetidas, {nulos} com nulo"
    if r["valores"]:
        if r["operador"]:
            fora = _contar(
                spark, f"`{r['campo']}` is null or not (`{r['campo']}` {r['operador']} {r['numero']})"
            )
        else:
            aceitos = ", ".join(f"'{v}'" for v in re.findall(r'"([^"]*)"', r["lista"]))
            fora = _contar(spark, f"`{r['campo']}` is null or `{r['campo']}` not in ({aceitos})")
        return fora == 0, f"{fora} fora da regra"
    violacoes = spark.sql(r["consulta"]).first()[0]
    return violacoes == 0, f"{violacoes} violações"

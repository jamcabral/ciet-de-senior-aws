"""Teste de fumaça do ambiente: cria uma tabela Iceberg V3, grava, lê e confere a versão do formato."""

import os
import sys
from datetime import date

import pyspark

from saldo_contrato.config import criar_spark
from saldo_contrato.iceberg_io import criar_tabela, nome_tabela, sobrescrever_dia, versao_formato


def main() -> int:
    spark = criar_spark("smoke", os.environ.get("SALDO_AMBIENTE", ""), os.environ.get("SALDO_WAREHOUSE", ""))
    tabela = nome_tabela("smoke", "tabela_v3")
    dia = date(2026, 8, 20)

    criar_tabela(spark, tabela, "id STRING, dt_processamento DATE", "dt_processamento")
    df = spark.createDataFrame([("a", dia), ("b", dia)], "id STRING, dt_processamento DATE")
    sobrescrever_dia(df, tabela, "dt_processamento", dia)
    sobrescrever_dia(df, tabela, "dt_processamento", dia)  # reexecução não pode duplicar

    linhas = spark.table(tabela).count()
    versao = versao_formato(spark, tabela)
    iceberg = spark.sparkContext._jvm.org.apache.iceberg.IcebergBuild.version()
    print(f"spark={pyspark.__version__} iceberg={iceberg} format-version={versao} linhas={linhas}")

    spark.sql(f"DROP TABLE {tabela} PURGE")
    spark.stop()

    if versao != "3" or linhas != 2:
        print("FALHOU: esperado format-version=3 e 2 linhas")
        return 1
    print("OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())

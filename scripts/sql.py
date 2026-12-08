"""Roda uma consulta SQL nas tabelas Iceberg e mostra o resultado. Uso: python scripts/sql.py "SELECT ..." """

import os
import sys

from saldo_contrato.config import criar_spark


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit('Uso: python scripts/sql.py "SELECT ..."')
    spark = criar_spark("sql", os.environ.get("SALDO_AMBIENTE", ""), os.environ.get("SALDO_WAREHOUSE", ""))
    spark.sql(sys.argv[1]).show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

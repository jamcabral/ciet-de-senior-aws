"""Divide o CSV da amostra em um arquivo por dia de processamento, no formato do landing.

O landing de produção recebe uma pasta por dia; a amostra do desafio é um arquivo só, com três
dias. Este script gera, numa pasta local, a mesma estrutura que os jobs esperam no S3:

    <saida>/fin_contabilidade_saldo_contrato/2026/08/20/lancamentos.csv  (e os outros dias)
    <saida>/cosif_dominio/cosif_dominio.csv

Roda uma vez, à mão, antes da primeira validação em homologação (a amostra é confidencial e não
está no repositório). Depois, a pasta é enviada para s3://<bucket de dados de hml>/landing/.

Uso: python3 scripts/aws/split_sample.py <csv da amostra> <csv do domínio COSIF> <pasta de saída>
"""

import re
import shutil
import sys
from pathlib import Path

COLUNA_DO_DIA = 8  # dt_processamento é a 9ª coluna do contrato de dados
DATA = re.compile(r"\d{4}-\d{2}-\d{2}")


def dividir(amostra: Path, cosif: Path, saida: Path) -> dict[str, int]:
    """Grava um CSV por dia (bytes originais de cada linha) e devolve as linhas por dia."""
    with amostra.open("rb") as arquivo:
        cabecalho = arquivo.readline()
        linhas_por_dia: dict[str, list[bytes]] = {}
        for numero, linha in enumerate(arquivo, start=2):
            dia = linha.split(b",")[COLUNA_DO_DIA].decode("ascii", "replace")
            if not DATA.fullmatch(dia):
                # Na amostra toda linha tem data válida. Uma linha sem data não tem pasta certa.
                raise ValueError(f"Linha {numero} sem dt_processamento no formato AAAA-MM-DD: {dia!r}")
            linhas_por_dia.setdefault(dia, []).append(linha)

    for dia, linhas in linhas_por_dia.items():
        pasta = saida / "fin_contabilidade_saldo_contrato" / dia.replace("-", "/")
        pasta.mkdir(parents=True, exist_ok=True)
        (pasta / "lancamentos.csv").write_bytes(cabecalho + b"".join(linhas))

    (saida / "cosif_dominio").mkdir(parents=True, exist_ok=True)
    shutil.copyfile(cosif, saida / "cosif_dominio" / "cosif_dominio.csv")
    return {dia: len(linhas) for dia, linhas in sorted(linhas_por_dia.items())}


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    for dia, linhas in dividir(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])).items():
        print(f"{dia}: {linhas} linhas")

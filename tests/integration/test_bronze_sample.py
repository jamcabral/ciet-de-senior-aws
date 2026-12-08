"""Bronze sobre o arquivo real do desafio (pulado se o arquivo não estiver presente)."""

from datetime import date
from pathlib import Path

import pytest

from saldo_contrato import bronze

DADOS = Path("data-engineer-senior-aws/desafio_tecnico_candidato/dados")
ARQUIVO = DADOS / "fin_contabilidade_saldo_contrato.csv"

pytestmark = pytest.mark.skipif(not ARQUIVO.exists(), reason="arquivo de amostra ausente")


@pytest.mark.parametrize("dia", [date(2026, 8, 20), date(2026, 8, 21), date(2026, 8, 22)])
def test_cada_dia_da_amostra_tem_66666_linhas(spark, dia):
    origem = bronze.ler_origem(spark, str(ARQUIVO))
    assert bronze.contar_origem(origem, dia) == {
        "linhas_arquivo": 199_998,
        "linhas_do_dia": 66_666,
        "linhas_sem_data_valida": 0,
        "linhas_rejeitadas": 0,
    }
    assert bronze.preparar_bronze(origem, dia, "teste").count() == 66_666

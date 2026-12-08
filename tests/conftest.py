import pytest

from saldo_contrato.config import criar_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Sessão Spark única para os testes, com warehouse Iceberg descartável."""
    sessao = criar_spark("testes", "local", str(tmp_path_factory.mktemp("warehouse")))
    yield sessao
    sessao.stop()

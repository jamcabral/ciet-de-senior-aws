"""Leitura dos parâmetros de um job.

O Glue entrega os argumentos do job em ``sys.argv`` no formato ``--chave valor``, junto com
argumentos próprios (``--JOB_NAME``, ``--JOB_RUN_ID`` etc.). Por isso basta ``argparse`` com
``parse_known_args``: o mesmo script roda no Docker e no Glue, sem a biblioteca ``awsglue``.
"""

import argparse
import os
import uuid
from datetime import date

from saldo_contrato.config import AMBIENTES
from saldo_contrato.logging_utils import LogJob


class _Leitor(argparse.ArgumentParser):
    def error(self, message: str):
        # Erro de parâmetro também vira evento estruturado (no Glue, filtrável no CloudWatch)
        # antes do comportamento padrão do argparse: uso em stderr e código de saída 2.
        LogJob(self.prog, "sem_run_id").erro("job_falhou", motivo=f"parâmetro inválido: {message}")
        super().error(message)


def _dia(texto: str) -> date:
    try:
        dia = date.fromisoformat(texto)
        if dia.isoformat() != texto:  # fromisoformat também aceita '20260820' e '2026-W34-4'
            raise ValueError
        return dia
    except ValueError:
        raise argparse.ArgumentTypeError(f"data inválida: {texto!r} (use AAAA-MM-DD)") from None


def ler_parametros(
    job: str,
    extras: tuple[str, ...] = (),
    opcionais: dict[str, str] | None = None,
    argv: list[str] | None = None,
) -> argparse.Namespace:
    """Lê os parâmetros comuns a todos os jobs, os ``extras`` (obrigatórios) e os ``opcionais``
    (nome -> valor padrão). Todos chegam como texto.

    ``--ambiente`` e ``--warehouse`` podem vir das variáveis SALDO_AMBIENTE e SALDO_WAREHOUSE
    (é o que a imagem Docker define). Sem argumento e sem variável, o job não sobe.
    """
    # allow_abbrev=False: '--dt' não vale como '--dt_processamento'.
    leitor = _Leitor(prog=job, allow_abbrev=False)
    leitor.add_argument("--ambiente", choices=AMBIENTES, default=os.environ.get("SALDO_AMBIENTE") or None)
    leitor.add_argument("--warehouse", default=os.environ.get("SALDO_WAREHOUSE") or None)
    leitor.add_argument("--dt_processamento", type=_dia, required=True)
    leitor.add_argument("--JOB_RUN_ID", dest="run_id", default=None)
    for nome in extras:
        leitor.add_argument(f"--{nome}", required=True)
    for nome, padrao in (opcionais or {}).items():
        leitor.add_argument(f"--{nome}", default=padrao)

    # parse_known_args: ignora os argumentos que o Glue acrescenta por conta própria.
    parametros, _ = leitor.parse_known_args(argv)
    # 'choices' não valida o valor padrão, que vem da variável de ambiente.
    if parametros.ambiente not in AMBIENTES:
        leitor.error("informe --ambiente (local ou aws) ou defina SALDO_AMBIENTE")
    if not (parametros.warehouse or "").strip():
        leitor.error("informe --warehouse ou defina SALDO_WAREHOUSE")
    # No Glue o run_id é o da execução do job; localmente, um identificador novo por execução.
    parametros.run_id = parametros.run_id or uuid.uuid4().hex
    return parametros

"""Log estruturado: uma linha JSON por evento, na saída padrão.

No Glue a saída padrão vai para o CloudWatch Logs, onde cada campo vira filtrável.
"""

import json
import logging
import sys
from datetime import UTC, datetime


class _FormatadorJson(logging.Formatter):
    def format(self, registro: logging.LogRecord) -> str:
        evento = {
            **getattr(registro, "campos", {}),
            # Campos fixos por último: quem chama não consegue sobrescrevê-los.
            "ts": datetime.fromtimestamp(registro.created, UTC).isoformat(timespec="milliseconds"),
            "nivel": registro.levelname,
            "evento": registro.getMessage(),
        }
        if registro.exc_info:
            evento["erro"] = self.formatException(registro.exc_info)
        return json.dumps(evento, ensure_ascii=False, default=str)


class _SaidaPadrao(logging.Handler):
    """Escreve no ``sys.stdout`` vigente no momento do evento (e não no de quando o handler foi criado)."""

    def emit(self, registro: logging.LogRecord) -> None:
        sys.stdout.write(self.format(registro) + "\n")
        sys.stdout.flush()


class LogJob:
    """Logger de um job: todo evento carrega job, run_id e dt_processamento."""

    def __init__(self, job: str, run_id: str, dt_processamento: str | None = None):
        self._contexto = {"job": job, "run_id": run_id, "dt_processamento": dt_processamento}
        self._logger = logging.getLogger(f"saldo_contrato.{job}")
        self._logger.setLevel(logging.INFO)
        self._logger.propagate = False
        if not self._logger.handlers:
            saida = _SaidaPadrao()
            saida.setFormatter(_FormatadorJson())
            self._logger.addHandler(saida)

    def _campos(self, campos: dict) -> dict:
        # Contexto por último: job, run_id e dt_processamento não são sobrescritos por quem chama.
        return {"campos": {**campos, **self._contexto}}

    def info(self, evento: str, **campos) -> None:
        self._logger.info(evento, extra=self._campos(campos))

    def aviso(self, evento: str, **campos) -> None:
        self._logger.warning(evento, extra=self._campos(campos))

    def erro(self, evento: str, **campos) -> None:
        """Registra o erro com o stack trace da exceção em tratamento, se houver."""
        ha_excecao = sys.exc_info()[0] is not None
        self._logger.error(evento, extra=self._campos(campos), exc_info=ha_excecao)

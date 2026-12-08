"""Gera lançamentos fictícios no formato do contrato de dados, no volume que se pedir.

Serve para testar o pipeline em volume (o enunciado fala em 300 milhões de lançamentos por dia e
80 milhões de contas ativas; a amostra do desafio tem 66 mil linhas por dia). Nada aqui vem da
amostra: contas, contratos, agências e o domínio COSIF são inventados.

Estrutura gerada (um arquivo por agência e por dia):

    <saida>/fin_contabilidade_saldo_contrato/AAAA/MM/DD/<cod_agencia>/lancamentos.csv
    <saida>/cosif_dominio/cosif_dominio.csv

Como o universo é montado:
- Agências: 320 códigos de 4 dígitos, sorteados uma vez (sempre os mesmos).
- Contas: 80 milhões (--contas), divididas igualmente entre as 320 agências (250 mil por agência).
- Contratos por conta: 3, 4 ou 5, fixo por conta (média 4, a faixa do enunciado). O tipo de cada
  contrato também é fixo.
- Cada arquivo percorre as contas da agência em rodadas: com 1 milhão de linhas e 250 mil contas,
  toda conta recebe 4 lançamentos no dia, cada um num contrato diferente. Com as 320 agências,
  são 320 milhões de linhas e as 80 milhões de contas aparecem no dia.

Defeitos, de propósito e em proporção conhecida (para a quarentena ter o que mostrar):
campo vazio, valor zero ou negativo, lançamento com data futura, COSIF fora do domínio e
id_transacao repetido. O resumo impresso ao final diz quantas linhas de cada defeito saíram.

O resultado é reproduzível: a mesma semente, o mesmo dia e a mesma agência geram o mesmo arquivo.

Uso:
    python3 scripts/generate_synthetic_data.py --dia 2026-12-07 --agencias 1 --saida /tmp/landing
    python3 scripts/generate_synthetic_data.py --dia 2026-12-07 --agencias 320 --saida /dados/landing

Só biblioteca padrão. Cerca de 157 bytes por linha: 1 milhão de linhas dá ~150 MB; as 320
agências, ~50 GB por dia.
"""

import argparse
import json
import random
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import date, timedelta
from pathlib import Path

CABECALHO = (
    "id_transacao,id_contrato,id_conta,cod_agencia,tipo_contrato,tipo_lancamento,"
    "valor_lancamento,dt_lancamento,dt_processamento,cod_cosif,flag_estorno,id_lote\n"
)
TOTAL_AGENCIAS = 320
TIPOS_CONTRATO = ("CC", "POUP", "CDB", "LCI", "CONSORCIO", "SEGURO")
TIPOS_LANCAMENTO = ("DEBITO", "CREDITO", "TARIFA", "JUROS", "IOF")
# Domínio fictício, no formato de um código COSIF (cod_cosif, descricao, natureza, tipo associado).
DOMINIO_COSIF = (
    ("1.1.1.00.0", "Disponibilidades", "ATIVO", "CC"),
    ("1.2.1.00.0", "Depositos de poupanca", "ATIVO", "POUP"),
    ("1.3.1.00.0", "Titulos de renda fixa", "ATIVO", "CDB"),
    ("1.3.2.00.0", "Letras de credito", "ATIVO", "LCI"),
    ("3.0.1.00.0", "Compensacao de consorcios", "COMPENSACAO", "CONSORCIO"),
    ("7.1.1.00.0", "Rendas de tarifas", "RECEITA", "CC"),
    ("7.1.2.00.0", "Rendas de juros", "RECEITA", "CC"),
    ("7.2.1.00.0", "Rendas de seguros", "RECEITA", "SEGURO"),
)
COSIF_INEXISTENTE = "9.9.9.99.9"
# Fração de linhas com cada defeito (somam ~8%, a mesma ordem de grandeza da amostra do desafio).
DEFEITOS = {
    "campo_vazio": 0.012,
    "valor_nao_positivo": 0.020,
    "data_futura": 0.016,
    "cosif_inexistente": 0.016,
    "id_repetido": 0.016,
}


def agencias() -> list[str]:
    """Os 320 códigos de agência, sempre os mesmos (semente fixa), em ordem."""
    return sorted(f"{n:04d}" for n in random.Random(320).sample(range(1, 10000), TOTAL_AGENCIAS))


def contratos_da_conta(numero: int) -> int:
    """3, 4 ou 5 contratos, fixo por conta (multiplicador ímpar espalha os números vizinhos)."""
    return 3 + (numero * 2654435761 >> 7) % 3


def gerar_agencia(tarefa: tuple) -> dict:
    """Grava o arquivo de uma agência e devolve as contagens. Roda num processo próprio."""
    saida, dia_iso, indice, codigo, linhas, contas, semente = tarefa
    dia = date.fromisoformat(dia_iso)
    sorteio = random.Random(f"{semente}|{dia_iso}|{codigo}")
    # Contas desta agência: as de número ≡ índice (mod 320), em ordem embaralhada.
    contas_da_agencia = list(range(indice, contas, TOTAL_AGENCIAS))
    sorteio.shuffle(contas_da_agencia)
    quantas = len(contas_da_agencia)
    futuro = f"{dia + timedelta(days=2)} 00:00:00"
    lote = f"LOTE-{dia_iso}"
    limites, acumulado = [], 0.0
    for nome, fracao in DEFEITOS.items():
        acumulado += fracao
        limites.append((acumulado, nome))
    contagem = dict.fromkeys(DEFEITOS, 0)
    ids_anteriores: list[str] = []

    pasta = Path(saida) / "fin_contabilidade_saldo_contrato" / f"{dia:%Y/%m/%d}" / codigo
    pasta.mkdir(parents=True, exist_ok=True)
    with (pasta / "lancamentos.csv").open("w", encoding="ascii", newline="") as arquivo:
        arquivo.write(CABECALHO)
        bloco = []
        for i in range(linhas):
            numero = contas_da_agencia[i % quantas]
            rodada = i // quantas
            contrato = rodada % contratos_da_conta(numero)
            conta = f"CTA{numero:09d}"
            tipo = TIPOS_CONTRATO[(numero + contrato) % len(TIPOS_CONTRATO)]
            bits = sorteio.getrandbits(128)
            texto = f"{bits:032x}"
            id_transacao = f"{texto[:8]}-{texto[8:12]}-{texto[12:16]}-{texto[16:20]}-{texto[20:]}"
            valor = f"{sorteio.randint(100, 500000) / 100:.2f}"
            segundos = sorteio.randrange(86400)
            lancamento = f"{dia_iso} {segundos // 3600:02d}:{segundos % 3600 // 60:02d}:{segundos % 60:02d}"
            cosif = DOMINIO_COSIF[sorteio.randrange(len(DOMINIO_COSIF))][0]
            estorno = "true" if sorteio.random() < 0.05 else "false"

            sorte = sorteio.random()
            if sorte < acumulado:
                defeito = next(nome for limite, nome in limites if sorte < limite)
                if defeito == "id_repetido" and not ids_anteriores:
                    defeito = "campo_vazio"
                contagem[defeito] += 1
                if defeito == "campo_vazio":
                    conta_gravada = ""
                elif defeito == "valor_nao_positivo":
                    valor = "0.00" if sorteio.random() < 0.5 else f"-{valor}"
                elif defeito == "data_futura":
                    lancamento = futuro
                elif defeito == "cosif_inexistente":
                    cosif = COSIF_INEXISTENTE
                else:  # mesmo id de uma linha anterior, com outro conteúdo
                    id_transacao = ids_anteriores[sorteio.randrange(len(ids_anteriores))]
            if sorte >= acumulado or defeito != "campo_vazio":
                conta_gravada = conta
            if len(ids_anteriores) < 50000:
                ids_anteriores.append(id_transacao)

            bloco.append(
                f"{id_transacao},{conta}-CTR{contrato},{conta_gravada},{codigo},{tipo},"
                f"{TIPOS_LANCAMENTO[sorteio.randrange(5)]},{valor},{lancamento},{dia_iso},{cosif},{estorno},{lote}\n"
            )
            if len(bloco) == 50000:
                arquivo.write("".join(bloco))
                bloco.clear()
        arquivo.write("".join(bloco))
    return {"agencia": codigo, "linhas": linhas, "contas": min(quantas, linhas), **contagem}


def gravar_dominio(saida: Path) -> None:
    pasta = saida / "cosif_dominio"
    pasta.mkdir(parents=True, exist_ok=True)
    linhas = ["cod_cosif,descricao,natureza,tipo_contrato_associado\n"]
    linhas += [",".join(registro) + "\n" for registro in DOMINIO_COSIF]
    (pasta / "cosif_dominio.csv").write_text("".join(linhas), encoding="ascii")


def gerar(
    saida: Path, dia: str, quantas_agencias: int, linhas: int, contas: int, semente: int, processos: int
) -> dict:
    """Gera o dia para as primeiras ``quantas_agencias`` agências e devolve o resumo."""
    date.fromisoformat(dia)  # falha cedo se o dia não existir
    if not (1 <= quantas_agencias <= TOTAL_AGENCIAS):
        raise ValueError(f"--agencias deve estar entre 1 e {TOTAL_AGENCIAS}.")
    if contas < TOTAL_AGENCIAS or linhas < 1:
        raise ValueError(f"--contas deve ser ao menos {TOTAL_AGENCIAS} e --linhas-por-agencia ao menos 1.")
    gravar_dominio(saida)
    tarefas = [
        (str(saida), dia, indice, codigo, linhas, contas, semente)
        for indice, codigo in enumerate(agencias()[:quantas_agencias])
    ]
    if processos == 1:
        resultados = [gerar_agencia(t) for t in tarefas]
    else:
        with ProcessPoolExecutor(max_workers=processos) as executor:
            resultados = list(executor.map(gerar_agencia, tarefas))
    resumo = {"dia": dia, "agencias": len(resultados)}
    for chave in ("linhas", "contas", *DEFEITOS):
        resumo[chave] = sum(r[chave] for r in resultados)
    return resumo


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Gera lançamentos fictícios no formato do contrato de dados.")
    p.add_argument("--dia", required=True, help="dia de processamento, AAAA-MM-DD")
    p.add_argument("--saida", required=True, type=Path, help="pasta local que espelha o landing")
    p.add_argument("--agencias", type=int, default=1, help=f"quantas agências gerar (1 a {TOTAL_AGENCIAS})")
    p.add_argument("--linhas-por-agencia", type=int, default=1_000_000)
    p.add_argument("--contas", type=int, default=80_000_000, help="universo de contas (320 agências)")
    p.add_argument("--semente", type=int, default=1)
    p.add_argument("--processos", type=int, default=4, help="arquivos gerados ao mesmo tempo")
    a = p.parse_args(argv)
    resumo = gerar(a.saida, a.dia, a.agencias, a.linhas_por_agencia, a.contas, a.semente, a.processos)
    json.dump(resumo, sys.stdout, ensure_ascii=False)
    print()


if __name__ == "__main__":
    main()

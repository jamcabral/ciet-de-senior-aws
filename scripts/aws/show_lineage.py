"""Mostra a linhagem de uma tabela, lida do AWS Glue Data Catalog.

No Glue 6.1 cada job envia ao catálogo, sem código no script, o que leu e o que gravou (eventos
OpenLineage). Este script só consulta: parte da tabela pedida, sobe pelos nós de origem
(tabelas e jobs) até não haver mais nenhum e imprime o caminho, em texto e em Mermaid (para
colar num documento). Nada é gravado na conta.

Uso (com o AWS CLI instalado e um perfil da conta):
    python3 scripts/aws/show_lineage.py gold.saldo_contrato_diario --perfil <perfil>
    python3 scripts/aws/show_lineage.py gold.saldo_conta_diario --perfil <perfil> --mermaid

O número da conta é trocado por <conta> na saída, para ela poder ir a um documento.
"""

import argparse
import json
import re
import subprocess
import sys


def consultar(identificador: str, perfil: str | None, regiao: str) -> dict | None:
    comando = ["aws", "glue", "get-lineage-node", "--identifier", identificador, "--region", regiao]
    if perfil:
        comando += ["--profile", perfil]
    resposta = subprocess.run([*comando, "--output", "json"], capture_output=True, text=True, check=False)
    if resposta.returncode != 0:
        if "EntityNotFound" in resposta.stderr:
            return None
        sys.exit(resposta.stderr.strip())
    return json.loads(resposta.stdout)


def conta_atual(perfil: str | None) -> str:
    comando = ["aws", "sts", "get-caller-identity", "--query", "Account", "--output", "text"]
    if perfil:
        comando += ["--profile", perfil]
    return subprocess.run(comando, capture_output=True, text=True, check=True).stdout.strip()


def percorrer(inicio: dict, perfil: str | None, regiao: str) -> tuple[dict, list[tuple[str, str]]]:
    """Sobe pelos nós de origem. Devolve (nós por id, arestas origem -> destino)."""
    nos, arestas, fila = {inicio["Id"]: inicio}, [], [inicio]
    while fila:
        no = fila.pop(0)
        for origem in no.get("UpstreamNodes", []):
            arestas.append((origem["Id"], no["Id"]))
            if origem["Id"] not in nos:
                detalhe = consultar(origem["Id"], perfil, regiao)
                if detalhe:
                    nos[origem["Id"]] = detalhe
                    fila.append(detalhe)
    return nos, arestas


def rotulo(no: dict) -> str:
    tipo = "job" if no["TypeName"] == "JobLineageNode" else "tabela"
    return f"{tipo}: {no.get('Name', no['Id'])}"


def main() -> None:
    p = argparse.ArgumentParser(description="Linhagem de uma tabela no AWS Glue Data Catalog.")
    p.add_argument("tabela", help="database.tabela, por exemplo gold.saldo_contrato_diario")
    p.add_argument("--perfil", default=None)
    p.add_argument("--regiao", default="sa-east-1")
    p.add_argument("--mermaid", action="store_true", help="imprime só o diagrama Mermaid")
    a = p.parse_args()

    conta = conta_atual(a.perfil)
    database, tabela = a.tabela.split(".", 1)
    arn = f"arn:aws:glue:{a.regiao}:{conta}:table/{database}/{tabela}"
    inicio = consultar(arn, a.perfil, a.regiao)
    if inicio is None:
        sys.exit(f"Sem linhagem registrada para {a.tabela}: o job que a grava já rodou no Glue 6.1?")
    nos, arestas = percorrer(inicio, a.perfil, a.regiao)

    def limpo(texto: str) -> str:
        return texto.replace(conta, "<conta>")

    if not a.mermaid:
        print(f"Linhagem de {a.tabela} ({len(nos)} nós, {len(arestas)} ligações)\n")
        for no in nos.values():
            print(f"- {rotulo(no)}  [{no['EventTimestamp']}]")
            if no.get("Description"):
                print(f"    {limpo(no['Description'])}")
            for forma in no.get("FormsOutput", []):
                if forma["TypeName"] == "DatasetSchema":
                    colunas = [c["name"] for c in json.loads(forma["Content"]).get("columns", [])]
                    print(f"    colunas: {', '.join(colunas)}")
        print("\nDiagrama (Mermaid):\n")
    print("flowchart LR")
    for identificador, no in nos.items():
        forma = ("([", "])") if no["TypeName"] == "JobLineageNode" else ("[(", ")]")
        print(f'  {identificador}{forma[0]}"{re.sub(chr(34), "", rotulo(no))}"{forma[1]}')
    for origem, destino in dict.fromkeys(arestas):
        if origem in nos:
            print(f"  {origem} --> {destino}")


if __name__ == "__main__":
    main()

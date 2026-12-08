"""Contrato de dados do dataset fin_contabilidade_saldo_contrato (seção 2.3 do enunciado)."""

# Colunas do contrato, na ordem do arquivo de origem.
COLUNAS_CONTRATO = (
    "id_transacao",
    "id_contrato",
    "id_conta",
    "cod_agencia",
    "tipo_contrato",
    "tipo_lancamento",
    "valor_lancamento",
    "dt_lancamento",
    "dt_processamento",
    "cod_cosif",
    "flag_estorno",
    "id_lote",
)

# Partição das tabelas: o dia da execução. É DATE em todas as camadas.
COLUNA_PARTICAO = "dt_processamento"

# O texto de dt_processamento exatamente como veio da origem. Na maioria das linhas é igual à
# partição; guarda o original quando a origem manda a data vazia ou fora do formato.
COLUNA_DATA_ORIGEM = "dt_processamento_origem"

# Formato exato da data de processamento (\z = fim do texto; $ aceitaria uma quebra de linha final).
FORMATO_DATA = r"^\d{4}-\d{2}-\d{2}\z"

# Os 12 campos do contrato como texto, do jeito que chegaram.
CAMPOS_ORIGEM = tuple(COLUNA_DATA_ORIGEM if c == COLUNA_PARTICAO else c for c in COLUNAS_CONTRATO)

# Bronze: os 12 campos em texto, sem tipagem, mais a partição e a linhagem.
DDL_BRONZE = ", ".join(
    [f"{c} STRING" for c in CAMPOS_ORIGEM]
    + [f"{COLUNA_PARTICAO} DATE", "_run_id STRING", "_arquivo_origem STRING", "_ingerido_em TIMESTAMP"]
)

# Linha do arquivo que não tem a estrutura do contrato (número de colunas diferente de 12): não
# dá para saber qual valor é de qual campo, então ela é guardada inteira, como texto.
COLUNA_LINHA_BRUTA = "_linha_bruta"
MOTIVO_SEM_ESTRUTURA = "numero_de_colunas_diferente_do_contrato"
DDL_REJEITADOS = (
    f"linha_bruta STRING, primeiro_campo STRING, motivo STRING, {COLUNA_PARTICAO} DATE, "
    "_run_id STRING, _arquivo_origem STRING, _ingerido_em TIMESTAMP"
)

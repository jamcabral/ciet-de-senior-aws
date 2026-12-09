"""Dicionário de dados: descrição de cada tabela e de cada coluna.

As descrições são gravadas no AWS Glue Data Catalog quando a tabela é criada (comentário da
tabela e de cada coluna), para quem consulta o catálogo saber o que é cada dado sem abrir o
código. Uma coluna tem o mesmo significado em todas as tabelas em que aparece; quando não tem,
a chave ``tabela.coluna`` vale mais do que a chave ``coluna``.
"""

CLASSIFICACAO = "Dado contábil regulatório, confidencial."

TABELAS = {
    "bronze.lancamento_raw": (
        "Lançamentos contábeis exatamente como chegaram da origem (12 campos em texto), um dia por "
        "partição. Não é para consumo: é a cópia fiel que permite reprocessar. " + CLASSIFICACAO
    ),
    "bronze.lancamento_rejeitado": (
        "Quarentena da bronze: linhas do arquivo de origem sem a estrutura do contrato (número de "
        "colunas diferente de 12), guardadas inteiras como texto. " + CLASSIFICACAO
    ),
    "silver.lancamento": (
        "Lançamentos contábeis válidos, tipados conforme o contrato de dados "
        "fin_contabilidade_saldo_contrato e sem id_transacao repetido. " + CLASSIFICACAO
    ),
    "silver.lancamento_quarentena": (
        "Quarentena da silver: lançamentos reprovados nas regras de qualidade, com os campos em texto "
        "como chegaram e todos os motivos da reprovação. " + CLASSIFICACAO
    ),
    "silver.dq_metricas": (
        "Métricas de qualidade da silver: linhas avaliadas e reprovadas por dia e por " "regra."
    ),
    "silver.cosif_dominio": (
        "Domínio de referência do plano de contas COSIF usado para validar e classificar " "os lançamentos."
    ),
    "gold.saldo_contrato_diario": (
        "Saldo consolidado por contrato em cada dia fechado: movimento do dia e saldo acumulado. "
        "Consumir apenas dias fechados (controle.fechamento_diario, etapa qualidade_gold). " + CLASSIFICACAO
    ),
    "gold.saldo_conta_diario": (
        "Saldo por conta em cada dia fechado: soma dos contratos da conta. " + CLASSIFICACAO
    ),
    "gold.classificacao_cosif": (
        "Classificação contábil COSIF por tipo de contrato em cada dia: valor bruto, " "líquido e quantidade."
    ),
    "gold.reconciliacao_agencia": (
        "Reconciliação por agência em cada dia: total de créditos, de débitos e a " "diferença."
    ),
    "silver.id_publicado": (
        "Ids de transação já publicados na silver, por dia, divididos em baldes pelo id: é contra "
        "esta tabela que a unicidade global de id_transacao é conferida, sem embaralhar o histórico."
    ),
    "silver.id_candidato": (
        "Tabela de apoio, refeita a cada execução da silver: os ids do dia em processamento, "
        "divididos em baldes como silver.id_publicado, para cruzar as duas balde a balde."
    ),
    "controle.fechamento_diario": (
        "Etapas concluídas por dia (qualidade_bronze, silver, qualidade_silver, gold, qualidade_gold). "
        "O dia está fechado quando a etapa qualidade_gold está concluída."
    ),
}

COLUNAS = {
    # Contrato de dados
    "id_transacao": "Identificador único do lançamento (UUID).",
    "id_contrato": "Identificador do contrato. Dado pessoal pseudonimizado: vinculável a um cliente.",
    "id_conta": "Identificador da conta. Dado pessoal pseudonimizado: vinculável a um cliente.",
    "cod_agencia": "Código da agência do lançamento.",
    "tipo_contrato": "Tipo do contrato: CC, POUP, CDB, LCI, CONSORCIO ou SEGURO.",
    "tipo_lancamento": "Tipo do lançamento: DEBITO, CREDITO, TARIFA, JUROS ou IOF.",
    "valor_lancamento": "Valor do lançamento, sempre positivo; o sinal vem do tipo e do estorno.",
    "dt_lancamento": "Data e hora do lançamento (horário de Brasília).",
    "dt_processamento": "Dia de processamento (data de referência do lote). Partição da tabela.",
    "dt_processamento_origem": "Texto de dt_processamento exatamente como veio da origem.",
    "cod_cosif": "Código da conta no plano COSIF.",
    "flag_estorno": "Indica que o lançamento desfaz um lançamento anterior do mesmo tipo.",
    "id_lote": "Lote de origem do lançamento.",
    # Linhagem técnica
    "_run_id": "Identificador da execução do job que gravou a linha.",
    "_arquivo_origem": "Arquivo de origem de onde a linha foi lida.",
    "_ingerido_em": "Momento em que a linha foi ingerida na bronze.",
    "_processado_em": "Momento em que o job gravou a linha.",
    # Quarentenas e métricas
    "linha_bruta": "Texto original da linha rejeitada, sem nenhuma alteração.",
    "primeiro_campo": (
        "Primeiro campo lido da linha rejeitada (em geral o id_transacao), para " "localizá-la na origem."
    ),
    "motivo": "Motivo da rejeição da linha na bronze.",
    "motivos_rejeicao": "Todas as regras de qualidade que a linha violou.",
    "regra": "Nome da regra de qualidade, ou total_em_quarentena.",
    "linhas_avaliadas": "Quantidade de linhas do dia avaliadas.",
    "linhas_reprovadas": "Quantidade de linhas do dia reprovadas na regra.",
    "pct_reprovadas": "Fração de linhas reprovadas (0 a 1).",
    "linhas_dominio_cosif": "Quantidade de códigos no domínio COSIF usado na avaliação.",
    # Gold
    "dt_referencia": "Dia a que o valor se refere. Partição da tabela.",
    "vl_creditos": "Soma do que aumentou o saldo no dia.",
    "vl_debitos": "Soma do que diminuiu o saldo no dia, em valor positivo.",
    "vl_movimento_dia": "Movimento líquido do dia: créditos menos débitos.",
    "vl_saldo_acumulado": "Saldo acumulado até o dia: saldo do dia fechado anterior mais o movimento do dia.",
    "qt_lancamentos": "Quantidade de lançamentos válidos no dia.",
    "qt_contratos": "Quantidade de contratos da conta.",
    "descricao_cosif": "Descrição da conta COSIF.",
    "natureza": "Natureza da conta COSIF (ATIVO, PASSIVO, RECEITA, DESPESA, COMPENSACAO).",
    "tipo_contrato_associado": "Tipo de contrato que o domínio COSIF associa ao código.",
    "flag_aderente_dominio": (
        "Indica se o tipo de contrato do lançamento é o associado ao código COSIF. " "Informativo."
    ),
    "vl_bruto": "Soma dos valores dos lançamentos, sem sinal.",
    "vl_liquido": "Soma dos valores dos lançamentos, com sinal.",
    "vl_total_creditos": "Total de créditos da agência no dia.",
    "vl_total_debitos": "Total de débitos da agência no dia.",
    "vl_diferenca": "Créditos menos débitos da agência no dia.",
    "qt_estornos": "Quantidade de lançamentos de estorno no dia.",
    # Controle
    "etapa": "Etapa concluída: qualidade_bronze, silver, qualidade_silver, gold ou qualidade_gold.",
    "concluido_em": "Momento em que a etapa foi concluída.",
    "controle.fechamento_diario.dt_referencia": (
        "Dia de processamento a que a etapa se refere. Partição da " "tabela."
    ),
}

# Colunas que identificam um cliente de forma indireta: recebem restrição de acesso por coluna
# na camada de consumo (etiqueta de classificação no Lake Formation).
COLUNAS_PESSOAIS = ("id_conta", "id_contrato")


def chave(tabela: str) -> str:
    """'glue_catalog.silver.lancamento' -> 'silver.lancamento'."""
    return ".".join(tabela.split(".")[-2:])


def descricao_da_coluna(tabela: str, coluna: str) -> str | None:
    return COLUNAS.get(f"{chave(tabela)}.{coluna}", COLUNAS.get(coluna))


def separar_colunas(ddl: str) -> list[str]:
    """Separa 'a STRING, b DECIMAL(18,2), c ARRAY<STRING>' nas vírgulas de fora de parênteses."""
    colunas, nivel, atual = [], 0, ""
    for caractere in ddl:
        nivel += caractere in "(<"
        nivel -= caractere in ")>"
        if caractere == "," and nivel == 0:
            colunas.append(atual.strip())
            atual = ""
        else:
            atual += caractere
    return [c for c in [*colunas, atual.strip()] if c]


def com_descricoes(tabela: str, ddl: str) -> str:
    """O mesmo DDL de colunas, com COMMENT em cada coluna que tem descrição no dicionário."""
    saida = []
    for coluna in separar_colunas(ddl):
        descricao = descricao_da_coluna(tabela, coluna.split()[0])
        saida.append(f"{coluna} COMMENT '{_sql(descricao)}'" if descricao else coluna)
    return ", ".join(saida)


def _sql(texto: str) -> str:
    return texto.replace("\\", "\\\\").replace("'", "\\'")


def descricao_da_tabela(tabela: str) -> str:
    return _sql(TABELAS.get(chave(tabela), ""))

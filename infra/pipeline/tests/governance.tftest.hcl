# Governança (governance.tf), só com "plan" e provedor simulado.
# Rodar: make tf-test

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "111122223333"
    }
  }
  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
}

run "primeira_etapa" {
  command = plan

  # Modo híbrido, com role própria: os jobs seguem por IAM.
  assert {
    condition     = toset(keys(aws_lakeformation_resource.camada)) == toset(["bronze", "silver", "gold", "controle"]) && alltrue([for r in aws_lakeformation_resource.camada : r.hybrid_access_enabled == true]) && aws_iam_role.lake_formation[0].name == "saldo-contrato-hml-lake-formation"
    error_message = "O bucket de cada camada é registrado no Lake Formation em modo híbrido, com a role do pipeline."
  }

  # Cada role de job recebe a permissão de local de dados (criar tabela passa pelo Lake Formation)
  # só nos buckets das camadas em que grava: a sua camada e o controle.
  assert {
    condition     = toset(keys(aws_lakeformation_permissions.local_de_dados)) == toset(["bronze-bronze", "bronze-controle", "silver-silver", "silver-controle", "gold-gold", "gold-controle", "qualidade-controle"]) && alltrue([for p in aws_lakeformation_permissions.local_de_dados : p.permissions == toset(["DATA_LOCATION_ACCESS"])])
    error_message = "Cada role de job recebe a permissão de local de dados só na sua camada e no controle, e só ela."
  }

  assert {
    condition     = aws_lakeformation_lf_tag.etiqueta["camada"].values == toset(["bronze", "silver", "gold", "controle"]) && aws_lakeformation_lf_tag.etiqueta["classificacao"].values == toset(["confidencial", "pessoal"])
    error_message = "Etiquetas de camada e de classificação."
  }

  assert {
    condition     = toset(keys(aws_lakeformation_resource_lf_tags.database)) == toset(["bronze", "silver", "gold", "controle"])
    error_message = "Os quatro databases são etiquetados."
  }

  # Contabilidade: a gold e o controle, e só o que é "confidencial" (não vê as colunas pessoais).
  assert {
    condition = (
      [for e in aws_lakeformation_permissions.leitor_tabelas["contabilidade"].lf_tag_policy[0].expression : e.values if e.key == "camada"] == [toset(["gold", "controle"])] &&
      [for e in aws_lakeformation_permissions.leitor_tabelas["contabilidade"].lf_tag_policy[0].expression : e.values if e.key == "classificacao"] == [toset(["confidencial"])] &&
      aws_lakeformation_permissions.leitor_tabelas["contabilidade"].permissions == toset(["SELECT", "DESCRIBE"])
    )
    error_message = "O perfil de contabilidade lê só a gold e o controle (dias fechados), sem as colunas pessoais, e não altera nada."
  }

  assert {
    condition     = [for e in aws_lakeformation_permissions.leitor_tabelas["auditoria"].lf_tag_policy[0].expression : e.values if e.key == "classificacao"] == [toset(["confidencial", "pessoal"])]
    error_message = "O perfil de auditoria vê também as colunas pessoais."
  }

  # Os perfis de leitura não têm acesso direto ao S3 e levam o limite de permissões.
  assert {
    condition     = alltrue([for perfil in ["contabilidade", "auditoria"] : !anytrue([for a in flatten([for s in data.aws_iam_policy_document.leitor[perfil].statement : s.actions]) : startswith(a, "s3:")])]) && alltrue([for r in aws_iam_role.leitor : r.permissions_boundary == "arn:aws:iam::111122223333:policy/saldo-contrato-hml-limite"])
    error_message = "Perfil de leitura sem acesso direto ao S3 e com o limite de permissões."
  }

  assert {
    condition     = toset(keys(aws_lakeformation_opt_in.leitor_tabelas)) == toset(["contabilidade.gold", "contabilidade.controle", "auditoria.bronze", "auditoria.silver", "auditoria.gold", "auditoria.controle"])
    error_message = "Cada perfil é incluído (opt-in) só nos databases que lê."
  }

  # Antes de as tabelas existirem, nada que dependa delas é criado.
  assert {
    condition     = length(aws_lakeformation_resource_lf_tags.colunas_pessoais) == 0 && length(aws_glue_catalog_table_optimizer.tabela) == 0 && length(aws_iam_role.otimizador) == 0
    error_message = "Etiqueta de coluna e otimizador só entram com tabelas_criadas = true."
  }
}

run "segunda_etapa_com_as_tabelas_criadas" {
  command = plan

  variables {
    tabelas_criadas = true
  }

  assert {
    condition     = aws_lakeformation_resource_lf_tags.colunas_pessoais["gold.saldo_contrato_diario"].table_with_columns[0].column_names == toset(["id_contrato", "id_conta"]) && aws_lakeformation_resource_lf_tags.colunas_pessoais["gold.saldo_conta_diario"].table_with_columns[0].column_names == toset(["id_conta"])
    error_message = "As colunas que identificam o cliente levam a etiqueta 'pessoal'."
  }

  assert {
    condition     = aws_lakeformation_resource_lf_tags.colunas_pessoais["bronze.lancamento_rejeitado"].table_with_columns[0].column_names == toset(["linha_bruta", "primeiro_campo"]) && contains([for s in data.aws_iam_policy_document.otimizador.statement : s.sid], "PedirOAcessoAoLakeFormation")
    error_message = "A linha rejeitada (texto com os identificadores) é pessoal; o otimizador pede o dado ao Lake Formation."
  }

  assert {
    condition     = length(aws_glue_catalog_table_optimizer.tabela) == 31 && length([for k, o in aws_glue_catalog_table_optimizer.tabela : k if o.type == "compaction"]) == 5 && aws_glue_catalog_table_optimizer.tabela["silver.lancamento.retention"].configuration[0].retention_configuration[0].iceberg_configuration[0].snapshot_retention_period_in_days == 7
    error_message = "As 13 tabelas com expiração de snapshots e remoção de órfãos, 5 com compactação; snapshots guardados por 7 dias."
  }
}

run "desligado_nao_cria_nada_de_governanca" {
  command = plan

  variables {
    habilitar_lake_formation = false
    tabelas_criadas          = true
  }

  assert {
    condition     = length(aws_lakeformation_resource.camada) == 0 && length(aws_lakeformation_lf_tag.etiqueta) == 0 && length(aws_iam_role.leitor) == 0 && length(aws_lakeformation_permissions.local_de_dados) == 0 && length(aws_glue_catalog_table_optimizer.tabela) == 0
    error_message = "Com o interruptor desligado, o pipeline fica só com IAM, como antes."
  }
}

# Produção: o plano gerado com os valores de envs/prd/terraform.tfvars (lidos pelo make tf-test).
# Provedor AWS simulado: nenhum acesso à conta, nenhuma credencial.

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

run "producao" {
  command = plan

  assert {
    condition     = alltrue([for j in aws_glue_job.job : j.execution_class == "STANDARD"])
    error_message = "Em prd os jobs são STANDARD: a janela de fechamento não admite espera por capacidade."
  }

  assert {
    condition = [for r in aws_s3_bucket_lifecycle_configuration.dados.rule : r.id] == [
      "landing-5-anos-quente-10-frio", "warehouse-intelligent-tiering",
    ]
    error_message = "Em prd o warehouse não expira: só Intelligent-Tiering."
  }

  assert {
    condition     = one([for r in aws_s3_bucket_lifecycle_configuration.dados.rule : r.expiration[0].expired_object_delete_marker if r.id == "warehouse-intelligent-tiering"]) == true
    error_message = "Em prd a regra do warehouse só remove marcadores de exclusão órfãos (deixados pelos deletes do Iceberg)."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.sem_fechamento.actions_enabled == false
    error_message = "Sem execução agendada, o alarme de fechamento não notifica."
  }

  assert {
    condition     = aws_glue_job.job["silver"].worker_type == "G.2X" && aws_glue_job.job["silver"].number_of_workers == 20
    error_message = "Em prd a silver usa o dimensionamento de produção."
  }

  # O job de qualidade monta o nome das regras como <prefixo>-<camada>.
  assert {
    condition     = aws_iam_role.qualidade.name == "saldo-contrato-prd-qualidade" && [for c in ["bronze", "silver", "gold"] : aws_glue_data_quality_ruleset.camada[c].name] == ["saldo-contrato-prd-bronze", "saldo-contrato-prd-silver", "saldo-contrato-prd-gold"]
    error_message = "Nomes da role de qualidade e dos conjuntos de regras das três camadas."
  }

  # As regras registradas no Glue Data Quality são os arquivos do pacote, sem cópia.
  assert {
    condition     = alltrue([for c in ["bronze", "silver", "gold"] : aws_glue_data_quality_ruleset.camada[c].ruleset == file("../../src/saldo_contrato/rules/${c}.dqdl")])
    error_message = "Os conjuntos de regras têm de ser os arquivos .dqdl do pacote."
  }

  assert {
    condition     = aws_glue_job.job["qualidade"].max_retries == 0 && aws_glue_job.job["qualidade"].timeout == 12 && aws_glue_job.job["qualidade"].default_arguments["--prefixo_regras"] == "saldo-contrato-prd"
    error_message = "O job de qualidade não repete, cabe na janela e recebe o prefixo das regras."
  }

  # A janela de 4 horas: os limites dos seis passos (três camadas e três avaliações) cabem nela.
  assert {
    condition     = sum([for c in ["bronze", "silver", "gold"] : aws_glue_job.job[c].timeout]) + 3 * aws_glue_job.job["qualidade"].timeout <= 240
    error_message = "A soma dos limites dos jobs não cabe na janela de 4 horas."
  }

  # Orquestração na AWS: máquina de estados sem agendamento, com role própria e limitada.
  assert {
    condition     = aws_sfn_state_machine.fechamento.name == "saldo-contrato-prd-fechamento-diario" && aws_iam_role.orquestracao.permissions_boundary == "arn:aws:iam::111122223333:policy/saldo-contrato-prd-limite"
    error_message = "Máquina de estados do fechamento e a role dela."
  }

  assert {
    condition     = jsondecode(aws_sfn_state_machine.fechamento.definition).StartAt == "bronze" && jsondecode(aws_sfn_state_machine.fechamento.definition).States["silver"].Parameters.JobName == "saldo-contrato-prd-silver"
    error_message = "A definição da máquina de estados tem de ser JSON válido, com os nomes dos jobs do ambiente."
  }

  # O portão de cada camada é o job de qualidade; a máquina de estados não chama o Glue Data
  # Quality diretamente, e a role dela só roda jobs.
  assert {
    condition = (
      jsondecode(aws_sfn_state_machine.fechamento.definition).States["qualidade da silver"].Parameters.JobName == "saldo-contrato-prd-qualidade" &&
      jsondecode(aws_sfn_state_machine.fechamento.definition).States["qualidade da silver"].Parameters.Arguments["--camada"] == "silver" &&
      jsondecode(aws_sfn_state_machine.fechamento.definition).States["qualidade da gold"].Next == "dia fechado" &&
      !strcontains(aws_sfn_state_machine.fechamento.definition, "DataQuality") &&
      [for s in data.aws_iam_policy_document.orquestracao.statement : s.sid] == ["RodarOsJobsDoPipeline"]
    )
    error_message = "O portão de qualidade na máquina de estados é o job de qualidade, e a role dela só roda jobs."
  }

  assert {
    condition     = aws_iam_role.job["gold"].permissions_boundary == "arn:aws:iam::111122223333:policy/saldo-contrato-prd-limite"
    error_message = "Toda role do pipeline leva o limite de permissões criado pela base da conta."
  }
}

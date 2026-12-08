# Valores que o módulo recusa. Provedor AWS simulado.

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

run "ambiente_fora_da_lista_e_recusado" {
  command = plan

  variables {
    ambiente = "dev"
  }

  expect_failures = [var.ambiente]
}

run "glue_anterior_ao_6_1_e_recusado" {
  command = plan

  variables {
    ambiente     = "hml"
    glue_version = "6.0"
  }

  expect_failures = [var.glue_version]
}

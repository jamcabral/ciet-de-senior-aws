# Testes do freio de gasto, só com "plan" e provedor simulado: sem conta e sem chamada à AWS.
# Rodar: make tf-test

mock_provider "aws" {}

variables {
  conta_gerenciamento_id = "111122223333"
  contas                 = { hml = "444455556666", prd = "777788889999" }
  orcamento_mensal_usd   = 10
  email                  = "alguem@example.com"
}

run "um_orcamento_mensal_por_conta" {
  command = plan

  assert {
    condition     = { for nome, o in aws_budgets_budget.conta : nome => o.name } == { hml = "saldo-contrato-hml-freio", prd = "saldo-contrato-prd-freio" }
    error_message = "Um orçamento por conta."
  }

  assert {
    condition     = alltrue([for o in aws_budgets_budget.conta : o.limit_amount == "10" && o.limit_unit == "USD" && o.time_unit == "MONTHLY"])
    error_message = "O limite é mensal, em dólares."
  }

  assert {
    condition     = one(aws_budgets_budget.conta["hml"].cost_filter).values == tolist(["444455556666"])
    error_message = "Cada orçamento mede só o gasto da própria conta."
  }
}

run "o_freio_e_automatico_e_so_alcanca_a_conta_do_orcamento" {
  command = plan

  assert {
    condition = alltrue([
      for a in aws_budgets_budget_action.freio :
      a.action_type == "APPLY_SCP_POLICY" && a.approval_model == "AUTOMATIC" && a.notification_type == "ACTUAL"
    ])
    error_message = "A ação aplica uma SCP, sem aprovação, sobre o gasto real."
  }

  assert {
    condition     = aws_budgets_budget_action.freio["prd"].action_threshold[0].action_threshold_value == 100
    error_message = "O freio dispara ao atingir 100% do limite."
  }

  assert {
    condition     = aws_budgets_budget_action.freio["hml"].definition[0].scp_action_definition[0].target_ids == toset(["444455556666"])
    error_message = "O freio de hml alcança só a conta de hml."
  }
}

run "a_politica_nega_iniciar_gasto_e_deixa_ler_e_destruir" {
  command = plan

  assert {
    condition     = jsondecode(aws_organizations_policy.freio.content).Statement[0].Effect == "Deny"
    error_message = "A SCP só nega."
  }

  assert {
    condition = alltrue([
      for acao in ["glue:StartJobRun", "glue:StartDataQualityRulesetEvaluationRun", "states:StartExecution"] :
      contains(jsondecode(aws_organizations_policy.freio.content).Statement[0].Action, acao)
    ])
    error_message = "O freio tem de negar as execuções do pipeline."
  }

  assert {
    condition = alltrue([
      for acao in jsondecode(aws_organizations_policy.freio.content).Statement[0].Action :
      length(regexall(":(Get|List|Describe|Delete|Stop|Terminate)", acao)) == 0
    ])
    error_message = "Ler, parar e apagar continuam permitidos com o freio aplicado."
  }

  assert {
    condition     = length(aws_organizations_policy.freio.content) < 5120
    error_message = "Uma SCP tem no máximo 5.120 caracteres."
  }
}

run "mais_de_duas_contas_passa_a_ter_custo" {
  command = plan

  variables {
    contas = { a = "444455556666", b = "777788889999", c = "000011112222" }
  }

  expect_failures = [var.contas]
}

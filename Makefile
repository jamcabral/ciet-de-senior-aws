# Todos os contêineres do projeto ficam no grupo ciet-aws-de-senior (docker-compose.yml, na raiz).
# -T: sem terminal, para funcionar também no CI e com a saída redirecionada.
COMPOSE := docker compose
# Pasta das tabelas Iceberg dentro do contêiner. Para um ambiente descartável: make smoke WAREHOUSE=/tmp/wh
WAREHOUSE ?= /workspace/.warehouse
RODAR  := $(COMPOSE) run --rm -T -e SALDO_WAREHOUSE=$(WAREHOUSE) glue

DADOS  := data-engineer-senior-aws/desafio_tecnico_candidato/dados
ORIGEM ?= $(DADOS)/fin_contabilidade_saldo_contrato.csv
DIAS   := 2026-08-20 2026-08-21 2026-08-22
# Dia a processar: make bronze DIA=2026-08-20
DIA    ?=

.DEFAULT_GOAL := build
COSIF  ?= $(DADOS)/cosif_dominio.csv
.PHONY: build smoke test lint shell clean bronze bronze-todos silver silver-todos gold gold-todos qualidade dia demo sql quarentena tf-fmt tf-validate tf-test dag-test segredos checkov seguranca verificar airflow-local airflow-local-senha airflow-local-parar ambiente ambiente-plano

bronze: ## Ingestão de um dia na bronze: make bronze DIA=2026-08-20
	@$(RODAR) python jobs/bronze_job.py --dt_processamento "$(DIA)" --caminho_origem $(ORIGEM)

bronze-todos: ## Ingestão dos três dias da amostra
	@for dia in $(DIAS); do $(MAKE) --no-print-directory bronze DIA=$$dia || exit 1; done

silver: ## Qualidade e tipagem de um dia: make silver DIA=2026-08-20 [LIMITE=0.01 demonstra o bloqueio]
	@$(RODAR) python jobs/silver_job.py --dt_processamento "$(DIA)" --caminho_cosif $(COSIF) \
	  $(if $(LIMITE),--limite_quarentena $(LIMITE))

silver-todos: ## Silver dos três dias da amostra, em ordem
	@for dia in $(DIAS); do $(MAKE) --no-print-directory silver DIA=$$dia || exit 1; done

qualidade: ## Reavalia à mão o portão de uma camada, sem regravá-la: make qualidade CAMADA=silver DIA=2026-08-20
	@$(RODAR) python jobs/quality_job.py --dt_processamento "$(DIA)" --camada "$(CAMADA)"

gold: ## Saldos, classificação e reconciliação de um dia (aprovada no portão, o dia fecha): make gold DIA=2026-08-20
	@$(RODAR) python jobs/gold_job.py --dt_processamento "$(DIA)"

gold-todos: ## Gold dos três dias da amostra, em ordem
	@for dia in $(DIAS); do $(MAKE) --no-print-directory gold DIA=$$dia || exit 1; done

dia: ## Um dia completo (cada job termina no portão de qualidade da sua camada): make dia DIA=2026-08-21
	@$(MAKE) --no-print-directory bronze DIA=$(DIA) && \
	  $(MAKE) --no-print-directory silver DIA=$(DIA) && \
	  $(MAKE) --no-print-directory gold DIA=$(DIA)

demo: ## Pipeline completo dos três dias, um dia de cada vez (bronze, silver e gold, cada uma com o seu portão)
	@for dia in $(DIAS); do $(MAKE) --no-print-directory dia DIA=$$dia || exit 1; done

quarentena: ## Resumo da quarentena por dia e motivo
	@$(RODAR) python scripts/sql.py "SELECT dt_processamento, motivo, count(*) AS linhas FROM glue_catalog.silver.lancamento_quarentena LATERAL VIEW explode(motivos_rejeicao) m AS motivo GROUP BY 1, 2 ORDER BY 1, 3 DESC"

sql: ## Consulta as tabelas: make sql Q="SELECT ..."
	@$(RODAR) python scripts/sql.py "$(Q)"


build: ## Constrói a imagem (Spark 4.1.3 + Iceberg 1.11.0, como no Glue 6.1)
	$(COMPOSE) build glue

smoke: ## Cria uma tabela Iceberg V3 e confere o format-version
	$(RODAR) python scripts/smoke.py

test: ## Testes automatizados
	$(RODAR) pytest

lint: ## Checagem estática
	$(RODAR) ruff check .

shell: ## Terminal dentro do contêiner
	$(COMPOSE) run --rm -e SALDO_WAREHOUSE=$(WAREHOUSE) glue bash

clean: ## Apaga o warehouse (o padrão ou o informado em WAREHOUSE)
	@case "$(WAREHOUSE)" in \
	  *..*) echo "clean recusa caminho com '..': '$(WAREHOUSE)'"; exit 1 ;; \
	  /workspace/.warehouse*) $(RODAR) rm -rf "$(WAREHOUSE)" ;; \
	  *) echo "clean só apaga pastas /workspace/.warehouse*; recebido: '$(WAREHOUSE)'"; exit 1 ;; \
	esac

TERRAFORM       := $(COMPOSE) run --rm -T -w /workspace/infra/pipeline terraform
TERRAFORM_BASE  := $(COMPOSE) run --rm -T -w /workspace/infra/bootstrap terraform
TERRAFORM_FREIO := $(COMPOSE) run --rm -T -w /workspace/infra/cost-guardrail terraform

tf-fmt: ## Formata o Terraform
	$(TERRAFORM) fmt -recursive ..

tf-validate: ## Valida o Terraform sem credenciais nem acesso à conta
	$(TERRAFORM) init -backend=false -input=false
	$(TERRAFORM) validate
	$(TERRAFORM_BASE) init -backend=false -input=false
	$(TERRAFORM_BASE) validate
	$(TERRAFORM_FREIO) init -backend=false -input=false
	$(TERRAFORM_FREIO) validate

tf-test: ## Testes do Terraform (só plano, sem conta AWS): diferenças entre hml e prd, permissões da role de deploy
	$(TERRAFORM) init -backend=false -input=false
	$(TERRAFORM) test -filter=tests/hml.tftest.hcl -var-file=envs/hml/terraform.tfvars
	$(TERRAFORM) test -filter=tests/prd.tftest.hcl -var-file=envs/prd/terraform.tfvars
	$(TERRAFORM) test -filter=tests/validations.tftest.hcl
	$(TERRAFORM) test -filter=tests/security_monitoring.tftest.hcl -var-file=envs/hml/terraform.tfvars
	$(TERRAFORM) test -filter=tests/governance.tftest.hcl -var-file=envs/hml/terraform.tfvars
	$(TERRAFORM_BASE) init -backend=false -input=false
	$(TERRAFORM_BASE) test
	$(TERRAFORM_FREIO) init -backend=false -input=false
	$(TERRAFORM_FREIO) test

dag-test: ## Valida a DAG na imagem oficial do Airflow (sem ambiente MWAA)
	$(COMPOSE) run --rm -T dag-test

# Análise estática de segurança, com as mesmas imagens e a mesma configuração do CI (ci.yml).
segredos: ## Procura credencial exposta em todo o histórico do git (gitleaks)
	docker run --rm -v "$(CURDIR)":/repo \
	  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/repo \
	  zricethezav/gitleaks:v8.24.0 git /repo --redact --no-banner

checkov: ## Procura configuração insegura no Terraform (Checkov, exceções em .checkov.yaml)
	docker run --rm -v "$(CURDIR)":/src bridgecrew/checkov:3.4.14 --config-file /src/.checkov.yaml -d /src/infra

seguranca: segredos checkov ## Os dois verificadores de segurança do CI

verificar: ## Tudo o que o CI roda, na mesma ordem: rodar antes de cada push
	$(MAKE) --no-print-directory lint
	$(MAKE) --no-print-directory test WAREHOUSE=/tmp/wh
	docker run --rm -v "$(CURDIR)":/workspace -w /workspace/infra hashicorp/terraform:1.11 fmt -check -recursive
	$(MAKE) --no-print-directory tf-validate
	$(MAKE) --no-print-directory tf-test
	$(MAKE) --no-print-directory dag-test
	$(MAKE) --no-print-directory seguranca

# Só monta ~/.aws se existir (o Docker criaria a pasta se ela não existisse).
PASTA_AWS := $(if $(wildcard $(HOME)/.aws),$(HOME)/.aws,)

# Um comando para a conta inteira: a base (infra/bootstrap) e o pipeline (infra/pipeline), com o
# login da AWS da máquina. O script descobre a conta, o repositório e o que já existe nela.
# PIPELINE=local (padrão) aplica o pipeline daqui; PIPELINE=esteira deixa para o GitHub Actions.
AMBIENTE_ARGS = --ambiente "$(AMBIENTE)" --perfil "$(PERFIL)" --email "$(EMAIL)" --pipeline "$(or $(PIPELINE),local)" $(if $(ORCAMENTO),--orcamento "$(ORCAMENTO)")

ambiente-plano: ## Mostra o que seria criado na conta, sem alterar nada: make ambiente-plano AMBIENTE=hml PERFIL=<perfil> EMAIL=<e-mail>
	@scripts/aws/setup_environment.sh plano $(AMBIENTE_ARGS)

ambiente: ## Cria ou atualiza o ambiente inteiro na conta: make ambiente AMBIENTE=hml PERFIL=<perfil> EMAIL=<e-mail> [PIPELINE=esteira]
	@scripts/aws/setup_environment.sh aplicar $(AMBIENTE_ARGS)

airflow-local: ## Airflow local com a DAG do MWAA: make airflow-local AMBIENTE=hml PERFIL=<perfil da AWS> [PORTA=8089]
	AMBIENTE=$(or $(AMBIENTE),hml) PERFIL=$(or $(PERFIL),default) PORTA=$(or $(PORTA),8089) $(if $(PASTA_AWS),PASTA_AWS=$(PASTA_AWS)) $(COMPOSE) up -d airflow
	@echo "Interface em http://localhost:$(or $(PORTA),8089) (usuário admin; a senha aparece em: make airflow-local-senha)"

airflow-local-senha: ## Mostra a senha do usuário admin do Airflow local
	@$(COMPOSE) exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated; echo

airflow-local-parar: ## Derruba o Airflow local
	$(COMPOSE) down -v

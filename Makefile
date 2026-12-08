IMAGEM := saldo-contrato:local
# Pasta das tabelas Iceberg dentro do contêiner. Para um ambiente descartável: make smoke WAREHOUSE=/tmp/wh
WAREHOUSE ?= /workspace/.warehouse
RODAR  := docker run --rm -v "$(CURDIR)":/workspace -w /workspace -e SALDO_WAREHOUSE=$(WAREHOUSE) $(IMAGEM)

DADOS  := data-engineer-senior-aws/desafio_tecnico_candidato/dados
ORIGEM ?= $(DADOS)/fin_contabilidade_saldo_contrato.csv
DIAS   := 2026-08-20 2026-08-21 2026-08-22
# Dia a processar: make bronze DIA=2026-08-20
DIA    ?=

.DEFAULT_GOAL := build
COSIF  ?= $(DADOS)/cosif_dominio.csv
.PHONY: build smoke test lint shell clean bronze bronze-todos silver silver-todos gold gold-todos qualidade dia demo sql quarentena tf-fmt tf-validate tf-test dag-test airflow-local airflow-local-senha airflow-local-parar

bronze: ## Ingestão de um dia na bronze: make bronze DIA=2026-08-20
	@$(RODAR) python jobs/bronze_job.py --dt_processamento "$(DIA)" --caminho_origem $(ORIGEM)

bronze-todos: ## Ingestão dos três dias da amostra
	@for dia in $(DIAS); do $(MAKE) --no-print-directory bronze DIA=$$dia || exit 1; done

silver: ## Qualidade e tipagem de um dia: make silver DIA=2026-08-20 [LIMITE=0.01 demonstra o bloqueio]
	@$(RODAR) python jobs/silver_job.py --dt_processamento "$(DIA)" --caminho_cosif $(COSIF) \
	  $(if $(LIMITE),--limite_quarentena $(LIMITE))

silver-todos: ## Silver dos três dias da amostra, em ordem (cada dia: avalia a bronze e roda a silver)
	@for dia in $(DIAS); do \
	  $(MAKE) --no-print-directory qualidade CAMADA=bronze DIA=$$dia && \
	  $(MAKE) --no-print-directory silver DIA=$$dia || exit 1; \
	done

qualidade: ## Portão de qualidade de uma camada (regras DQDL): make qualidade CAMADA=silver DIA=2026-08-20
	@$(RODAR) python jobs/quality_job.py --dt_processamento "$(DIA)" --camada "$(CAMADA)"

gold: ## Saldos, classificação e reconciliação de um dia (o dia fecha na avaliação da gold): make gold DIA=2026-08-20
	@$(RODAR) python jobs/gold_job.py --dt_processamento "$(DIA)"

gold-todos: ## Gold dos três dias da amostra, em ordem (cada dia: avalia a silver, roda a gold e avalia a gold)
	@for dia in $(DIAS); do \
	  $(MAKE) --no-print-directory qualidade CAMADA=silver DIA=$$dia && \
	  $(MAKE) --no-print-directory gold DIA=$$dia && \
	  $(MAKE) --no-print-directory qualidade CAMADA=gold DIA=$$dia || exit 1; \
	done

dia: ## Um dia completo, com os portões de qualidade: make dia DIA=2026-08-21
	@$(MAKE) --no-print-directory bronze DIA=$(DIA) && \
	  $(MAKE) --no-print-directory qualidade CAMADA=bronze DIA=$(DIA) && \
	  $(MAKE) --no-print-directory silver DIA=$(DIA) && \
	  $(MAKE) --no-print-directory qualidade CAMADA=silver DIA=$(DIA) && \
	  $(MAKE) --no-print-directory gold DIA=$(DIA) && \
	  $(MAKE) --no-print-directory qualidade CAMADA=gold DIA=$(DIA)

demo: ## Pipeline completo dos três dias, um dia de cada vez, com o portão de qualidade depois de cada camada
	@for dia in $(DIAS); do $(MAKE) --no-print-directory dia DIA=$$dia || exit 1; done

quarentena: ## Resumo da quarentena por dia e motivo
	@$(RODAR) python scripts/sql.py "SELECT dt_processamento, motivo, count(*) AS linhas FROM glue_catalog.silver.lancamento_quarentena LATERAL VIEW explode(motivos_rejeicao) m AS motivo GROUP BY 1, 2 ORDER BY 1, 3 DESC"

sql: ## Consulta as tabelas: make sql Q="SELECT ..."
	@$(RODAR) python scripts/sql.py "$(Q)"


build: ## Constrói a imagem (Spark 4.1.3 + Iceberg 1.11.0, como no Glue 6.1)
	docker build -t $(IMAGEM) -f docker/Dockerfile docker

smoke: ## Cria uma tabela Iceberg V3 e confere o format-version
	$(RODAR) python scripts/smoke.py

test: ## Testes automatizados
	$(RODAR) pytest

lint: ## Checagem estática
	$(RODAR) ruff check .

shell: ## Terminal dentro do contêiner
	docker run --rm -it -v "$(CURDIR)":/workspace -w /workspace -e SALDO_WAREHOUSE=$(WAREHOUSE) $(IMAGEM) bash

clean: ## Apaga o warehouse (o padrão ou o informado em WAREHOUSE)
	@case "$(WAREHOUSE)" in \
	  *..*) echo "clean recusa caminho com '..': '$(WAREHOUSE)'"; exit 1 ;; \
	  /workspace/.warehouse*) $(RODAR) rm -rf "$(WAREHOUSE)" ;; \
	  *) echo "clean só apaga pastas /workspace/.warehouse*; recebido: '$(WAREHOUSE)'"; exit 1 ;; \
	esac

# A versão mais recente do Airflow disponível no Amazon MWAA (3.3.1, Python 3.12).
IMAGEM_AIRFLOW := apache/airflow:3.3.1-python3.12

TERRAFORM := docker run --rm -v "$(CURDIR)":/workspace -w /workspace/infra/pipeline hashicorp/terraform:1.11

TERRAFORM_BASE := docker run --rm -v "$(CURDIR)":/workspace -w /workspace/infra/bootstrap hashicorp/terraform:1.11
TERRAFORM_FREIO := docker run --rm -v "$(CURDIR)":/workspace -w /workspace/infra/cost-guardrail hashicorp/terraform:1.11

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
	docker run --rm -v "$(CURDIR)":/repo -w /repo -e AIRFLOW__CORE__LOAD_EXAMPLES=False -e SALDO_AMBIENTE_AWS=dev -e SALDO_AGENDAMENTO="0 22 * * *" \
	  --entrypoint python $(IMAGEM_AIRFLOW) scripts/validate_dag.py

COMPOSE_AIRFLOW := docker compose -f docker/airflow/docker-compose.yml
# Só monta ~/.aws se existir (o Docker criaria a pasta se ela não existisse).
PASTA_AWS := $(if $(wildcard $(HOME)/.aws),$(HOME)/.aws,)

airflow-local: ## Airflow local com a DAG do MWAA: make airflow-local AMBIENTE=hml PERFIL=<perfil da AWS> [PORTA=8081]
	AMBIENTE=$(or $(AMBIENTE),hml) PERFIL=$(or $(PERFIL),default) PORTA=$(or $(PORTA),8080) $(if $(PASTA_AWS),PASTA_AWS=$(PASTA_AWS)) $(COMPOSE_AIRFLOW) up -d
	@echo "Interface em http://localhost:$(or $(PORTA),8080) (usuário admin; a senha aparece em: make airflow-local-senha)"

airflow-local-senha: ## Mostra a senha do usuário admin do Airflow local
	@$(COMPOSE_AIRFLOW) exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated; echo

airflow-local-parar: ## Derruba o Airflow local
	$(COMPOSE_AIRFLOW) down -v

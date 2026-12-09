# Documentação por serviço da AWS

Um arquivo por serviço usado no pipeline de saldo consolidado por contrato. Cada arquivo tem a mesma estrutura: responsabilidade no projeto, o que está configurado (com o arquivo do código), como ver e operar, situação (o que rodou de verdade e o que só está escrito) e o que o serviço oferece e não usamos.

Contexto comum a todos:

- Duas contas AWS, uma por ambiente (`hml` e `prd`), em `sa-east-1`. Os recursos levam o prefixo `saldo-contrato-<ambiente>`.
- Toda a infraestrutura é Terraform: `infra/pipeline` (aplicado pela esteira), `infra/bootstrap` (uma vez por conta, à mão) e `infra/cost-guardrail` (conta de gerenciamento, não aplicado).
- Homologação rodou o pipeline com dados fictícios (até 32 milhões de linhas num dia, quando as camadas eram pastas de um bucket único; e dois dias de 200 mil linhas depois da troca para um bucket por camada). Produção é implantada pela mesma esteira, a partir da `main`, e nenhum job rodou lá.
- Nos comandos, `<ambiente>` é `hml` ou `prd`, `<conta>` é o ID da conta e `<perfil>` é o perfil da AWS CLI com acesso a ela.

| Serviço | Responsabilidade neste projeto | Arquivo |
|---|---|---|
| Amazon S3 | Guarda, com um bucket por camada, o arquivo de origem (landing) e as tabelas Iceberg (bronze, silver, gold e controle); mais o código dos jobs e o estado do Terraform | [s3.md](s3.md) |
| AWS Glue (jobs) | Executa os três jobs PySpark do dia (bronze, silver, gold) e o job de reavaliação de qualidade | [glue-jobs.md](glue-jobs.md) |
| AWS Glue Data Catalog | Registra databases e tabelas Iceberg V3, com descrições, linhagem, estatísticas de coluna e manutenção das tabelas | [glue-data-catalog.md](glue-data-catalog.md) |
| AWS Glue Data Quality | Avalia o dia gravado em cada camada com regras DQDL; é o portão que libera a camada seguinte e fecha o dia | [glue-data-quality.md](glue-data-quality.md) |
| AWS Lake Formation | Governa o acesso de quem consome o dado, por etiquetas, em modo híbrido | [lake-formation.md](lake-formation.md) |
| AWS Step Functions | Dispara os três jobs em sequência para fechar um dia, dentro da conta, sem agendamento | [step-functions.md](step-functions.md) |
| Apache Airflow e Amazon MWAA | Mesma sequência numa DAG; roda num Airflow local, o ambiente MWAA não é provisionado | [airflow-mwaa.md](airflow-mwaa.md) |
| Amazon CloudWatch | Logs dos jobs, métricas extraídas do log, alarmes e painel do fechamento | [cloudwatch.md](cloudwatch.md) |
| Amazon EventBridge e Amazon SNS | Transformam falha de job, regra reprovada e fechamento sem sucesso em aviso por e-mail | [eventbridge-sns.md](eventbridge-sns.md) |
| AWS IAM, OIDC e AWS KMS | Uma role por job, limite de permissões, role de deploy assumida pelo GitHub sem chave (cinco políticas gerenciadas), chave de criptografia do domínio | [iam-oidc-kms.md](iam-oidc-kms.md) |
| AWS Budgets e AWS Organizations | Uma conta por ambiente, alerta de orçamento por conta e freio de gasto (escrito, não aplicado) | [budgets-organizations.md](budgets-organizations.md) |
| Consumo: Glue (notebook), Amazon Redshift, Amazon Athena | Como o dado fechado é lido: Redshift Serverless (criado e exercitado em homologação), notebook Spark (escrito, nunca executado) e por que o Athena não é usado | [consumo-redshift-athena.md](consumo-redshift-athena.md) |
| GitHub Actions e Terraform (CI/CD) | Testa o código (333 testes, Terraform, DAG, gitleaks e Checkov) e implanta a infraestrutura, uma branch por ambiente; o AWS CloudFormation não é usado | [cicd-github-actions-terraform.md](cicd-github-actions-terraform.md) |

Serviços que estão no Terraform e desligados por variável, por custo (Amazon Macie, trilha de eventos de dados do AWS CloudTrail, Amazon GuardDuty): ver `infra/pipeline/security.tf` e a seção de segurança de [`../architecture.md`](../architecture.md). Não têm arquivo próprio porque nunca foram ligados.

Documentos relacionados: [`../architecture.md`](../architecture.md), [`../observability.md`](../observability.md), [`../runbook.md`](../runbook.md), [`../quarantine.md`](../quarantine.md).

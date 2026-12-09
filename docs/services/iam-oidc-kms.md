# AWS IAM, OIDC do GitHub e AWS KMS

## Responsabilidade neste projeto

O IAM define quem pode o quê. Há uma role por job, cada uma só com as camadas que lê e escreve; nenhum job apaga tabela. As demais roles são de serviço (avaliação de qualidade, orquestração, Lake Formation, estatísticas, otimizador) ou de leitura governada.

A esteira entra em cada conta por OIDC: o GitHub Actions troca um token assinado por credenciais temporárias da role de deploy. Não existe chave de acesso guardada no GitHub nem no repositório. Toda role que a esteira cria leva um limite de permissões (*permissions boundary*) definido na base da conta; sem ele, a esteira poderia criar uma role com mais poder que o dela e assumi-la.

O KMS fornece a chave do domínio, que cifra dados, artefatos, logs e o tópico de alertas.

## O que está configurado

### Roles do pipeline (`infra/pipeline`)

Todas levam o limite `saldo-contrato-<ambiente>-limite` e só podem ser assumidas pelo serviço indicado, nesta conta (`aws:SourceAccount`).

| Role | Onde está no código | Quem assume | O que pode |
|---|---|---|---|
| `saldo-contrato-<ambiente>-bronze-job` | `iam.tf` | Glue | Lê `landing/fin_contabilidade_saldo_contrato/`; escreve em `bronze` e `controle` |
| `...-silver-job` | `iam.tf` | Glue | Lê `landing/cosif_dominio/` e `bronze`; escreve em `silver` e `controle` |
| `...-gold-job` | `iam.tf` | Glue | Lê `silver`; escreve em `gold` e `controle` |
| `...-qualidade-job` | `iam.tf` | Glue | Lê as três camadas; escreve só em `controle`. É a única que pede avaliação ao Glue Data Quality e entrega a ele a role de avaliação (`iam:PassRole` restrito) |
| `...-consumo-job` | `iam.tf` | Glue (sessão do notebook) | Só lê `silver`, `gold` e `controle`; grava o log da sessão |
| `...-qualidade` | `observability.tf` | Glue Data Quality | Lê as regras e as três camadas, publica o resultado. Não grava em tabela |
| `...-orquestracao` | `orchestration.tf` | Step Functions | Rodar, consultar e parar os jobs do pipeline |
| `...-lake-formation` | `governance.tf` | Lake Formation | Acesso ao `warehouse/` e à chave, para o local registrado |
| `...-leitor-contabilidade`, `...-leitor-auditoria` | `governance.tf` | Identidades da própria conta | Ler o catálogo e pedir o dado ao Lake Formation; sem acesso direto ao S3 |
| `...-estatisticas` | `governance.tf` | Glue | Ler `silver` e `gold` e gravar as estatísticas de coluna |
| `...-otimizador` | `governance.tf` | Glue | Manutenção das tabelas. Só existe com `tabelas_criadas = true` |

Comum às roles de job: ler os artefatos; `glue:GetDatabase` e `GetTable` nas camadas que usa; `CreateTable` e `UpdateTable` só nas que escreve; usar a chave do domínio; gravar nos grupos de log do pipeline; publicar métricas só nos namespaces `Glue` e `Glue Data Quality`; `glue:PostLineageEvent` (recurso `*`, a ação não aceita restrição) e `glue:PublishDataQuality`.

### Base da conta (`infra/bootstrap`, aplicada à mão)

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Provedor OIDC `token.actions.githubusercontent.com` | `oidc.tf` | Federação com o GitHub Actions; audiência `sts.amazonaws.com`. Um por conta (`criar_provedor_oidc`) |
| Role `saldo-contrato-<ambiente>-deploy` | `oidc.tf` | Assumida pela esteira. A confiança exige as três condições: audiência, `sub` igual a `repo:<repositório>:environment:<ambiente>` e `ref` igual à branch do ambiente (`hml` em homologação, `main` em produção). Sessão de até 2 horas |
| Política `...-deploy-infraestrutura` | `permissions.tf` | Estado do Terraform (só as duas chaves do módulo principal), os dois buckets do pipeline, chave KMS, catálogo, jobs e conjuntos de regras |
| Política `...-deploy-roles-logs-e-alertas` | `permissions.tf` | Roles com o prefixo do pipeline, logs, máquina de estados, SNS, regras de evento, alarmes |
| Política `...-deploy-governanca` | `governance.tf` | Lake Formation e otimizador de tabelas |
| Política `...-deploy-seguranca-e-monitoramento` | `permissions_security.tf` | Painel, bucket de auditoria, trilha, Macie, GuardDuty |
| Política `...-deploy-consumo` | `permissions.tf` | Redshift Serverless de consumo: namespace, workgroup e limite de uso; leitura da rede do workgroup; concessão de KMS só para serviço da AWS; executar e acompanhar SQL pela Data API (os esquemas externos). Como criou o namespace, a role de deploy é superusuária do banco de consumo e consegue consultar o que os esquemas externos expõem |
| Política `saldo-contrato-<ambiente>-limite` | `permissions_boundary.tf` | Limite de permissões das roles do pipeline |

São cinco políticas gerenciadas, e não embutidas, porque as embutidas de uma role somam no máximo 10.240 caracteres.

O que a role de deploy **não** pode:

- criar ou alterar role sem o limite de permissões, nem retirar o limite;
- assumir as roles que cria;
- alterar a si mesma, o limite ou qualquer política gerenciada;
- rodar job ou apagar tabela, em nenhum ambiente (a esteira só implanta);
- em produção, ler, gravar ou apagar diretamente o conteúdo do bucket de dados.

O que o limite de permissões permite, no máximo: os dois buckets do pipeline e as bibliotecas do Glue; ler, criar e atualizar tabela (nada de apagar); ler regras e publicar qualidade; estatísticas de coluna; enviar linhagem; rodar e consultar jobs e avaliações; pedir dado ao Lake Formation; logs em `/aws-glue/*`; a chave e métricas; de IAM, só entregar a role de qualidade ao Glue.

Limites conhecidos:

- As negações da role de deploy evitam acidente, não ataque: ela administra o bucket e o catálogo pelo Terraform e implanta o código dos jobs que leem o dado. O controle é quem faz o merge na `main`, com o plano à vista, e a conferência da esteira contra homologação.
- A role de deploy é administradora do Lake Formation e poderia conceder a si mesma a leitura de qualquer tabela. Vale o mesmo controle.
- As ações de KMS da role de deploy valem para qualquer chave da conta, porque criar chave não aceita restrição por nome. A conta é dedicada ao pipeline.

### Chave KMS

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Chave do domínio e apelido `alias/saldo-contrato-<ambiente>` | `infra/pipeline/storage.tf` | Cifra os buckets de dados e de artefatos, os grupos de log e o tópico de alertas. Rotação ligada; janela de exclusão de 30 dias |
| Política da chave | `infra/pipeline/storage.tf` | Administração pela conta; uso pelo CloudWatch Logs da região; `Decrypt` e `GenerateDataKey*` para EventBridge e CloudWatch (publicar no tópico cifrado) |
| Concessão (grant) ao Macie | `infra/pipeline/security.tf` | Só `Decrypt`, só com `habilitar_macie = true` |

O bucket do estado usa a chave gerenciada pela AWS (`aws/s3`), sem custo fixo de chave. O bucket de auditoria, se ligado, usa SSE-S3 de propósito: quem tem a chave do domínio não deve ser quem protege a trilha.

## Como ver e operar

Roles do pipeline e o que cada uma tem:

```bash
aws iam list-roles --query "Roles[?starts_with(RoleName, 'saldo-contrato-<ambiente>')].RoleName" --profile <perfil>
aws iam get-role --role-name saldo-contrato-<ambiente>-silver-job --query 'Role.[Arn,PermissionsBoundary.PermissionsBoundaryArn]' --profile <perfil>
aws iam get-role-policy --role-name saldo-contrato-<ambiente>-silver-job --policy-name acesso-silver --profile <perfil>
aws iam list-attached-role-policies --role-name saldo-contrato-<ambiente>-deploy --profile <perfil>
```

Limite de permissões em vigor:

```bash
aws iam get-policy --policy-arn arn:aws:iam::<conta>:policy/saldo-contrato-<ambiente>-limite --profile <perfil>
aws iam get-policy-version --policy-arn arn:aws:iam::<conta>:policy/saldo-contrato-<ambiente>-limite --version-id <versão padrão> --profile <perfil>
```

Confiança do OIDC e identificação do repositório no token:

```bash
aws iam get-role --role-name saldo-contrato-<ambiente>-deploy --query 'Role.AssumeRolePolicyDocument' --profile <perfil>
gh api repos/<dono>/<repositório>/actions/oidc/customization/sub
```

Se a resposta do `gh` trouxer `use_immutable_subject: true`, a base tem de ser aplicada com a identificação imutável do repositório (`dono@<id>/repositório@<id>`). Uma tentativa recusada aparece no CloudTrail da conta, no evento `AssumeRoleWithWebIdentity`.

Chave:

```bash
aws kms describe-key --key-id alias/saldo-contrato-<ambiente> --profile <perfil>
aws kms get-key-rotation-status --key-id <id da chave> --profile <perfil>
```

Mudança no limite ou na role de deploy **não chega às contas pela esteira**: a base é reaplicada à mão em cada conta (`infra/bootstrap/README.md`).

Permissão nova em role: a menor possível, com o motivo no comentário, e teste de plano.

## Situação

| Item | Situação |
|---|---|
| Base (provedor OIDC, role de deploy, cinco políticas, limite) | Aplicada à mão nas contas de homologação e de produção. A quinta política (Redshift de consumo) e as correções mais recentes do limite só estão em homologação |
| Entrada por OIDC | Exercitada: a esteira implantou nas duas contas. A confiança usa a identificação imutável do repositório |
| Roles do pipeline e chave KMS | Implantadas nas duas contas pela esteira |
| Roles de job (bronze, silver, gold, qualidade), orquestração e avaliação | Exercitadas em homologação pelas execuções do pipeline |
| Limite de permissões | Exercitado em homologação. Barrou a linhagem nas primeiras execuções (`glue:PostLineageEvent` estava com ARN no lugar de `*`); corrigido e reaplicado **em homologação** |
| Base de produção | **Atrás de homologação**: faltam as duas correções do limite (linhagem e estatísticas de coluna) |
| Role de consumo | Criada; o notebook nunca foi aberto |
| Roles de leitura governada | Criadas; nunca assumidas para ler dado |
| Role de estatísticas | Criada; a tarefa nunca foi executada |
| Role do otimizador | Não criada (`tabelas_criadas = false`) |
| Permissões de Macie, trilha e GuardDuty na role de deploy | Escritas como ponto de partida; os serviços nunca foram ligados |
| Aperto das permissões da role de deploy | Os comentários do código ainda as descrevem como ponto de partida. O aperto com o IAM Access Analyzer, previsto para depois do primeiro deploy, não foi feito |

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **IAM Access Analyzer (geração de política pelo uso e achados de acesso externo):** apertaria a role de deploy pelo que ela de fato chamou.
- **Chaves de condição por etiqueta (ABAC) no KMS e no IAM:** restringiriam a role de deploy às chaves do pipeline.
- **Políticas de controle de serviço e de recurso da organização:** a única SCP do projeto é a do freio de gasto, não aplicada ([budgets-organizations.md](budgets-organizations.md)).
- **IAM Roles Anywhere:** credenciais temporárias para o Airflow local sem depender do perfil da máquina.
- **Chave KMS separada por finalidade** (auditoria, logs): custo fixo mensal por chave; hoje há uma só.
- **Chaves multirregião e armazenamento de chave externo:** sem requisito.
- **Tags de sessão e políticas de sessão na role de deploy:** reduziriam o alcance de cada execução da esteira.

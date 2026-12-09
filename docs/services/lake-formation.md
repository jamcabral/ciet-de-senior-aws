# AWS Lake Formation

## Responsabilidade neste projeto

O Lake Formation governa o acesso de quem **consome** o dado. Está em modo híbrido: os jobs que mantêm as tabelas continuam com acesso por IAM, uma role por job; os perfis de leitura entram pelo Lake Formation, recebem permissão por etiqueta (LF-Tags) e são incluídos explicitamente (opt-in).

É o caminho que a AWS documenta para adotar o Lake Formation sem interromper cargas existentes. O grupo `IAMAllowedPrincipals` continua com acesso aos databases e tabelas, e é isso que mantém o caminho por IAM dos jobs.

Os perfis de leitura não têm acesso direto ao S3. Pedem o dado ao Lake Formation, que confere a etiqueta e entrega credenciais temporárias só para o que ela permite, inclusive por coluna.

![Serviço - Lake Formation: quem lê o quê](../img/services/lake-formation.png)

Fonte editável: [`../architecture.drawio`](../architecture.drawio), página "Serviço - Lake Formation".

## O que está configurado

| Recurso | Onde está no código | Para quê |
|---|---|---|
| Configuração da conta (`aws_lakeformation_data_lake_settings`) | `infra/bootstrap/governance.tf` | A role de deploy é administradora do Lake Formation; databases e tabelas novos recebem `IAM_ALLOWED_PRINCIPALS` com `ALL`. Única por conta |
| Registro do bucket de cada camada (bronze, silver, gold e controle) em modo híbrido (`hybrid_access_enabled = true`) | `infra/pipeline/governance.tf` (`aws_lakeformation_resource.camada`) | Quatro locais de dados governados, um por bucket de camada |
| Role `saldo-contrato-<ambiente>-lake-formation` | `infra/pipeline/governance.tf` | Role própria com que o serviço acessa os buckets das camadas e a chave; a mesma nos quatro locais. Recomendada para local cifrado com chave gerenciada pelo cliente |
| Permissão `DATA_LOCATION_ACCESS` para as roles que gravam | `infra/pipeline/governance.tf` (`local_de_dados`) | Num local registrado, criar tabela passa pelo Lake Formation mesmo no modo híbrido. A permissão é dada por role e por camada em que ela grava, e não uma por role sobre todas as camadas: sete concessões (bronze-bronze, bronze-controle, silver-silver, silver-controle, gold-gold, gold-controle e qualidade-controle). A role de consumo não recebe |
| LF-Tags `camada`, `dominio`, `classificacao` | `infra/pipeline/governance.tf` | `camada`: bronze, silver, gold, controle. `dominio`: financas_contabilidade. `classificacao`: confidencial, pessoal |
| Etiquetas nos databases | `infra/pipeline/governance.tf` | Cada database leva camada, domínio e `classificacao = confidencial`; tabelas e colunas herdam |
| Roles `saldo-contrato-<ambiente>-leitor-contabilidade` e `-leitor-auditoria` | `infra/pipeline/governance.tf` | Perfis de leitura. Assumidas por identidades da própria conta com permissão de IAM para isso e, com `habilitar_redshift`, pelo Redshift de consumo |
| Esquemas externos `gold` e `controle` do Redshift de consumo | `infra/pipeline/consumption.tf` | Cada esquema lê com a role do perfil `contabilidade`: o Lake Formation entrega ao Redshift só o que a etiqueta desse perfil permite. Ver [consumo-redshift-athena.md](consumo-redshift-athena.md) |
| Concessões por etiqueta (`DESCRIBE` em database; `SELECT` e `DESCRIBE` em tabela) | `infra/pipeline/governance.tf` | O que cada perfil enxerga |
| Inclusões (opt-in) por perfil, em database e em todas as tabelas dele | `infra/pipeline/governance.tf` | Para esses perfis, nesses databases, valem as permissões do Lake Formation |
| Etiqueta `pessoal` nas colunas que identificam o cliente | `infra/pipeline/governance.tf` (`colunas_pessoais`), variável `tabelas_criadas` | Segunda etapa: `id_contrato` e `id_conta` nas tabelas de bronze, silver e gold; `linha_bruta` e `primeiro_campo` na tabela de rejeitados |
| Interruptor `habilitar_lake_formation` | `infra/pipeline/governance.tf` | `false` deixa o pipeline só com IAM |
| Permissões da role de deploy para o Lake Formation | `infra/bootstrap/governance.tf` (política `saldo-contrato-<ambiente>-deploy-governanca`) | Registrar local, criar etiquetas, conceder, incluir perfis |

Perfis de leitura:

| Perfil | Camadas | Classificações | Efeito |
|---|---|---|---|
| contabilidade | gold, controle | confidencial | Saldos e totais, sem as colunas pessoais; o controle serve para saber quais dias estão fechados |
| auditoria | bronze, silver, gold, controle | confidencial, pessoal | Tudo, inclusive quarentenas e colunas pessoais |

Duas etapas, porque as tabelas são criadas pelos jobs e não pelo Terraform:

1. Primeiro `apply`: registro dos locais, etiquetas, databases etiquetados, perfis e concessões.
2. Depois do primeiro fechamento, com `tabelas_criadas = true`: etiqueta `pessoal` nas colunas (o perfil de contabilidade deixa de enxergá-las) e otimizador de tabelas ([glue-data-catalog.md](glue-data-catalog.md)).

Limite conhecido: um administrador do Lake Formation pode conceder a si mesmo a leitura de qualquer tabela. A barreira é quem faz o merge que promove para produção, com o plano à vista.

## Como ver e operar

```bash
aws lakeformation get-data-lake-settings --profile <perfil>
aws lakeformation list-resources --profile <perfil>
aws lakeformation list-lf-tags --profile <perfil>
aws lakeformation get-resource-lf-tags --resource '{"Database":{"Name":"gold"}}' --profile <perfil>
aws lakeformation list-permissions --principal DataLakePrincipalIdentifier=arn:aws:iam::<conta>:role/saldo-contrato-<ambiente>-leitor-contabilidade --profile <perfil>
aws lakeformation list-lake-formation-opt-ins --profile <perfil>
```

No console: AWS Lake Formation > *Data lake locations* (registro), *LF-Tags and permissions*, *Data permissions*, *Hybrid access mode*.

Ligar a segunda etapa em produção: acrescentar `tabelas_criadas = true` a `infra/pipeline/envs/prd/terraform.tfvars` e promover pela esteira, depois do primeiro dia fechado.

Se o deploy falhar com `ConcurrentModificationException` ou `Database ... not found` ao criar uma inclusão: o Lake Formation recusa inclusões simultâneas e demora alguns segundos para enxergar um database novo. A esteira aplica um recurso de cada vez (`-parallelism=1`) por isso. Se ainda acontecer, repetir a esteira; o Terraform continua de onde parou.

## Situação

| Item | Situação |
|---|---|
| Configuração da conta (administrador, `IAMAllowedPrincipals`) | Aplicada à mão nas duas contas, com a base |
| Registro do warehouse, etiquetas, perfis, concessões e inclusões | Aplicados em homologação pela esteira: os quatro locais registrados (um por bucket de camada, em modo híbrido, conferidos na conta) e as sete permissões de local |
| Jobs gravando em local registrado (permissão de local de dados) | Exercitado em homologação: os jobs criaram e gravaram as tabelas. As medições de volume citadas foram feitas quando as camadas eram pastas de um bucket único; a divisão em um bucket por camada foi aplicada em homologação em 2026-12-09 e exercitada com dois dias fictícios de 200 mil linhas (2026-12-12 e 2026-12-13) |
| Aplicação em série por causa das inclusões simultâneas | Comportamento visto no deploy; a esteira usa `-parallelism=1` |
| Leitura por um perfil governado | **Exercitada em homologação** pelo Redshift Serverless de consumo, com o perfil `contabilidade`: o saldo por contrato do dia 2026-12-10, com junção no controle, devolveu 27.847.441 contratos, o mesmo número do log do job da gold. Em produção não há Redshift nem tabela |
| Perfil `auditoria` | **Nunca usado.** O Redshift não lê tipos complexos em tabelas V3, então a quarentena da silver (coluna `motivos_rejeicao`, uma lista) não é consultável por ele; Spark com controle de acesso fino do Lake Formation não foi testado. O motor atual do Athena não lê V3 |
| Restrição por coluna (etiqueta `pessoal`) | **Desligada nos dois ambientes** (`tabelas_criadas = false`). Enquanto isso, as colunas pessoais herdam `confidencial` e o perfil de contabilidade as enxerga na gold; é o que o esquema `gold` do Redshift de homologação expõe hoje, sobre dados fictícios |
| Interruptor `habilitar_lake_formation = false` | Escrito; não foi preciso usar. Desligado, o Redshift de consumo também não é criado |

O Redshift de consumo passa pelo Lake Formation. O notebook de consumo não passa: usa uma role com acesso por IAM e nunca foi executado ([consumo-redshift-athena.md](consumo-redshift-athena.md)).

## O que mais o serviço oferece e não usamos

Nenhum item abaixo está implementado.

- **Filtro de linha e de célula (data filters):** um perfil regional veria só a própria `cod_agencia`. Listado como evolução.
- **Modo só Lake Formation (sem `IAMAllowedPrincipals`):** governaria também os jobs. O modo híbrido foi escolhido para não mudar o acesso deles.
- **Compartilhamento entre contas:** o desenho de homologação lendo produção sem copiar passaria por aqui; está só no desenho.
- **Integração com o IAM Identity Center (propagação de identidade):** concederia a pessoas e grupos em vez de roles.
- **Delegação da administração de etiquetas a outros times:** útil com mais domínios; hoje só a role de deploy administra.

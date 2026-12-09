# Base da conta (aplicada uma vez por conta, à mão)

Prepara uma conta AWS para receber o pipeline pela esteira do GitHub. É aplicada por quem administra a conta, uma vez na conta de homologação e uma vez na de produção. Depois disso, tudo o mais é implantado pela esteira (`.github/workflows/deploy.yml`).

**Por que à mão:** a esteira entra na conta pela role de deploy e guarda o estado no bucket. Os dois precisam existir antes da primeira execução, e a role não pode criar a si mesma nem definir a própria permissão.

**Situação:** aplicado nas contas de homologação e de produção. Uma mudança aqui (no limite de permissões, por exemplo) não chega às contas pela esteira: tem de ser aplicada de novo, à mão, em cada conta.

## O que cria

| Recurso | Para quê |
|---|---|
| Bucket `saldo-contrato-<ambiente>-tfstate-<conta>` | Estado do Terraform do ambiente, na própria conta: versionado, criptografado, só por TLS, sem acesso público |
| Provedor OIDC do GitHub | O GitHub Actions entra na conta sem chave de acesso |
| Role `saldo-contrato-<ambiente>-deploy` | Assumida pela esteira. Só aceita este repositório, o ambiente do GitHub de mesmo nome e a branch do ambiente (`hml` em homologação, `main` em produção). Mexe em recursos com o prefixo `saldo-contrato-<ambiente>` (de buckets, só os seis do pipeline, pelo nome: os cinco de dados, um por camada, e o de artefatos), nos quatro databases do catálogo (`bronze`, `silver`, `gold`, `controle`, que não levam prefixo: um ambiente por conta) e nos conjuntos de regras do Glue Data Quality da conta. As ações de chave KMS valem para qualquer chave da conta (ver abaixo). Não pode assumir as roles que cria |
| Política `saldo-contrato-<ambiente>-limite` | Limite de permissões (*permissions boundary*) das roles do pipeline: só os mesmos seis buckets do pipeline, ler, criar e atualizar tabela, enviar linhagem, logs do Glue, a chave e métricas, rodar os jobs e a avaliação de qualidade, pedir dado ao Lake Formation; de IAM, só entregar a role de qualidade ao Glue. A role de deploy só consegue criar ou alterar uma role se ela levar esse limite, e não pode retirá-lo nem alterá-lo. Sem isso, a esteira poderia criar uma role com permissão total e assumi-la |
| Configuração do Lake Formation da conta | A role de deploy vira administradora do Lake Formation (só um administrador cria etiquetas, concede permissões e inclui perfis no modo híbrido), e databases e tabelas novos continuam acessíveis por IAM, que é como os jobs trabalham. Única por conta: se a conta já tiver administradores, informe-os em `administradores_lake_formation` para não removê-los |
| Orçamento `saldo-contrato-<ambiente>-mensal` | E-mail com 80% do limite gasto e quando a previsão do mês passa do limite. Avisa; não bloqueia |

Diferenças entre os ambientes na role de deploy:

- **hml e prd:** a role não roda job nem apaga tabela. A esteira só implanta.
- **prd:** tem, além disso, negado o acesso direto ao conteúdo dos cinco buckets de dados (landing, bronze, silver, gold e controle).

Limites conhecidos destas permissões:

- **A proteção do dado de produção vale para o acesso direto e evita acidente, não ataque.** A role de deploy administra os buckets e o catálogo pelo Terraform (pode mudar política e ciclo de vida, e apagar um database) e implanta o código dos jobs que leem o dado. Contra uma mudança maliciosa por esse caminho, o controle é o merge na `main`, feito por quem responde por produção, e a conferência da esteira contra homologação; o plano fica no log da execução.
- **Superusuária do banco do Redshift de consumo:** quem cria o namespace do Redshift Serverless vira superusuário do banco dele. É com essa identidade que a esteira cria os esquemas externos. Por esse caminho a role de deploy consegue consultar o que os esquemas expõem (a gold e o controle, pelo perfil de leitura). Vale o mesmo controle dos itens desta lista: o merge na `main` e a conferência da esteira.
- **Administradora do Lake Formation:** um administrador pode conceder a si mesmo a leitura de qualquer tabela. Vale o mesmo controle do item acima: o merge na `main` e a conferência da esteira.
- **Chave KMS:** as ações de chave valem para qualquer chave da conta, porque criar chave não aceita restrição por nome. A conta é dedicada ao pipeline; restringir por etiqueta é um ajuste para depois do primeiro deploy.
- **Permissões ajustadas pelo uso.** A esteira já implantou com esta role nas duas contas; o que faltou apareceu como `AccessDenied` e entrou em `permissions.tf`. Próximo passo: o IAM Access Analyzer gera a política a partir do que a role de fato usou, para apertar o que sobrou.

## Passo a passo

A máquina não precisa de Terraform nem de AWS CLI: os comandos rodam em Docker. O que precisa existir é um perfil da AWS (`~/.aws`) com acesso de administração à conta do ambiente, com credenciais temporárias. Nenhuma chave vai para o repositório nem para o GitHub.

Os valores (conta, e-mail, limite) são informados na hora; não são gravados em arquivo versionado.

### Caminho rápido: um comando

Para criar o ambiente inteiro numa conta, com o login da AWS da máquina (por exemplo, `aws sso login`), informando só três valores:

```bash
make ambiente-plano AMBIENTE=hml PERFIL=<perfil da conta> EMAIL=<e-mail>   # mostra o que seria criado; não altera nada
make ambiente       AMBIENTE=hml PERFIL=<perfil da conta> EMAIL=<e-mail>   # cria (pergunta antes de aplicar)
```

O comando (`scripts/aws/setup_environment.sh`) faz, em ordem, os passos 1 a 3 abaixo e depois aplica o pipeline (`infra/pipeline`):

| O que ele descobre sozinho | Como |
|---|---|
| Número da conta | do login (`sts get-caller-identity`) |
| Repositório, como o GitHub o identifica no token | da role de deploy, se já existe; senão, do `origin` do git e, com o `gh` instalado, da identificação imutável |
| Se a conta já tem o provedor OIDC do GitHub | lista os provedores da conta (ou o estado da base, se ela já foi aplicada) |
| Quem já administra o Lake Formation | lê a configuração da conta e mantém os administradores |
| Se a base já foi aplicada | o bucket do estado existe; nesse caso usa o estado que está nele |
| Branch que implanta | `hml` para homologação, `main` para produção |

| O que você informa | |
|---|---|
| `AMBIENTE` | `hml` ou `prd` |
| `PERFIL` | perfil da AWS com acesso de administração à conta do ambiente |
| `EMAIL` | recebe o alerta de orçamento e os alertas do pipeline |
| `ORCAMENTO` (opcional) | limite mensal em dólares; padrão 10 |
| `PIPELINE` (opcional) | `local` (padrão): aplica o pipeline daqui, sem GitHub. `esteira`: aplica só a base e mostra os comandos `gh` que configuram o ambiente no GitHub, para o deploy passar a ser pelo push. `nenhum`: só a base |

O que nenhum Terraform faz, e o comando lembra no fim: confirmar o e-mail dos alertas (o SNS e o orçamento mandam uma mensagem com um link), enviar dados ao bucket do landing e iniciar o fechamento de um dia.

Cuidados:

- **Escolha um caminho por ambiente** (`local` ou `esteira`). Quem cria o Redshift de consumo vira superusuário do banco dele, e é com essa identidade que os esquemas externos são criados; um ambiente criado daqui e depois passado para a esteira precisa ter o Redshift de consumo recriado pela esteira (ou desligado com `habilitar_redshift = false`).
- O comando usa uma pasta de trabalho por ambiente (`.ambientes/<ambiente>/`, fora do controle de versão): a cópia da base, o estado local da primeira aplicação, até ele ir para o bucket, e os planos.
- Em produção, a conta precisa de cota do Glue para os workers de `envs/prd/terraform.tfvars`, e o Redshift de consumo usa a VPC padrão da conta.
- **O que foi exercitado:** o modo `plano`, numa conta que já tem a base e o pipeline (descoberta dos valores e os dois planos). A criação do zero numa conta nova e o modo `aplicar` não foram executados por este comando; os passos que ele encadeia são os mesmos descritos abaixo, que foram executados à mão nas duas contas.

Os passos 1 a 5 abaixo são o mesmo caminho, à mão.

### 1. Planejar e aplicar (estado local)

```bash
cd infra/bootstrap
TF="docker run --rm -it -v $PWD:/w -w /w -v $HOME/.aws:/root/.aws:ro -e AWS_PROFILE=<perfil da conta> hashicorp/terraform:1.11"

$TF init
$TF plan -out base.tfplan \
  -var ambiente=hml \
  -var branch_de_deploy=hml \
  -var conta_id=<12 dígitos da conta de hml> \
  -var repositorio_github=<dono>/<repositório> \
  -var orcamento_mensal_usd=10 \
  -var email_orcamento=<e-mail>
$TF apply base.tfplan
```

O Terraform recusa aplicar se o perfil não for o da conta informada em `conta_id`.

`repositorio_github` tem de ser exatamente como o GitHub identifica o repositório no token, porque a role compara o texto inteiro. Confira antes com `gh api repos/<dono>/<repositório>/actions/oidc/customization/sub`: se a resposta trouxer `use_immutable_subject: true`, use o que vem em `sub_claim_prefix` sem o `repo:` inicial (formato `dono@<id>/repositório@<id>`); caso contrário, `dono/repositório`. Se o repositório for renomeado, reaplique a base com o valor novo. Uma tentativa recusada aparece no CloudTrail da conta (evento `AssumeRoleWithWebIdentity`), com a identificação que o token trazia.

`branch_de_deploy` é a branch que implanta no ambiente: `hml` na conta de homologação e `main` (o padrão) na de produção.

Se a conta já tiver o provedor OIDC do GitHub (só pode haver um por conta), acrescente `-var criar_provedor_oidc=false`.

Se a conta já tiver administradores do Lake Formation, acrescente `-var 'administradores_lake_formation=["<ARN>"]'`: a configuração é única por conta e a lista informada substitui a existente.

### 2. Anotar as saídas

```bash
$TF output
```

- `bucket_do_estado` → variável `TF_STATE_BUCKET` do ambiente no GitHub.
- `role_de_deploy` → variável `AWS_ROLE_ARN` do ambiente no GitHub.
- `limite_de_permissoes` → só para conferência; o módulo principal monta esse nome por convenção.

### 3. Levar o estado desta base para o bucket

```bash
cp backend.tf.example backend.tf
$TF init -migrate-state \
  -backend-config="bucket=<bucket_do_estado>" \
  -backend-config="key=base/hml/terraform.tfstate" \
  -backend-config="region=sa-east-1" \
  -backend-config="use_lockfile=true"
```

No bucket do estado, a role de deploy só alcança as duas chaves do estado do módulo principal (o arquivo e o bloqueio); o estado desta base fica em outra chave. Há teste para isso (`make tf-test`). `backend.tf` e os arquivos de estado local não são versionados.

Para a segunda conta, repita os passos numa cópia limpa da pasta (ou apague `.terraform/`, `backend.tf` e o estado local antes), trocando `hml` por `prd`.

### 4. Configurar o GitHub (Settings → Environments)

Criar os ambientes `hml` e `prd`. Em cada um, as variáveis:

| Variável | Valor |
|---|---|
| `AWS_ROLE_ARN` | saída `role_de_deploy` da conta do ambiente |
| `TF_STATE_BUCKET` | saída `bucket_do_estado` da conta do ambiente |
| `EMAIL_ALERTA` | e-mail que recebe os alertas do pipeline. Obrigatório em `prd`; em `hml`, vazio só gera um aviso |

Se o plano do GitHub oferecer **Deployment branches and tags** nos ambientes, restrinja `hml` à branch `hml` e `prd` à branch `main`. A role de cada conta já recusa qualquer outra branch; a regra no GitHub só faz a recusa acontecer antes.

Crie a branch `hml` a partir da `main` (`git push origin main:hml`). O merge em cada branch é o ato de promover: proteja as duas (pull request obrigatório, revisão e CI verde) e limite quem pode fazer merge nelas. Em repositório privado, a proteção de branch depende do plano do GitHub.

### 5. Ligar a esteira

A esteira vem desativada: os jobs de deploy só rodam se a variável de repositório `DEPLOY_ATIVO` valer `true` (Settings → Secrets and variables → Actions → Variables). Crie a variável depois de configurar os dois ambientes. Para desligar de novo, apague a variável ou troque o valor.

### 6. Enviar a amostra para o landing de hml (uma vez, opcional)

A amostra do desafio é confidencial e não está no repositório. (Para testar com dados fictícios, em qualquer volume, ver `docs/runbook.md`, "Testar em volume com dados fictícios".) Depois do primeiro deploy em hml (o bucket do landing é criado pela esteira):

```bash
# na raiz do repositório
python3 scripts/aws/split_sample.py \
  data-engineer-senior-aws/desafio_tecnico_candidato/dados/fin_contabilidade_saldo_contrato.csv \
  data-engineer-senior-aws/desafio_tecnico_candidato/dados/cosif_dominio.csv \
  /tmp/landing-hml

docker run --rm -v $HOME/.aws:/root/.aws:ro -e AWS_PROFILE=<perfil da conta de hml> -v /tmp/landing-hml:/dados:ro \
  amazon/aws-cli s3 sync /dados s3://<bucket do landing de hml>/
```

A esteira não depende da amostra: ela só implanta. A amostra serve para rodar os jobs em homologação à mão (`docs/runbook.md`, "Conferir uma mudança em homologação com dados").

### 7. Linhagem e execuções dos jobs consultáveis por SQL (uma vez por conta, opcional)

No Glue 6.1 os jobs enviam a linhagem ao Glue Data Catalog sem nenhuma configuração: ela aparece na aba *Lineage* de cada tabela e pela API (`aws glue get-lineage-node --identifier <ARN da tabela>`). Para consultá-la também por SQL, numa tabela de sistema, quem administra a conta liga a exportação:

```bash
aws glue put-data-catalog-export-configuration --lineage S3TablesExport=ENABLED
```

Para ter também o histórico de execuções dos jobs em SQL (situação, duração, consumo e erro de cada execução, na tabela de sistema `job_runs` do Glue; só para jobs no Glue 6.1 em diante):

```bash
aws glue update-system-table --system-table-type GLUE_JOB_RUNS --action ENABLE
aws glue get-system-table --system-table-type GLUE_JOB_RUNS   # até Status = ACTIVE
```

A entrega dos dados é gratuita; paga-se o armazenamento no S3 Tables. A tabela é gerenciada pela AWS e fica no bucket de tabelas `aws-glue`, que a própria AWS cria na conta (`aws s3tables list-tables --table-bucket-arn <ARN do bucket aws-glue>` mostra a tabela e quando foi atualizada).

Para consultar essas tabelas por SQL (Athena, Redshift ou Spark) falta um passo, também uma vez por conta e região: integrar o S3 Tables ao Glue Data Catalog (console do S3 > *Table buckets* > *Enable integration*; guia do AWS Glue, *Use AWS Glue system tables*, seção *Registering with AWS Glue Data Catalog*). Só então o catálogo `s3tablescatalog/aws-glue` aparece. Em homologação a tabela `job_runs` está ligada e recebendo as execuções, mas a integração não foi feita: a consulta por SQL ainda não foi exercitada.

### 8. Segunda etapa da governança (depois do primeiro fechamento em produção)

As tabelas são criadas pelos jobs, não pelo Terraform. Depois que o primeiro dia fechar em produção, acrescente `tabelas_criadas = true` a `infra/pipeline/envs/prd/terraform.tfvars` e faça o merge: a esteira aplica a etiqueta `pessoal` nas colunas que identificam o cliente (o perfil de contabilidade deixa de enxergá-las) e liga a manutenção automática das tabelas. Em homologação a variável fica desligada, porque o que os jobs gravam em homologação expira em 7 dias.

Se o Lake Formation atrapalhar o primeiro deploy, `habilitar_lake_formation = false` no mesmo arquivo deixa o pipeline só com IAM.

## Fontes

- AWS Prescriptive Guidance, *Best practices for using the Terraform AWS Provider*: *Backend best practices* (S3 com `use_lockfile`, versionamento, TLS, um backend por ambiente na conta do ambiente) e *Security best practices* (OIDC do GitHub com `aud`, `sub` e `ref`; credenciais temporárias também nas execuções locais; trava de conta com `allowed_account_ids`).
- IAM User Guide, *Permissions boundaries for IAM entities* (limite de permissões como teto do que uma role criada por delegação pode fazer).
- Whitepaper *Organizing Your AWS Environment Using Multiple Accounts* (uma conta por ambiente).
- Lake Formation Developer Guide, *Hybrid access mode* e *Hybrid access mode considerations and limitations* (só um administrador do Lake Formation inclui perfis; criar tabela num local registrado exige a permissão de local de dados).
- Glue Developer Guide, *Lineage for AWS Glue ETL jobs* e *Querying lineage with the lineage APIs*.
- IAM User Guide, *Create a role for OpenID Connect federation* (restringir `token.actions.githubusercontent.com:sub`; regras de proteção nos ambientes do GitHub).

## Apagar a base

O bucket do estado tem uma trava contra destruição e o pipeline guarda o estado dele ali. O roteiro completo, com os comandos, está em `docs/runbook.md`, seção "Apagar o ambiente e parar de gastar".

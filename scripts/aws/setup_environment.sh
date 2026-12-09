#!/usr/bin/env bash
# Planeja ou cria um ambiente inteiro (base da conta + pipeline) a partir do login da AWS da máquina.
#
#   scripts/aws/setup_environment.sh plano   --ambiente hml --perfil <perfil> --email <e-mail>
#   scripts/aws/setup_environment.sh aplicar --ambiente hml --perfil <perfil> --email <e-mail>
#
# Opções: --orcamento <dólares por mês, padrão 10>
#         --pipeline local|esteira|nenhum (padrão local)
#           local:   aplica também infra/pipeline daqui, com o mesmo login (não precisa do GitHub);
#           esteira: aplica só a base e mostra as variáveis a configurar no GitHub (quem implanta
#                    infra/pipeline passa a ser o GitHub Actions, a cada push);
#           nenhum:  só a base.
#         --sim     não pergunta antes de aplicar.
#
# O que o script descobre sozinho: o número da conta, o repositório como o GitHub o identifica no
# token, se a conta já tem o provedor OIDC do GitHub, quem já administra o Lake Formation e se a
# base já foi aplicada (o estado dela já está no bucket). O que ele pede: ambiente, perfil e e-mail.
#
# Precisa de Docker e do AWS CLI com o login feito (por exemplo, aws sso login). O Terraform roda
# em contêiner. "plano" não altera nada na conta.
set -euo pipefail

erro() { echo "ERRO: $*" >&2; exit 2; }

ACAO=${1:-}
[ $# -gt 0 ] && shift
AMBIENTE="" PERFIL="" EMAIL="" ORCAMENTO=10 PIPELINE=local CONFIRMADO=nao
while [ $# -gt 0 ]; do
  case $1 in
    --ambiente) AMBIENTE=${2:-}; shift 2 ;;
    --perfil) PERFIL=${2:-}; shift 2 ;;
    --email) EMAIL=${2:-}; shift 2 ;;
    --orcamento) ORCAMENTO=${2:-}; shift 2 ;;
    --pipeline) PIPELINE=${2:-}; shift 2 ;;
    --sim) CONFIRMADO=sim; shift ;;
    *) erro "opção desconhecida: $1" ;;
  esac
done
case $ACAO in plano | aplicar) ;; *) erro "use: $0 plano|aplicar --ambiente hml|prd --perfil <perfil> --email <e-mail>" ;; esac
case $AMBIENTE in hml | prd) ;; *) erro "--ambiente deve ser hml ou prd" ;; esac
case $PIPELINE in local | esteira | nenhum) ;; *) erro "--pipeline deve ser local, esteira ou nenhum" ;; esac
[ -n "$PERFIL" ] || erro "informe --perfil (perfil da AWS com acesso de administração à conta do ambiente)"
[ -n "$EMAIL" ] || erro "informe --email (recebe o alerta de orçamento e os alertas do pipeline)"
command -v docker >/dev/null || erro "o Docker não foi encontrado"
command -v aws >/dev/null || erro "o AWS CLI não foi encontrado"

RAIZ=$(cd "$(dirname "$0")/../.." && pwd)
REGIAO=sa-east-1
PREFIXO=saldo-contrato-$AMBIENTE
[ "$AMBIENTE" = prd ] && RAMO=main || RAMO=hml
TERRAFORM=hashicorp/terraform:1.11
# Pasta de trabalho por ambiente, fora do controle de versão: guarda a cópia da base, o estado
# local da primeira aplicação (até ele ir para o bucket) e os dados do Terraform do pipeline.
TRABALHO=$RAIZ/.ambientes/$AMBIENTE
BASE=$TRABALHO/bootstrap
mkdir -p "$BASE" "$TRABALHO/pipeline"

na_conta() { AWS_PROFILE=$PERFIL AWS_REGION=$REGIAO AWS_PAGER="" aws "$@"; }

echo "== Conferindo o login e a conta"
CONTA=$(na_conta sts get-caller-identity --query Account --output text) || erro "o perfil $PERFIL não tem login válido (aws sso login)"
# Credenciais temporárias do perfil, entregues aos contêineres do Terraform por variável de ambiente.
eval "$(na_conta configure export-credentials --profile "$PERFIL" --format env)"
export AWS_REGION=$REGIAO
BUCKET_DO_ESTADO=$PREFIXO-tfstate-$CONTA

# O repositório como o GitHub o identifica no token. Se a role de deploy já existe, vale o que
# está nela; se não, vem do "origin" do git e, com o gh instalado, da identificação imutável.
SUJEITO=$(na_conta iam get-role --role-name "$PREFIXO-deploy" --output text \
  --query 'Role.AssumeRolePolicyDocument.Statement[0].Condition.StringEquals."token.actions.githubusercontent.com:sub"' 2>/dev/null || true)
DONO_E_NOME=$(git -C "$RAIZ" remote get-url origin 2>/dev/null | sed -E 's#^(git@github\.com:|https://github\.com/)##; s#\.git$##' || true)
if [ -n "$SUJEITO" ] && [ "$SUJEITO" != None ]; then
  REPOSITORIO=${SUJEITO#repo:}
  REPOSITORIO=${REPOSITORIO%%:environment:*}
else
  [ -n "$DONO_E_NOME" ] || erro "não achei o repositório do GitHub (git remote origin)"
  REPOSITORIO=$DONO_E_NOME
  if command -v gh >/dev/null; then
    IMUTAVEL=$(gh api "repos/$DONO_E_NOME/actions/oidc/customization/sub" \
      --jq 'if .use_immutable_subject then .sub_claim_prefix else "" end' 2>/dev/null || true)
    [ -n "$IMUTAVEL" ] && REPOSITORIO=${IMUTAVEL#repo:}
  fi
fi

# Quem já administra o Lake Formation continua administrando (a configuração é única por conta).
ADMINISTRADORES=$(na_conta lakeformation get-data-lake-settings --output json \
  --query "DataLakeSettings.DataLakeAdmins[?!contains(DataLakePrincipalIdentifier, '$PREFIXO-deploy')].DataLakePrincipalIdentifier" | tr -d '\n ')

if na_conta s3api head-bucket --bucket "$BUCKET_DO_ESTADO" >/dev/null 2>&1; then BASE_EXISTE=sim; else BASE_EXISTE=nao; fi
echo "   conta com final ${CONTA: -4}, ambiente $AMBIENTE, branch $RAMO, base já aplicada: $BASE_EXISTE"

terraform_da_base() {
  docker run --rm -v "$BASE":/base -w /base \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION "$TERRAFORM" "$@"
}
terraform_do_pipeline() {
  docker run --rm -v "$RAIZ":/workspace -v "$TRABALHO/pipeline":/tfdata -w /workspace/infra/pipeline -e TF_DATA_DIR=/tfdata \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION "$TERRAFORM" "$@"
}
RESUMO='^(Plan:|No changes)'
RESUMO_COM_RECURSOS='^(Plan:|No changes|  # [a-z_]+\.)'
# Roda um plano, guarda a saída inteira na pasta de trabalho e mostra só o resumo; se o plano
# falhar, mostra o fim da saída e para.
planejar() { # $1 = arquivo da saída; $2 = o que mostrar do plano; o resto = comando
  local saida=$1 mostrar=$2
  shift 2
  if ! "$@" >"$saida" 2>&1; then
    tail -30 "$saida" >&2
    erro "o plano falhou (saída completa em $saida)"
  fi
  grep -E "$mostrar" "$saida" | sed 's/^  # /   /' || true
}
confirmar() {
  [ "$CONFIRMADO" = sim ] && return 0
  read -r -p "$1 [digite sim] " resposta
  [ "$resposta" = sim ] || { echo "Nada foi aplicado."; exit 0; }
}
ESTADO_DA_BASE=(-backend-config="bucket=$BUCKET_DO_ESTADO" -backend-config="key=base/$AMBIENTE/terraform.tfstate"
  -backend-config="region=$REGIAO" -backend-config="use_lockfile=true")
ESTADO_DO_PIPELINE=(-backend-config="bucket=$BUCKET_DO_ESTADO" -backend-config="key=saldo-contrato/$AMBIENTE/terraform.tfstate"
  -backend-config="region=$REGIAO" -backend-config="use_lockfile=true")
levar_o_estado_para_o_bucket() {
  cp "$RAIZ/infra/bootstrap/backend.tf.example" "$BASE/backend.tf"
  terraform_da_base init -input=false -migrate-state -force-copy "${ESTADO_DA_BASE[@]}" >/dev/null
}

echo "== Base da conta (infra/bootstrap)"
cp "$RAIZ"/infra/bootstrap/*.tf "$BASE"/
if [ "$BASE_EXISTE" = sim ] && [ -s "$BASE/terraform.tfstate" ] && [ ! -f "$BASE/backend.tf" ]; then
  # Uma execução anterior criou a base e parou antes de levar o estado para o bucket.
  [ "$ACAO" = aplicar ] || erro "há um estado local da base ainda fora do bucket; rode com 'aplicar' para concluir"
  levar_o_estado_para_o_bucket
fi
if [ "$BASE_EXISTE" = sim ]; then
  cp "$RAIZ/infra/bootstrap/backend.tf.example" "$BASE/backend.tf"
  terraform_da_base init -input=false -reconfigure "${ESTADO_DA_BASE[@]}" >/dev/null
  # O provedor OIDC só continua sob este Terraform se foi ele que o criou.
  if terraform_da_base state list | grep -q '^aws_iam_openid_connect_provider\.'; then CRIAR_OIDC=true; else CRIAR_OIDC=false; fi
else
  rm -f "$BASE/backend.tf"
  terraform_da_base init -input=false >/dev/null
  # Só pode haver um provedor OIDC do GitHub por conta: se já existe, a base usa o que está lá.
  EXISTENTES=$(na_conta iam list-open-id-connect-providers --output text \
    --query "length(OpenIDConnectProviderList[?contains(Arn, 'token.actions.githubusercontent.com')])")
  [ "$EXISTENTES" = 0 ] && CRIAR_OIDC=true || CRIAR_OIDC=false
fi
VARIAVEIS_DA_BASE=(-var "ambiente=$AMBIENTE" -var "branch_de_deploy=$RAMO" -var "conta_id=$CONTA"
  -var "repositorio_github=$REPOSITORIO" -var "orcamento_mensal_usd=$ORCAMENTO" -var "email_orcamento=$EMAIL"
  -var "criar_provedor_oidc=$CRIAR_OIDC" -var "administradores_lake_formation=$ADMINISTRADORES")

if [ "$ACAO" = plano ]; then
  planejar "$TRABALHO/plano-da-base.txt" "$RESUMO_COM_RECURSOS" terraform_da_base plan -input=false -no-color -lock=false "${VARIAVEIS_DA_BASE[@]}"
else
  planejar "$TRABALHO/plano-da-base.txt" "$RESUMO_COM_RECURSOS" terraform_da_base plan -input=false -no-color -out=base.tfplan "${VARIAVEIS_DA_BASE[@]}"
  confirmar "Aplicar a base na conta com final ${CONTA: -4}?"
  terraform_da_base apply -input=false base.tfplan
  [ "$BASE_EXISTE" = sim ] || levar_o_estado_para_o_bucket
  BASE_EXISTE=sim
fi

ROLE_DE_DEPLOY="arn:aws:iam::$CONTA:role/$PREFIXO-deploy"
case $PIPELINE in
  local)
    echo "== Pipeline (infra/pipeline), aplicado daqui"
    if [ "$BASE_EXISTE" != sim ]; then
      echo "   A base ainda não existe nesta conta: o plano do pipeline só pode ser feito depois dela."
    else
      terraform_do_pipeline init -input=false -reconfigure "${ESTADO_DO_PIPELINE[@]}" >/dev/null
      VARIAVEIS_DO_PIPELINE=(-var-file="envs/$AMBIENTE/terraform.tfvars" -var "email_alerta=$EMAIL")
      if [ "$ACAO" = plano ]; then
        planejar "$TRABALHO/plano-do-pipeline.txt" "$RESUMO" terraform_do_pipeline plan -input=false -no-color -lock=false "${VARIAVEIS_DO_PIPELINE[@]}"
      else
        planejar "$TRABALHO/plano-do-pipeline.txt" "$RESUMO" terraform_do_pipeline plan -input=false -no-color -out=/tfdata/pipeline.tfplan "${VARIAVEIS_DO_PIPELINE[@]}"
        confirmar "Aplicar o pipeline na conta com final ${CONTA: -4}?"
        terraform_do_pipeline apply -input=false /tfdata/pipeline.tfplan
      fi
    fi
    ;;
  esteira)
    echo "== Pipeline pela esteira: configure o ambiente '$AMBIENTE' no GitHub e ligue o deploy"
    echo "   gh api -X PUT repos/${DONO_E_NOME:-<dono>/<repositório>}/environments/$AMBIENTE"
    echo "   gh variable set AWS_ROLE_ARN    --env $AMBIENTE --body $ROLE_DE_DEPLOY"
    echo "   gh variable set TF_STATE_BUCKET --env $AMBIENTE --body $BUCKET_DO_ESTADO"
    echo "   gh variable set EMAIL_ALERTA    --env $AMBIENTE --body <e-mail dos alertas>"
    echo "   gh variable set DEPLOY_ATIVO    --body true"
    echo "   Depois, o push na branch $RAMO implanta infra/pipeline."
    ;;
  nenhum) ;;
esac

if [ "$ACAO" = aplicar ]; then
  cat <<FIM

== O que o Terraform não faz (ver infra/bootstrap/README.md)
1. Confirmar a assinatura dos alertas: o SNS e o orçamento mandam um e-mail para o endereço informado.
2. Enviar dados ao landing: aws s3 sync <pasta> s3://$PREFIXO-landing-$CONTA/ --profile $PERFIL
   (dados fictícios: python3 scripts/generate_synthetic_data.py --dia AAAA-MM-DD --agencias 2 --saida <pasta>)
3. Fechar um dia: iniciar a máquina de estados $PREFIXO-fechamento-diario com {"dt_processamento": "AAAA-MM-DD"}.
FIM
fi

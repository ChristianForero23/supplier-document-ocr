#!/bin/bash
# ============================================
# DEPLOY ALL - MASTER SCRIPT
# ============================================
INFRA_PARAM_FILE="infra/params/dev.bicepparam"
INFRA_MAIN_BICEP="infra/src/main.bicep"

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
NC='\033[0m'
log_step()    { echo -e "\n${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"; echo -e "${BLUE}▶ $@${NC}"; echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"; }
log_success() { echo -e "${GREEN}✓ $@${NC}"; }
log_error()   { echo -e "${RED}✗ $@${NC}"; exit 1; }

echo ""
echo "╔════════════════════════════════════════════════════╗"
echo "║    FABRIKAM SERVICE DESK AGENT - DEPLOYMENT           ║"
echo "╚════════════════════════════════════════════════════╝"

# ============================================
# SET ROOT DIRECTORY
# ============================================
ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT_DIR"

# ============================================
# READ PARAMETER VARIABLES
# ============================================
while IFS= read -r linea; do
    if [[ $linea =~ param[[:space:]]+([a-zA-Z0-9_]+)[[:space:]]*=[[:space:]]*\'([^\']+)\' ]]; then
        nombre="${BASH_REMATCH[1]}"
        valor="${BASH_REMATCH[2]}"
        declare "$nombre=$valor"
    fi
done < "$INFRA_PARAM_FILE"

SUBSCRIPTION_ID="00000000-0000-0000-0000-000000000003"
RESOURCE_GROUP="RG_IASupplier_POC"

# ============================================
# VALIDATIONS
# ============================================
log_step "VALIDATING PREREQUISITES"

command -v az &>/dev/null || log_error "Azure CLI is not installed"
az account show &>/dev/null || log_error "You are not logged in to Azure. Run: az login"

log_success "All prerequisites OK"

# ============================================
# STEP 1: INFRASTRUCTURE
# ============================================
log_step "STEP 1: DEPLOYING INFRASTRUCTURE"

az account set --subscription "$SUBSCRIPTION_ID"
DEPLOY_NAME="deploy-$(date +%Y%m%d-%H%M%S)"

# What-if — preview of changes
az deployment group what-if \
  --resource-group "$RESOURCE_GROUP" \
  --template-file "$INFRA_MAIN_BICEP" \
  --parameters "$INFRA_PARAM_FILE"

# Deploy
az deployment group create \
  --resource-group "$RESOURCE_GROUP" \
  --name "$DEPLOY_NAME" \
  --template-file "$INFRA_MAIN_BICEP" \
  --parameters "$INFRA_PARAM_FILE" \
  --output none || log_error "Error deploying infrastructure"

log_success "Infrastructure deployed to $RESOURCE_GROUP"
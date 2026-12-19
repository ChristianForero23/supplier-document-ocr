#!/bin/bash
# ============================================
# POST-DEPLOY — App Registrations in Entra ID
# ============================================
# Creates two App Registrations:
#   1. app-fabrikam-sda-storage  → access to the Storage Account (ADLS Gen2)
#   2. app-fabrikam-sda-graph    → access to Microsoft Graph (Mail + SharePoint)
#
# Requirements:
#   - Azure CLI installed and logged in
#   - Permissions: Application Administrator (or Global Administrator) in Entra ID
#   - Permissions: Owner or User Access Administrator on the subscription
#
# Usage:
#   chmod +x post-deploy.sh
#   ./post-deploy.sh
# ============================================

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_step()    { echo -e "\n${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"; echo -e "${BLUE}▶ $@${NC}"; echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"; }
log_success() { echo -e "${GREEN}✓ $@${NC}"; }
log_warn()    { echo -e "${YELLOW}⚠ $@${NC}"; }
log_error()   { echo -e "${RED}✗ $@${NC}"; exit 1; }

echo ""
echo "╔════════════════════════════════════════════════════╗"
echo "║    FABRIKAM SERVICE DESK AGENT - POST DEPLOY          ║"
echo "║    App Registrations in Azure Entra ID             ║"
echo "╚════════════════════════════════════════════════════╝"

# ============================================
# CONFIGURATION
# ============================================
INFRA_PARAM_FILE="infra/params/dev.bicepparam"
ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT_DIR"

# Read variables from the param file
while IFS= read -r linea; do
    if [[ $linea =~ param[[:space:]]+([a-zA-Z0-9_]+)[[:space:]]*=[[:space:]]*\'([^\']+)\' ]]; then
        nombre="${BASH_REMATCH[1]}"
        valor="${BASH_REMATCH[2]}"
        declare "$nombre=$valor"
    fi
done < "$INFRA_PARAM_FILE"

SUBSCRIPTION_ID="00000000-0000-0000-0000-000000000003"
RG_NAME="RG_IASupplier_POC"
STORAGE_NAME="adlsfabrikamsdapocdev001"
KV_NAME="kv-${company}-sda-${environment}-${enumerator}"
APP_STORAGE_NAME="app-${company}-sda-storage-${projectType}-${environment}-${enumerator}"
APP_GRAPH_NAME="app-${company}-sda-graph-${projectType}-${environment}-${enumerator}"

# Microsoft Graph API ID (always the same in every tenant)
GRAPH_API_ID="00000003-0000-0000-c000-000000000000"

# Graph permission IDs (Application permissions)
# Mail.Read        : read mail from any mailbox
# Mail.Send        : send mail as any user
# Sites.ReadWrite.All : read and write in SharePoint
PERM_MAIL_READ="810c84a8-4a9e-49e6-bf7d-12d183f40d01"
PERM_MAIL_SEND="b633e1c5-b582-4048-a93e-9f11b44c7e96"
PERM_SITES_RW="9492366f-7969-46a4-8d15-ed1a20078fff"

# ============================================
# VALIDATIONS
# ============================================
log_step "VALIDATING PREREQUISITES"

command -v az &>/dev/null    || log_error "Azure CLI is not installed"
az account show &>/dev/null  || log_error "You are not logged in. Run: az login"

az account set --subscription "$SUBSCRIPTION_ID"
log_success "Active subscription: $SUBSCRIPTION_ID"

# Check that the Storage Account exists
az storage account show \
    --name "$STORAGE_NAME" \
    --resource-group "$RG_NAME" \
    --output none 2>/dev/null || log_error "Storage Account '$STORAGE_NAME' not found. Run deploy.sh first."

log_success "Storage Account found"

# Check that the Key Vault exists
az keyvault show \
    --name "$KV_NAME" \
    --resource-group "$RG_NAME" \
    --output none 2>/dev/null || log_error "Key Vault '$KV_NAME' not found. Run deploy.sh first."

log_success "Key Vault found"

# ============================================
# STEP 1 — APP REGISTRATION: STORAGE
# ============================================
log_step "STEP 1: App Registration — Storage Account"

# Check whether it already exists
APP_STORAGE_ID=$(az ad app list \
    --display-name "$APP_STORAGE_NAME" \
    --query "[0].appId" \
    --output tsv 2>/dev/null)

if [ -n "$APP_STORAGE_ID" ] && [ "$APP_STORAGE_ID" != "None" ]; then
    log_warn "App Registration '$APP_STORAGE_NAME' already exists (appId: $APP_STORAGE_ID)"
else
    APP_STORAGE_ID=$(az ad app create \
        --display-name "$APP_STORAGE_NAME" \
        --query appId \
        --output tsv)
    log_success "App Registration created: $APP_STORAGE_NAME (appId: $APP_STORAGE_ID)"
fi

# Create the Service Principal if it does not exist
SP_STORAGE_EXISTS=$(az ad sp show --id "$APP_STORAGE_ID" --query id --output tsv 2>/dev/null || echo "")
if [ -z "$SP_STORAGE_EXISTS" ]; then
    SP_STORAGE_OID=$(az ad sp create --id "$APP_STORAGE_ID" --query id --output tsv)
    log_success "Service Principal created (objectId: $SP_STORAGE_OID)"
    sleep 10  # Wait for propagation in Entra ID
else
    SP_STORAGE_OID="$SP_STORAGE_EXISTS"
    log_warn "Service Principal already exists (objectId: $SP_STORAGE_OID)"
fi

# Create client secret
log_step "Creating client secret for the Storage App..."
STORAGE_SECRET=$(az ad app credential reset \
    --id "$APP_STORAGE_ID" \
    --display-name "secret-deploy-$(date +%Y%m%d)" \
    --years 2 \
    --query password \
    --output tsv)
log_success "Client secret created"

# Assign the Storage Blob Data Contributor role on the Storage Account
STORAGE_SCOPE="/subscriptions/$SUBSCRIPTION_ID/resourceGroups/$RG_NAME/providers/Microsoft.Storage/storageAccounts/$STORAGE_NAME"

ROLE_EXISTS=$(az role assignment list \
    --assignee "$SP_STORAGE_OID" \
    --role "Storage Blob Data Contributor" \
    --scope "$STORAGE_SCOPE" \
    --query "[0].id" \
    --output tsv 2>/dev/null || echo "")

if [ -z "$ROLE_EXISTS" ]; then
    az role assignment create \
        --assignee "$SP_STORAGE_OID" \
        --role "Storage Blob Data Contributor" \
        --scope "$STORAGE_SCOPE" \
        --output none
    log_success "Role 'Storage Blob Data Contributor' assigned on $STORAGE_NAME"
else
    log_warn "Role already assigned"
fi

# ============================================
# STEP 2 — APP REGISTRATION: MICROSOFT GRAPH
# ============================================
log_step "STEP 2: App Registration — Microsoft Graph"

APP_GRAPH_ID=$(az ad app list \
    --display-name "$APP_GRAPH_NAME" \
    --query "[0].appId" \
    --output tsv 2>/dev/null)

if [ -n "$APP_GRAPH_ID" ] && [ "$APP_GRAPH_ID" != "None" ]; then
    log_warn "App Registration '$APP_GRAPH_NAME' already exists (appId: $APP_GRAPH_ID)"
else
    APP_GRAPH_ID=$(az ad app create \
        --display-name "$APP_GRAPH_NAME" \
        --query appId \
        --output tsv)
    log_success "App Registration created: $APP_GRAPH_NAME (appId: $APP_GRAPH_ID)"
fi

# Create the Service Principal if it does not exist
SP_GRAPH_EXISTS=$(az ad sp show --id "$APP_GRAPH_ID" --query id --output tsv 2>/dev/null || echo "")
if [ -z "$SP_GRAPH_EXISTS" ]; then
    SP_GRAPH_OID=$(az ad sp create --id "$APP_GRAPH_ID" --query id --output tsv)
    log_success "Service Principal created (objectId: $SP_GRAPH_OID)"
    sleep 10
else
    SP_GRAPH_OID="$SP_GRAPH_EXISTS"
    log_warn "Service Principal already exists (objectId: $SP_GRAPH_OID)"
fi

# Create client secret
log_step "Creating client secret for the Graph App..."
GRAPH_SECRET=$(az ad app credential reset \
    --id "$APP_GRAPH_ID" \
    --display-name "secret-deploy-$(date +%Y%m%d)" \
    --years 2 \
    --query password \
    --output tsv)
log_success "Client secret created"

# Assign Graph permissions (Application permissions)
log_step "Assigning Microsoft Graph permissions..."

for PERM in "$PERM_MAIL_READ" "$PERM_MAIL_SEND" "$PERM_SITES_RW"; do
    az ad app permission add \
        --id "$APP_GRAPH_ID" \
        --api "$GRAPH_API_ID" \
        --api-permissions "$PERM=Role" \
        --output none 2>/dev/null || true
done
log_success "Permissions added: Mail.Read, Mail.Send, Sites.ReadWrite.All"

# Grant Admin Consent (requires Global Administrator or Privileged Role Administrator)
log_warn "Granting Admin Consent for Graph permissions..."
az ad app permission admin-consent \
    --id "$APP_GRAPH_ID" \
    --output none 2>/dev/null && \
    log_success "Admin Consent granted" || \
    log_warn "Admin Consent failed — grant it manually in Azure Portal → App Registrations → $APP_GRAPH_NAME → API Permissions → Grant admin consent"

# ============================================
# STEP 3 — STORE SECRETS IN KEY VAULT
# ============================================
log_step "STEP 3: Storing credentials in Key Vault '$KV_NAME'..."

# Storage App
az keyvault secret set --vault-name "$KV_NAME" --name "storage-app-client-id"     --value "$APP_STORAGE_ID"  --output none
az keyvault secret set --vault-name "$KV_NAME" --name "storage-app-client-secret" --value "$STORAGE_SECRET"  --output none
az keyvault secret set --vault-name "$KV_NAME" --name "storage-account-name"      --value "$STORAGE_NAME"    --output none

# Graph App
az keyvault secret set --vault-name "$KV_NAME" --name "graph-app-client-id"       --value "$APP_GRAPH_ID"    --output none
az keyvault secret set --vault-name "$KV_NAME" --name "graph-app-client-secret"   --value "$GRAPH_SECRET"    --output none

log_success "Credentials stored in Key Vault"

# ============================================
# FINAL SUMMARY
# ============================================
TENANT_ID=$(az account show --query tenantId --output tsv)

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║                    POST-DEPLOY SUMMARY                    ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""
echo "  TENANT ID:              $TENANT_ID"
echo "  SUBSCRIPTION ID:        $SUBSCRIPTION_ID"
echo ""
echo "  ── App Registration: Storage ──────────────────────────────"
echo "  Name:                   $APP_STORAGE_NAME"
echo "  App (Client) ID:        $APP_STORAGE_ID"
echo "  Assigned role:          Storage Blob Data Contributor"
echo "  Scope:                  $STORAGE_NAME"
echo ""
echo "  ── App Registration: Graph ────────────────────────────────"
echo "  Name:                   $APP_GRAPH_NAME"
echo "  App (Client) ID:        $APP_GRAPH_ID"
echo "  Graph permissions:      Mail.Read, Mail.Send, Sites.ReadWrite.All"
echo ""
echo "  ── Key Vault: $KV_NAME ─────────────────────────────────────"
echo "  storage-app-client-id"
echo "  storage-app-client-secret"
echo "  storage-account-name"
echo "  graph-app-client-id"
echo "  graph-app-client-secret"
echo ""
echo -e "${YELLOW}⚠ IMPORTANT: The client secrets are NOT shown here for security reasons."
echo -e "  They are stored in Key Vault. Use them from there.${NC}"
echo ""
echo -e "${YELLOW}⚠ If the Admin Consent failed, grant it manually:"
echo -e "  Portal → Azure Active Directory → App Registrations"
echo -e "  → $APP_GRAPH_NAME → API Permissions → Grant admin consent${NC}"
echo ""

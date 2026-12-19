// =============================================================================
// MODULE: Web App (Linux)
// =============================================================================
// Azure App Service Web App is the PaaS (Platform as a Service) offering for
// hosting web applications, REST APIs and backends.
// =============================================================================
targetScope = 'resourceGroup'
param webAppName string
param location string
param tags object
param planId string

@description('Application runtime. Format: RUNTIME|VERSION. E.g.: PYTHON|3.11, NODE|20, DOTNETCORE|8.0')
param linuxFxVersion string = 'PYTHON|3.11'

@description('Additional App Settings as a key-value object. They become environment variables.')
param appSettings object = {}

@description('Name of the Azure Container Registry on which the AcrPull role is assigned to the app Managed Identity.')
param acrName string

@description('Name of the Key Vault on which the Key Vault Secrets User role is assigned to the app Managed Identity.')
param keyVaultName string

resource app 'Microsoft.Web/sites@2023-12-01' = {
  name: webAppName
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    serverFarmId: planId
    httpsOnly: true
    siteConfig: {
      linuxFxVersion: linuxFxVersion
      appSettings: [for item in items(appSettings): {
        name: item.key
        value: item.value
      }]
    }
  }
}

// =============================================================================
// Container Registry and Key Vault
// =============================================================================
// Azure built-in role IDs. Source:
//   https://learn.microsoft.com/azure/role-based-access-control/built-in-roles
var acrPullRoleId       = '7f951dda-4ed3-4680-a7ca-43fe172d538d'  // AcrPull: docker pull without credentials
var kvSecretsUserRoleId = '4633458b-17de-408a-b874-0445c86b69e6'  // Key Vault Secrets User: get/list secrets
resource acr 'Microsoft.ContainerRegistry/registries@2023-07-01' existing = {
  name: acrName
}
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}

// =============================================================================
// Role Assignment: Container Registry
// =============================================================================
// Allows the Web App to docker pull from the ACR without credentials.
// Scope: the specific ACR (not the whole subscription → least privilege).
// guid(): deterministic GUID → idempotent if the deployment runs several times.
resource acrPullAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: acr
  name: guid(acr.id, app.id, acrPullRoleId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', acrPullRoleId)
    principalId: app.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// =============================================================================
// Role Assignment: Key Vault Secrets User
// =============================================================================
// Allows the Web App to read Key Vault secrets (get + list, no write/delete).
// The app can reference secrets with '@Microsoft.KeyVault(secretUri=...)' in App Settings.
// Scope: the specific Key Vault (least privilege).
resource kvSecretsUserAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, app.id, kvSecretsUserRoleId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', kvSecretsUserRoleId)
    principalId: app.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output defaultHostName string = app.properties.defaultHostName
output webAppId string = app.id
output webAppName string = app.name
output principalId string = app.identity.principalId

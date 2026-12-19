// =============================================================================
// MODULE: Azure Function App (Linux)
// =============================================================================
// Azure Functions is Azure's serverless service for running event-driven code
// without managing servers.
//
// IN THIS RAG ARCHITECTURE:
//   The Function App usually handles ingestion:
//     1. It is triggered by a BlobCreated event in Storage
//     2. It reads the file and splits it into chunks
//     3. It generates embeddings with OpenAI
//     4. It stores the embeddings in AI Search
//
// RESOURCES CREATED BY THIS MODULE:
//   1. Function App (the plan is received as a parameter)
//
// WHY IT DOES NOT CREATE ITS OWN PLAN (Y1 Consumption):
//   A Linux Consumption Plan (Y1) cannot coexist in the same Resource Group
//   with other App Service Plans, such as the Web App's B1.
//   Error: 'LinuxDynamicWorkersNotAllowedInResourceGroup'.
//   That is why the Function App reuses the existing App Service Plan (planId).
//   For production with variable load, consider a Premium plan (EP1).
//
// DEPENDENCIES:
//   - Storage Account: required by Functions for queues, state and internal logs.
//   - Application Insights: used for execution telemetry.
// =============================================================================
targetScope = 'resourceGroup'
param functionAppName string
param location string
param tags object
param planId string                       
param storageAccountName string           
param appInsightsConnectionString string

@description('Name of the Azure Container Registry on which the AcrPull role is assigned to the function Managed Identity.')
param acrName string

@description('Name of the Key Vault on which the Key Vault Secrets User role is assigned to the function Managed Identity.')
param keyVaultName string

var acrPullRoleId       = '7f951dda-4ed3-4680-a7ca-43fe172d538d'
var kvSecretsUserRoleId = '4633458b-17de-408a-b874-0445c86b69e6'

resource acr 'Microsoft.ContainerRegistry/registries@2023-07-01' existing = {
  name: acrName
}

resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}

resource sa 'Microsoft.Storage/storageAccounts@2023-05-01' existing = {
  name: storageAccountName
}

var saKey = sa.listKeys().keys[0].value
var storageConn = 'DefaultEndpointsProtocol=https;AccountName=${sa.name};AccountKey=${saKey};EndpointSuffix=${environment().suffixes.storage}'

resource func 'Microsoft.Web/sites@2023-12-01' = {
  name: functionAppName
  location: location
  tags: tags
  kind: 'functionapp,linux'
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    serverFarmId: planId
    httpsOnly: true
    siteConfig: {
      appSettings: [
        {
          name: 'AzureWebJobsStorage'
          value: storageConn
        }
        {
          name: 'FUNCTIONS_WORKER_RUNTIME'
          value: 'python'
        }
        {
          name: 'APPLICATIONINSIGHTS_CONNECTION_STRING'
          value: appInsightsConnectionString
        }
      ]
    }
  }
}

// =============================================================================
// Role Assignment: AcrPull
// -----------------------------------------------------------------------------
// Allows the Function App to docker pull from the ACR without credentials.
// =============================================================================
resource acrPullAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: acr
  name: guid(acr.id, func.id, acrPullRoleId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', acrPullRoleId)
    principalId: func.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// =============================================================================
// Role Assignment: Key Vault Secrets User
// -----------------------------------------------------------------------------
// Allows the Function App to read KV secrets (get + list, no write/delete).
// =============================================================================
resource kvSecretsUserAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, func.id, kvSecretsUserRoleId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', kvSecretsUserRoleId)
    principalId: func.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output functionHostName string = func.properties.defaultHostName
output functionAppId string = func.id
output functionAppName string = func.name
output principalId string = func.identity.principalId

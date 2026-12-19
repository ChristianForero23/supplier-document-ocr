// =============================================================================
// MODULE: Azure AI Foundry — Hub + Project + OpenAI connection
// =============================================================================
// Azure AI Foundry centralizes building, evaluating and deploying generative AI apps.
//
// ARCHITECTURE:
//   Hub: shared resources and connections.
//   Projects: isolated workspaces that inherit from the Hub.
//   Common usage: Playground, Prompt Flow, evaluations, fine-tuning and Model Catalog.
//
// HUB vs PROJECT:
//   - Hub: governance, networking, permissions and connections.
//   - Project: isolated work on top of the Hub's resources.
//
// MODULE RESOURCES:
//   1. AI Hub
//   2. Hub → Azure OpenAI connection
//   3. AI Project
//
// DEPENDENCIES:
//   - Storage Account ID → artifacts and outputs
//   - Key Vault ID       → Hub secrets
//   - App Insights ID    → monitoring
//   - OpenAI Account     → connection and model usage
// =============================================================================
targetScope = 'resourceGroup'
param hubName string
param projectName string
param location string
param tags object
param storageAccountId string  
param keyVaultId string        
param appInsightsId string     
param openAiName string
param openAiEndpoint string

resource oai 'Microsoft.CognitiveServices/accounts@2023-10-01-preview' existing = {
  name: openAiName
}

// =============================================================================
// AI Foundry Hub
// =============================================================================
resource hub 'Microsoft.MachineLearningServices/workspaces@2024-04-01' = {
  name: hubName
  location: location
  tags: tags
  kind: 'Hub'
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    storageAccount: storageAccountId
    keyVault: keyVaultId
    applicationInsights: appInsightsId
    friendlyName: hubName
    publicNetworkAccess: 'Enabled'
  }
}

// =============================================================================
// Connection: Hub → Azure OpenAI
// =============================================================================
resource openAiConnection 'Microsoft.MachineLearningServices/workspaces/connections@2024-04-01' = {
  parent: hub
  name: 'connection-azure-openai'
  properties: {
    category: 'AzureOpenAI'
    target: openAiEndpoint
    authType: 'ApiKey'
    isSharedToAll: true
    credentials: {
      key: oai.listKeys().key1
    }
    metadata: {
      ApiType: 'Azure'
      ResourceId: oai.id
    }
  }
}

// =============================================================================
// AI Project
// =============================================================================
resource project 'Microsoft.MachineLearningServices/workspaces@2024-04-01' = {
  name: projectName
  location: location
  tags: tags
  kind: 'Project'
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    hubResourceId: hub.id
    friendlyName: projectName
    publicNetworkAccess: 'Enabled'
  }
}

output hubId string      = hub.id
output hubName string    = hub.name
output projectId string  = project.id
output projectName string = project.name

// =============================================================================
// MODULE: Key Vault — Deployment secrets
// =============================================================================
// Centralizes secret creation in Key Vault. Values are obtained
// dynamically at deployment time with ARM functions (listKeys, listAdminKeys),
// without hardcoding credentials.
//
// "existing + listKeys()" PATTERN:
//   1. The resource is referenced with 'existing'.
//   2. Keys are retrieved at deployment time.
//   3. The value is stored as a secret in Key Vault.
//   Apps consume the secrets via a reference:
//     '@Microsoft.KeyVault(secretUri=https://<kv>.vault.azure.net/secrets/<name>/)'
//   or via the SDK with a Managed Identity.
//
// PREREQUISITE — RBAC:
//   The deployment principal needs 'Key Vault Secrets Officer'
//   (or 'Owner') to create secrets.
//   'Key Vault Secrets User' only allows reading.
//
// DEPLOYMENT ORDER:
//   This module must run last, once Search, OpenAI,
//   Deployments and Storage already exist.
//   In main.bicep this is achieved by passing their outputs as parameters.
//
// SECRETS CREATED: 10
//   - 2 from AI Search: endpoint and admin key
//   - 4 from Azure OpenAI: endpoint, api key and deployment names
//   - 2 from ADLS Gen2: account name and account key
//   - 2 fixed values: api version and filesystem name
// =============================================================================
targetScope = 'resourceGroup'

@description('Name of the Key Vault where the secrets are created.')
param keyVaultName string

@description('Name of the Azure AI Search service.')
param searchServiceName string

@description('Name of the Azure OpenAI account.')
param openAiAccountName string

@description('Name of the ADLS Gen2 (Data Lake Storage) account.')
param adlsAccountName string

@description('Name of the chat (LLM) deployment. E.g.: gpt-4-1-mini')
param chatDeploymentName string

@description('Name of the embeddings deployment. E.g.: text-embedding-3-large')
param embeddingDeploymentName string

@description('Azure OpenAI API version used in calls from the apps.')
param openAiApiVersion string = '2024-08-01-preview'

@description('Name of the Data Lake root container (filesystem). Default: landing.')
param dataLakeFilesystemName string = 'landing'

resource kv 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}
// AI Search
resource srch 'Microsoft.Search/searchServices@2022-09-01' existing = {
  name: searchServiceName
}
// Azure OpenAI
resource oai 'Microsoft.CognitiveServices/accounts@2023-10-01-preview' existing = {
  name: openAiAccountName
}
// ADLS Gen2
resource adls 'Microsoft.Storage/storageAccounts@2023-05-01' existing = {
  name: adlsAccountName
}

// =============================================================================
// Secret name (azure-search-endpoint)
// =============================================================================
resource secretSearchEndpoint 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-search-endpoint'
  properties: {
    value: 'https://${srch.name}.search.windows.net'
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-search-api-key)
// =============================================================================
resource secretSearchApiKey 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-search-api-key'
  properties: {
    value: srch.listAdminKeys().primaryKey
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-openai-endpoint)
// =============================================================================
resource secretOpenAiEndpoint 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-openai-endpoint'
  properties: {
    value: oai.properties.endpoint
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-openai-api-key)
// =============================================================================
resource secretOpenAiApiKey 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-openai-api-key'
  properties: {
    value: oai.listKeys().key1
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-openai-deployment-chat)
// =============================================================================
resource secretChatDeploymentName 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-openai-deployment-chat'
  properties: {
    value: chatDeploymentName
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-openai-deployment-embeddings)
// =============================================================================
resource secretEmbeddingDeploymentName 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-openai-deployment-embeddings'
  properties: {
    value: embeddingDeploymentName
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-openai-api-version)
// =============================================================================
resource secretOpenAiApiVersion 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-openai-api-version'
  properties: {
    value: openAiApiVersion
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-datalake-account-name)
// =============================================================================
resource secretAdlsAccountName 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-datalake-account-name'
  properties: {
    value: adls.name
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-datalake-account-key)
// =============================================================================
resource secretAdlsAccountKey 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-datalake-account-key'
  properties: {
    value: adls.listKeys().keys[0].value
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

// =============================================================================
// Secret name (azure-datalake-filesystem-name)
// =============================================================================
resource secretAdlsFilesystemName 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: kv
  name: 'azure-datalake-filesystem-name'
  properties: {
    value: dataLakeFilesystemName
    contentType: 'text/plain'
    attributes: { enabled: true }
  }
}

output searchEndpointSecretUri string     = secretSearchEndpoint.properties.secretUri
output searchApiKeySecretUri string       = secretSearchApiKey.properties.secretUri
output openAiEndpointSecretUri string     = secretOpenAiEndpoint.properties.secretUri
output openAiApiKeySecretUri string       = secretOpenAiApiKey.properties.secretUri
output chatDeploymentSecretUri string     = secretChatDeploymentName.properties.secretUri
output embeddingDeploymentSecretUri string = secretEmbeddingDeploymentName.properties.secretUri
output openAiApiVersionSecretUri string   = secretOpenAiApiVersion.properties.secretUri
output adlsAccountNameSecretUri string    = secretAdlsAccountName.properties.secretUri
output adlsAccountKeySecretUri string     = secretAdlsAccountKey.properties.secretUri
output adlsFilesystemNameSecretUri string = secretAdlsFilesystemName.properties.secretUri

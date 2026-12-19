// =============================================================================
// MODULE: Azure OpenAI — Model deployments
// =============================================================================
// Azure OpenAI — Model deployments
// A deployment is an instance of a model in your account, required to use it.
// It includes:
//   - Deployment name (e.g.: 'gpt-4-1-mini') → used by the apps.
//   - Capacity (TPM) → throughput limit.
//
// MODELS CREATED:
//   - gpt-4.1-mini: chat/completion model. Generates answers in RAG.
//   - text-embedding-3-large: embeddings model. Vectorizes text for ingestion
//     and AI Search queries.
//
// IMPORTANT:
//   - Check the model's regional availability.
//   - Request TPM quota in Azure OpenAI Studio or through support.
//   - Without assigned quota, the deployment fails.
// =============================================================================
targetScope = 'resourceGroup'
param openAiAccountName string

resource oai 'Microsoft.CognitiveServices/accounts@2023-10-01-preview' existing = {
  name: openAiAccountName
}

// =============================================================================
// Deployment: GPT-4.1 Mini (chat/completion model)
// =============================================================================
resource depChat 'Microsoft.CognitiveServices/accounts/deployments@2023-10-01-preview' = {
  parent: oai
  name: 'gpt-4-1-mini'
  properties: {
    model: {
      format: 'OpenAI'
      name: 'gpt-4.1-mini'
    }
  }
  sku: {
    name: 'Standard'
    capacity: 10
  }
}

// =============================================================================
// Deployment: Text Embedding 3 Large (embeddings model)
// =============================================================================
resource depEmb 'Microsoft.CognitiveServices/accounts/deployments@2023-10-01-preview' = {
  parent: oai
  name: 'text-embedding-3-large'  
  dependsOn: [depChat]            
  properties: {
    model: {
      format: 'OpenAI'
      name: 'text-embedding-3-large'
    }
  }
  sku: {
    name: 'Standard'
    capacity: 10
  }
}

output chatDeploymentName string = depChat.name
output embeddingDeploymentName string = depEmb.name

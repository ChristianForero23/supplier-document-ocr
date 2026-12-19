// =============================================================================
// MODULE: Azure OpenAI Account
// =============================================================================
// Azure OpenAI Service provides managed access to OpenAI models
// (GPT, embeddings, DALL-E, Whisper) with enterprise security,
// Microsoft SLA, Azure billing and content filters.
// =============================================================================
targetScope = 'resourceGroup'
param openAiName string
param location string
param tags object

resource oai 'Microsoft.CognitiveServices/accounts@2023-10-01-preview' = {
  name: openAiName
  location: location
  kind: 'OpenAI'
  tags: tags
  sku: {
    name: 'S0'
  }
  properties: {
    publicNetworkAccess: 'Enabled'
    disableLocalAuth: false
  }
}

output openAiId string = oai.id
output openAiEndpoint string = oai.properties.endpoint
output openAiName string = oai.name

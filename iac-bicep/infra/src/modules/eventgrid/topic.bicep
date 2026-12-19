// =============================================================================
// MODULE: Event Grid Topic
// =============================================================================
// Azure Event Grid is Azure's eventing service.
// It implements pub/sub: events are published to a Topic so that one or more
// subscribers can receive and process them.
//
// IN RAG/DATA ARCHITECTURES:
//   It is used, for example, to notify about new files in Storage:
//     1. Storage emits 'BlobCreated'
//     2. Event Grid routes it to the Topic
//     3. The Function App receives it and triggers ingestion
//
// KEY CONCEPTS:
//   - Topic: channel where events are published.
//   - Subscription: connects the Topic to a handler (Function, Logic App, Webhook).
//                   Not created in this module.
//   - Schema: event format. 'EventGridSchema' is Azure's native schema.
//             Alternatives: 'CloudEventSchemaV1_0' and 'CustomInputSchema'.
// =============================================================================
targetScope = 'resourceGroup'
param topicName string
param location string
param tags object

resource topic 'Microsoft.EventGrid/topics@2022-06-15' = {
  name: topicName
  location: location
  tags: tags
  properties: {
    inputSchema: 'EventGridSchema'    
    publicNetworkAccess: 'Enabled'    
    disableLocalAuth: false
  }
}

output topicEndpoint string = topic.properties.endpoint
output topicId string = topic.id
output topicName string = topic.name

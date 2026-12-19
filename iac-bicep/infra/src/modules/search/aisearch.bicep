// =============================================================================
// MODULE: Azure AI Search (formerly Cognitive Search)
// =============================================================================
// Azure AI Search is Azure's enterprise search service.
// In RAG it acts as the "retriever": it stores embeddings and runs
// vector searches to retrieve relevant chunks
// that are then sent to the LLM as context.
//
// SERVICE COMPONENTS:
//   - Indexes   : schema and indexed data for search.
//   - Indexers  : pipelines that read sources (Blob, SQL, Cosmos...) and index them.
//   - Skillsets : cognitive skills (OCR, translation, chunking, embeddings...).
//   - Semantic configuration: settings for semantic search and ranking.
// =============================================================================
targetScope = 'resourceGroup'
param searchServiceName string
param location string
param tags object

@description('Service SKU. Defines the available capacity and features.')
@allowed([
  'free'                 // 1 replica, 1 partition, 50MB storage. Basic testing only.
  'basic'                // up to 3 replicas, 1 partition. Good for dev/poc.
  'standard'             // up to 12 replicas, 12 partitions. Medium production workloads.
  'standard2'            // more capacity than standard. Large production workloads.
  'standard3'            // maximum capacity in the standard family.
  'storage_optimized_l1' // optimized for large data volumes at a lower cost per GB.
  'storage_optimized_l2' // more capacity than l1.
])
param skuName string = 'basic'

@description('Number of replicas. More replicas = higher availability and query throughput.')
@minValue(1)
@maxValue(12)
param replicaCount int = 1      // 1 for dev/poc. In prod a minimum of 2-3 is recommended.

@description('Number of partitions. More partitions = more storage and indexing capacity.')
@minValue(1)
@maxValue(12)
param partitionCount int = 1    // 1 for dev/poc. Increase it if the index exceeds the partition limit.

resource srch 'Microsoft.Search/searchServices@2022-09-01' = {
  name: searchServiceName
  location: location
  tags: tags
  sku: {
    name: skuName
  }
  properties: {
    hostingMode: 'default'
    replicaCount: replicaCount
    partitionCount: partitionCount
    publicNetworkAccess: 'enabled'
    authOptions: {
      apiKeyOnly: {}
    }
    disableLocalAuth: false
    networkRuleSet: {
      ipRules: []
    }
  }
}

output endpoint string = 'https://${srch.name}.search.windows.net'
output searchServiceId string = srch.id
output searchServiceName string = srch.name

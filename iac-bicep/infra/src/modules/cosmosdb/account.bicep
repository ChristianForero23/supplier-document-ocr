// =============================================================================
// MODULE: Azure Cosmos DB for NoSQL — serverless account + database
// =============================================================================
// Azure Cosmos DB for NoSQL is a globally distributed NoSQL database.
// It stores JSON documents with a flexible schema, ideal for heterogeneous data
// and key-based access workloads.
//
// SERVERLESS MODE:
//   Charges per operation instead of provisioning fixed RU/s.
//   ADVANTAGES for dev/poc:
//     - No cost when idle (pay per use).
//     - No upfront capacity planning required.
//   LIMITATIONS:
//     - No guaranteed latency SLA.
//     - No multi-region replication support.
//     - Maximum 1 TB per account.
//   For production with predictable traffic, consider Provisioned Throughput
//   or Autoscale.
// =============================================================================
targetScope = 'resourceGroup'
param accountName string
param location string
param tags object

@description('Name of the NoSQL database created inside the account.')
param databaseName string = 'main'

// =============================================================================
// --- Cosmos DB account (NoSQL, Serverless) ------------------------------------
// kind: 'GlobalDocumentDB' uses the API for NoSQL (JSON documents).
//   Other APIs use other values, but this accelerator works with NoSQL.
//
// capabilities: enables optional features.
//   'EnableServerless' turns on serverless; without it provisioned throughput is used.
//
// consistencyPolicy: defines the default consistency.
//   'Session' is recommended in most scenarios because it balances
//   consistency and performance.
//
// locations: defines the account regions.
//   Serverless uses only one region.
//   failoverPriority: 0 marks the primary region.
//   isZoneRedundant: false disables zone redundancy, suitable for dev/poc.
//
// backupPolicy: defines backups.
//   'Continuous' allows point-in-time restore.
//   'Periodic' is cheaper; it is used here for dev/poc.
resource cosmosAccount 'Microsoft.DocumentDB/databaseAccounts@2024-05-15' = {
  name: accountName
  location: location
  tags: tags
  kind: 'GlobalDocumentDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    capabilities: [
      {
        name: 'EnableServerless'
      }
    ]
    consistencyPolicy: {
      defaultConsistencyLevel: 'Session'
    }
    locations: [
      {
        locationName: location       
        failoverPriority: 0          
        isZoneRedundant: false        
      }
    ]
    backupPolicy: {
      type: 'Periodic'  
      periodicModeProperties: {
        backupIntervalInMinutes: 240      // frequency: every 4 hours (minimum allowed)
        backupRetentionIntervalInHours: 8 // retention: 8 hours (minimum allowed)
        backupStorageRedundancy: 'Local'  // local storage (cheaper for dev/poc)
      }
    }
    enableAutomaticFailover: false    // no automatic failover (requires multi-region)
    publicNetworkAccess: 'Enabled'   // public access enabled (for dev/poc)
    disableLocalAuth: false
    minimalTlsVersion: 'Tls12'
  }
}

resource database 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-05-15' = {
  parent: cosmosAccount
  name: databaseName
  properties: {
    resource: {
      id: databaseName
    }
  }
}

output accountId string = cosmosAccount.id
output accountName string = cosmosAccount.name
output endpoint string = cosmosAccount.properties.documentEndpoint
output databaseName string = database.name

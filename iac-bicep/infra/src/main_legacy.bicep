targetScope = 'subscription'

@description('Short identifier of the company/client. E.g.: fabrikam')
param company string

@description('Short name of the project or workload. E.g.: servicedeskagent')
param project string

@description('Workload type that classifies the purpose of the project.')
@allowed([
  'poc'   // Proof of Concept: quick prototype to validate an idea
  'mvp'   // Minimum Viable Product: first working version
  'app'   // Business application in production
  'plat'  // Shared platform or infrastructure
  'ops'   // Operations / DevOps / internal tooling
  'data'  // Data, analytics or ML projects
  'int'   // Integrations between systems
])
param projectType string

@description('Deployment environment. Controls security and scale settings.')
@allowed([
  'dev'   // Development
  'qa'    // Testing
  'prod'  // Production
])
param environment string

@description('3-digit enumerator to distinguish instances of the same resource. E.g.: 001, 002')
@minLength(3)
@maxLength(3)
param enumerator string

@description('Azure region where the resources are created. E.g.: eastus, brazilsouth, eastus2')
param location string

@description('Map of tags applied to all resources. They make cost management and governance easier.')
param tags object

// =============================================================================
// VARIABLES
// =============================================================================
var rgName              = toLower('rg-${company}-${project}-${projectType}-${environment}-${enumerator}')
var storageAccountName  = 'dlsfabrikamsdapocdev001'
var logicAppReceiveName = toLower('logic-${company}-${project}-receive-${projectType}-${environment}-${enumerator}')
var logicAppNotifyName  = toLower('logic-${company}-${project}-notify-${projectType}-${environment}-${enumerator}')

// =============================================================================
// RESOURCE GROUP
// =============================================================================
resource rg 'Microsoft.Resources/resourceGroups@2024-11-01' = {
  name: rgName
  location: location
  tags: tags
}

// =============================================================================
// STORAGE ACCOUNT
// =============================================================================
module stg 'modules/storage/account.bicep' = {
  name: 'deploy-${storageAccountName}'
  scope: resourceGroup(rg.name)
  dependsOn: [rg]
  params: {
    storageAccountName: storageAccountName
    location: location
    tags: tags
    containerNames: ['landing', 'silver', 'bronze', 'gold', 'quarentine']
    isHnsEnabled: true
  }
}

// =============================================================================
// LOGIC APP - RECEIVE EMAILS
// =============================================================================
module logicAppReceive 'modules/logicapp/logicapp.bicep' = {
  name: 'deploy-${logicAppReceiveName}'
  scope: resourceGroup(rgName)
  dependsOn: [rg]
  params: {
    logicAppName: logicAppReceiveName
    location: location
    tags: tags
  }
}

// =============================================================================
// LOGIC APP - SEND NOTIFICATIONS
// =============================================================================
module logicAppNotify 'modules/logicapp/logicapp.bicep' = {
  name: 'deploy-${logicAppNotifyName}'
  scope: resourceGroup(rgName)
  dependsOn: [rg]
  params: {
    logicAppName: logicAppNotifyName
    location: location
    tags: tags
  }
}

// =============================================================================
// OUTPUTS
// =============================================================================
output resourceGroupName string     = rg.name
output storageName string           = storageAccountName
output storageAccountId string      = stg.outputs.storageAccountId
output logicAppReceiveName string   = logicAppReceive.outputs.logicAppName
output logicAppReceiveId string     = logicAppReceive.outputs.logicAppId
output logicAppNotifyName string    = logicAppNotify.outputs.logicAppName
output logicAppNotifyId string      = logicAppNotify.outputs.logicAppId

targetScope = 'resourceGroup'

@description('Short identifier of the company/client. E.g.: fabrikam')
param company string

@description('Short name of the project or workload. E.g.: servicedeskagent')
param project string

@description('Workload type that classifies the purpose of the project.')
@allowed([
  'poc'
  'mvp'
  'app'
  'plat'
  'ops'
  'data'
  'int'
])
param projectType string

@description('Deployment environment. Controls security and scale settings.')
@allowed([
  'dev'
  'qa'
  'prod'
])
param environment string

@description('3-digit enumerator to distinguish instances of the same resource. E.g.: 001, 002')
@minLength(3)
@maxLength(3)
param enumerator string

@description('Azure region where the resources are created. E.g.: eastus, brazilsouth, eastus2')
param location string = resourceGroup().location

@description('Map of tags applied to all resources.')
param tags object

// =============================================================================
// VARIABLES
// =============================================================================
var storageAccountName     = 'adlsfabrikamsdapocdev001'
var logicAppReceiveName    = toLower('logic-${company}-${project}-receive-${projectType}-${environment}-${enumerator}')
var logicAppNotifyName     = toLower('logic-${company}-${project}-notify-${projectType}-${environment}-${enumerator}')
var logicAppSharePointName = toLower('logic-${company}-${project}-sharepoint-${projectType}-${environment}-${enumerator}')
var keyVaultName           = toLower('kv-${company}-sda-${environment}-${enumerator}')

// =============================================================================
// STORAGE ACCOUNT
// =============================================================================
module stg 'modules/storage/account.bicep' = {
  name: 'deploy-${storageAccountName}'
  params: {
    storageAccountName: storageAccountName
    location: location
    tags: tags
    containerNames: ['landing', 'silver', 'bronze', 'gold', 'quarentine', 'consolidated']
    isHnsEnabled: true
  }
}

// =============================================================================
// KEY VAULT
// =============================================================================
module kv 'modules/keyvault/keyvault.bicep' = {
  name: 'deploy-${keyVaultName}'
  params: {
    keyVaultName: keyVaultName
    location: location
    tags: tags
    softDeleteRetentionInDays: 7
  }
}

// =============================================================================
// LOGIC APP - RECEIVE EMAILS
// =============================================================================
module logicAppReceive 'modules/logicapp/logicapp.bicep' = {
  name: 'deploy-${logicAppReceiveName}'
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
  params: {
    logicAppName: logicAppNotifyName
    location: location
    tags: tags
  }
}

// =============================================================================
// LOGIC APP - SHAREPOINT (daily batch)
// Uploads the Gold Excel file and the consolidated PDFs to SharePoint once a day
// =============================================================================
module logicAppSharePoint 'modules/logicapp/logicapp.bicep' = {
  name: 'deploy-${logicAppSharePointName}'
  params: {
    logicAppName: logicAppSharePointName
    location: location
    tags: tags
  }
}

// =============================================================================
// OUTPUTS
// =============================================================================
output storageName         string = storageAccountName
output storageAccountId    string = stg.outputs.storageAccountId
output keyVaultName        string = kv.outputs.keyVaultName
output keyVaultId          string = kv.outputs.keyVaultId
output logicAppReceiveName  string = logicAppReceive.outputs.logicAppName
output logicAppReceiveId    string = logicAppReceive.outputs.logicAppId
output logicAppNotifyName   string = logicAppNotify.outputs.logicAppName
output logicAppNotifyId     string = logicAppNotify.outputs.logicAppId
output logicAppSharePointName string = logicAppSharePoint.outputs.logicAppName
output logicAppSharePointId   string = logicAppSharePoint.outputs.logicAppId

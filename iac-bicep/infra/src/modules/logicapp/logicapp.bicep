@description('Name of the Logic App')
param logicAppName string

@description('Location of the Logic App')
param location string = resourceGroup().location

@description('Tags applied to the resource')
param tags object = {}

@description('Whether the managed identity is enabled')
param enableManagedIdentity bool = true

@description('Initial state of the workflow')
@allowed([
  'Enabled'
  'Disabled'
])
param state string = 'Disabled'

@description('Logic App workflow definition')
param definition object = {
  '$schema': 'https://schema.management.azure.com/providers/Microsoft.Logic/schemas/2016-06-01/workflowdefinition.json#'
  contentVersion: '1.0.0.0'
  parameters: {}
  triggers: {
    manual: {
      type: 'Request'
      kind: 'Http'
      inputs: {
        schema: {}
      }
    }
  }
  actions: {}
  outputs: {}
}

@description('Workflow runtime parameters')
param workflowParameters object = {}

resource logicApp 'Microsoft.Logic/workflows@2019-05-01' = {
  name: logicAppName
  location: location
  tags: tags
  identity: enableManagedIdentity ? {
    type: 'SystemAssigned'
  } : null
  properties: {
    state: state
    definition: definition
    parameters: workflowParameters
  }
}

output logicAppId string = logicApp.id
output logicAppName string = logicApp.name

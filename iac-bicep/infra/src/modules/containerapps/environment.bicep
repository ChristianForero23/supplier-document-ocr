// =============================================================================
// MODULE: Container Apps Environment
// =============================================================================
// The Container Apps Environment is the shared runtime environment for
// one or more Container Apps. It is the equivalent of a managed "cluster":
// Azure manages the control plane (the underlying Kubernetes) transparently.
// =============================================================================
targetScope = 'resourceGroup'
param environmentName string
param location string
param tags object
param logWorkspaceName string

resource law 'Microsoft.OperationalInsights/workspaces@2023-09-01' existing = {
  name: logWorkspaceName
}

// --- Container Apps Environment ----------------------------------------------
// appLogsConfiguration: defines the destination of system and app logs.
//   destination: 'log-analytics' sends the logs to the Log Analytics Workspace.
//   customerId: workspace ID that identifies the destination.
//   sharedKey: workspace key used to authenticate log delivery.
//     law.listKeys() uses the resource reference recommended by the linter.
//     .primarySharedKey gets the primary key.
resource env 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: environmentName
  location: location
  tags: tags
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: law.properties.customerId
        sharedKey: law.listKeys().primarySharedKey
      }
    }
  }
}

output environmentId string = env.id
output environmentName string = env.name

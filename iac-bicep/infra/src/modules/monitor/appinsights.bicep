// =============================================================================
// MODULE: Application Insights (workspace-based)
// =============================================================================
// Application Insights is Azure's APM (Application Performance Monitoring)
// service. It monitors applications in real time: requests, exceptions,
// dependencies, response times, availability and usage.
// =============================================================================
targetScope = 'resourceGroup'
param appInsightsName string
param location string
param tags object
param workspaceResourceId string

resource appi 'Microsoft.Insights/components@2020-02-02' = {
  name: appInsightsName
  location: location
  kind: 'web'
  tags: tags
  properties: {
    Application_Type: 'web'
    WorkspaceResourceId: workspaceResourceId
  }
}

output connectionString string = appi.properties.ConnectionString
output instrumentationKey string = appi.properties.InstrumentationKey
output appInsightsId string = appi.id

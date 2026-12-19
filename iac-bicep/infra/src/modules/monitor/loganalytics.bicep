// =============================================================================
// MODULE: Log Analytics Workspace
// =============================================================================
// Log Analytics centralizes observability in Azure.
// It receives logs and metrics from different services and stores them in tables
// that can be queried with KQL (Kusto Query Language).
//
// It is the foundation of monitoring because:
//   - Application Insights (workspace-based) uses it as its backend.
//   - Azure Monitor, Defender for Cloud and Sentinel write to it.
//   - It allows querying data from several services in a single place.
//
// DATA FLOW:
//   Service (App, Function, etc.)
//     --> sends logs/metrics
//     --> Log Analytics Workspace
//     --> queried with KQL or dashboards (Workbooks, Grafana, etc.)
// =============================================================================
targetScope = 'resourceGroup'
param workspaceName string
param location string
param tags object

@description('Log retention days. Minimum 30, maximum 730. More days = higher cost.')
@minValue(30)
@maxValue(730)
param retentionInDays int = 30

resource law 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: workspaceName
  location: location
  tags: tags
  properties: {
    retentionInDays: retentionInDays
    sku: {
      name: 'PerGB2018'
    }
  }
}

output workspaceId string = law.id
output workspaceName string = law.name

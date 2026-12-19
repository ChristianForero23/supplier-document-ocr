// =============================================================================
// MODULE: App Service Plan (Linux)
// =============================================================================
// The App Service Plan is the underlying compute resource for App Service and
// Azure Functions on dedicated plans. It defines:
//   - How many VMs (workers) are used
//   - The size (CPU, RAM) of each VM
//   - The operating system (Windows or Linux)
//   - The billing model (consumption, dedicated, premium, etc.)
// =============================================================================
targetScope = 'resourceGroup'
param planName string
param location string
param tags object

@description('Plan SKU. Determines capacity and cost. E.g.: B1 (dev), P1v3 (prod).')
param skuName string

resource asp 'Microsoft.Web/serverfarms@2023-12-01' = {
  name: planName
  location: location
  tags: tags
  kind: 'linux'
  sku: {
    name: skuName
  }
  properties: {
    reserved: true  // REQUIRED for Linux. Without it the plan would be Windows.
  }
}

output planId string = asp.id
output planName string = asp.name

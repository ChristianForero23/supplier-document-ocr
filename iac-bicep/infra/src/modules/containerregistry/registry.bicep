// =============================================================================
// MODULE: Azure Container Registry (ACR)
// =============================================================================
// Azure Container Registry is Azure's private container image registry
// service. It stores and manages Docker images and OCI artifacts.
//
// CREDENTIAL-FREE AUTHENTICATION:
//   adminUserEnabled: false → disables the registry admin user.
//   Instead, access is controlled with Azure roles:
//     - AcrPull  : allows docker pull (needed by the Container App)
//     - AcrPush  : allows docker push (needed by the CI/CD pipeline)
//     - AcrDelete: allows deleting images
//   The AcrPull role is assigned in the containerapps/app.bicep module.
// =============================================================================
targetScope = 'resourceGroup'
param registryName string
param location string
param tags object

@description('Registry SKU. Basic for dev/poc, Standard for teams, Premium for prod.')
@allowed([
  'Basic'
  'Standard'
  'Premium'
])
param skuName string = 'Basic'

resource acr 'Microsoft.ContainerRegistry/registries@2023-07-01' = {
  name: registryName
  location: location
  tags: tags
  sku: {
    name: skuName
  }
  properties: {
    adminUserEnabled: false          // no admin user; authentication via Managed Identity + roles
    publicNetworkAccess: 'Enabled'   // public access (acceptable for dev/poc)
  }
}

output acrId string = acr.id
output acrLoginServer string = acr.properties.loginServer
output acrName string = acr.name

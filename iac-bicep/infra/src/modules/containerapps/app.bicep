// =============================================================================
// MODULE: Azure Container App + AcrPull role
// =============================================================================
// Azure Container Apps is the PaaS service for running containers without managing
// infrastructure. It scales automatically (including down to zero replicas when there
// is no traffic), which makes it cheap for dev/poc and efficient for prod.
//
// DIFFERENCE FROM AKS:
//   AKS   = Kubernetes cluster that YOU manage (control plane, nodes, upgrades).
//   Container Apps = Kubernetes managed by Azure; you only deploy the app.
//
// IMAGE FLOW (with Managed Identity):
//   CI/CD pipeline → docker push → ACR (cracmeaciacpocdev001.azurecr.io)
//                                        ↓
//                              Container App pulls
//                              using its Managed Identity
//                              (AcrPull role assigned in this module)
//
// INITIAL IMAGE (placeholder):
//   'mcr.microsoft.com/azuredocs/containerapps-helloworld:latest' is used
//   as the bootstrap image. Replace it with the real image via:
//     az containerapp update --name <name> --image <acr>.azurecr.io/<repo>:<tag>
//   Or via the CI/CD pipeline.
// =============================================================================

targetScope = 'resourceGroup'
param appName string
param location string
param tags object
param environmentId string 
param acrName string

var acrPullRoleId = '7f951dda-4ed3-4680-a7ca-43fe172d538d'
resource acr 'Microsoft.ContainerRegistry/registries@2023-07-01' existing = {
  name: acrName
}

// --- Container App -----------------------------------------------------------
// identity.type: 'SystemAssigned' creates a Managed Identity for the resource.
// Its principalId is then used to assign AcrPull on the ACR.
//
// configuration.registries: defines where images are pulled from.
//   server  : ACR login server.
//   identity: 'system' uses the Managed Identity and avoids credentials.
//
// configuration.ingress: exposes the app.
//   external  : true makes it reachable from the internet.
//   targetPort: 80; change it if the container uses another port.
//
// template.containers: defines the app containers.
//   image           : placeholder image; replace it with the real ACR image.
//   resources.cpu   : 0.25 vCPU, recommended minimum for dev/poc.
//   resources.memory: 0.5 Gi, minimum for that CPU.
//
// template.scale: controls autoscaling.
//   minReplicas: 0 allows scaling to zero to save money when idle.
//   maxReplicas: 3 caps the instances; adjust according to load.
resource app 'Microsoft.App/containerApps@2024-03-01' = {
  name: appName
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'  // Managed Identity: allows authenticating against ACR without credentials
  }
  properties: {
    environmentId: environmentId
    configuration: {
      ingress: {
        external: true    // reachable from the internet (false = only inside the environment)
        targetPort: 80    // container port. Change it if your app listens on another port.
      }
    }
    template: {
      containers: [
        {
          name: appName
          // Microsoft placeholder image. Replace it with the real ACR image:
          //   <acrLoginServer>/<repository>:<tag>
          // E.g.: cracmeaciacpocdev001.azurecr.io/my-api:latest
          image: 'mcr.microsoft.com/azuredocs/containerapps-helloworld:latest'
          resources: {
            cpu: json('0.25')
            memory: '0.5Gi'
          }
        }
      ]
      scale: {
        minReplicas: 0
        maxReplicas: 3
      }
    }
  }
}

// --- Role Assignment: AcrPull ------------------------------------------------
// Assigns the AcrPull role on the Container Registry (scope: acr).
// name: guid(acr.id, app.id, acrPullRoleId) — deterministic GUID (idempotent).
// principalId: app.identity.principalId — Managed Identity of the Container App.
// principalType: 'ServicePrincipal' — principal in Azure AD.
resource acrPullAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: acr
  name: guid(acr.id, app.id, acrPullRoleId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', acrPullRoleId)
    principalId: app.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output appFqdn string = app.properties.configuration.ingress.fqdn
output appId string = app.id
output appName string = app.name
output principalId string = app.identity.principalId

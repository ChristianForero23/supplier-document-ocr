// =============================================================================
// MODULE: Azure Email Communication Services + Azure Managed Domain
// =============================================================================
// Azure Email Communication Services is Azure's email sending service,
// integrated with Azure Communication Services.
// It lets applications send transactional emails (confirmations, notifications, alerts)
// without managing their own mail infrastructure.
//
// COMPONENTS CREATED:
//   1. Email Communication Service (Microsoft.Communication/emailServices)
//      - Email service container. Requires location: 'global'.
//      - Physical storage is chosen with 'dataLocation'.
//   2. Azure Managed Domain (Microsoft.Communication/emailServices/domains)
//      - Azure-managed domain: <uid>.azurecomm.net
//      - domainManagement: 'AzureManaged' → Azure manages DNS and verification.
//      - The resource name MUST literally be 'AzureManagedDomain'.
//      - Ready to use immediately; no need to verify your own domains.
//
// CUSTOM DOMAIN (BYOD — Bring Your Own Domain):
//   If the project needs to send from @yourcompany.com instead of @azurecomm.net,
//   replace the 'domain' resource with one using domainManagement: 'CustomerManaged'
//   and add the TXT/SPF/DKIM records to the domain's DNS.
//   This requires a manual verification step outside this template.
// =============================================================================
targetScope = 'resourceGroup'
param emailServiceName string
param tags object

@description('Geographic region for email data storage.')
@allowed(['United States', 'Europe', 'Australia', 'United Kingdom'])
param dataLocation string = 'United States'

resource emailService 'Microsoft.Communication/emailServices@2023-04-01' = {
  name: emailServiceName
  location: 'global'
  tags: tags
  properties: {
    dataLocation: dataLocation
  }
}

resource domain 'Microsoft.Communication/emailServices/domains@2023-04-01' = {
  parent: emailService  
  name: 'AzureManagedDomain'  
  location: 'global'
  tags: tags
  properties: {
    domainManagement: 'AzureManaged'  
    userEngagementTracking: 'Disabled'  
  }
}

output emailServiceId string = emailService.id
output emailServiceName string = emailService.name
output domainId string = domain.id
output domainName string = domain.properties.mailFromSenderDomain

// =============================================================================
// MODULE: Azure Communication Services (ACS)
// =============================================================================
// Azure Communication Services is Azure's communications platform.
// It provides APIs for SMS, chat, voice/video and email.
//
// THIS MODULE:
//   Creates the ACS account and links it to an Email Communication
//   Services domain (from the 'email.bicep' module) to enable sending email.
//
// RELATIONSHIP WITH EMAIL COMMUNICATION SERVICES:
//   - Email Communication Services (ECS): email-focused service.
//     Manages domains, senders and SMTP/DNS configuration.
//   - Communication Services (ACS): general communications platform.
//     To send email, ACS must link an ECS domain through
//     'linkedDomains'.
// =============================================================================
targetScope = 'resourceGroup'
param serviceName string
param tags object

@description('Resource ID of the Email Communication Services domain to link to.')
param linkedEmailDomainId string

@description('Geographic region for ACS data storage.')
@allowed(['United States', 'Europe', 'Australia', 'United Kingdom'])
param dataLocation string = 'United States'

resource communicationService 'Microsoft.Communication/communicationServices@2023-04-01' = {
  name: serviceName
  location: 'global'
  tags: tags
  properties: {
    dataLocation: dataLocation
    linkedDomains: [
      linkedEmailDomainId
    ]
  }
}

output serviceId string   = communicationService.id
output serviceName string = communicationService.name
output hostName string    = communicationService.properties.hostName

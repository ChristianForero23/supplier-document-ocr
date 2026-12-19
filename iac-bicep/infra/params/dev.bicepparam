using '../src/main.bicep'

// =============================================================================
// RESOURCE NAMES
// =============================================================================
//   Resource Group  : rg-fabrikam-servicedeskagent-poc-dev-001
//   Storage Account : dlsfabrikamsdapocdev001
//   Logic App       : logic-fabrikam-servicedeskagent-poc-dev-001
// =============================================================================
param company     = 'fabrikam'
param project     = 'servicedeskagent'
param projectType = 'poc'
param environment = 'dev'
param enumerator  = '001'
param location    = 'eastus2'

// =============================================================================
// TAGS
// =============================================================================
param tags = {
  Company:     'Fabrikam'
  Project:     'servicedeskagent'
  Type:        'poc'
  Environment: 'dev'
  Owner:       'IA-Team'
  CostCenter:  'tst'
}

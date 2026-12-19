## 🚀🤖 Azure ACME IaC Accelerator

An Infrastructure as Code (IaC) accelerator based on Azure Bicep that provisions, in a standardized and repeatable way, a complete stack of Azure services for AI, RAG and cloud-native application projects. It lets you start from an opinionated template with best practices for CAF *(Cloud Adoption Framework)* naming, security, observability and automation, drastically reducing the time needed to kick off new projects.

For more details on the `infra/` structure, deployed resources and deployment commands with the Azure CLI, also see the `infra/README.md` file.

-----------------------------------------------------------------------------------------------

- ## 📚 Implementation guide (how to use the accelerator in your project):
    The following steps explain how to take this accelerator and adapt it to provision the infrastructure of a new project in Azure using Bicep and IaC.

    ## ✅ Prerequisites

    Before you start, make sure you have the following:

    ```bash
    # 1. Azure CLI installed and up to date
    az --version         # version 2.50+ recommended
    az bicep version     # if missing: az bicep install

    # 2. Authenticated in Azure
    az login

    # 3. Active subscription selected
    az account show      # check that it points to the correct subscription
    az account set --subscription "<SUBSCRIPTION_ID>"
    ```

    ## 🛠️ Permissions to request from the client on the subscription
    - Contributor               (to create resources)
    - User Access Administrator (for role assignments: AcrPull, Key Vault Secrets User)
    - Key Vault Secrets Officer (to write secrets to the KV during the deployment)
    
    > - The **Owner** role includes all three. If you use separate roles, assign all three to the deployment SP.
    > - **Azure OpenAI quota:** Check that the chosen region has available quota
    > for the `gpt-4.1-mini` and `text-embedding-3-large` models before deploying.
    > You can check it in: Azure Portal > Cognitive Services > Quotas.
    ---
    
    ## 🎯 Included services
    | Layer | Services |
    |---|---|
    | Data | ADLS Gen2 (Data Lake), Blob Storage |
    | Monitoring | Log Analytics Workspace, Application Insights |
    | Compute | App Service Plan, Web App, Function App |
    | AI | Azure OpenAI (gpt-4.1-mini + text-embedding-3-large), AI Search, DocumentIntelligence |
    | Orchestration | Event Grid Topic |
    | Security | Key Vault, Managed Identities (SystemAssigned), RBAC roles, auto-generated secrets |
    | AI Foundry | Hub + Project + OpenAI connection |
    | Database | Cosmos DB for NoSQL (Serverless) |
    | Containers | Container Registry, Container Apps Environment, Container App |
    | Communications | Email Communication Services, Azure Communication Services |

    ## 🙋 Included identities and RBAC roles
    The accelerator provisions identities and permissions without hardcoded credentials:
    | Identity | Role | Scope | Purpose |
    |---|---|---|---|
    | Web App (SystemAssigned) | `AcrPull` | Container Registry | Pull Docker images without credentials |
    | Web App (SystemAssigned) | `Key Vault Secrets User` | Key Vault | Read secrets (get + list) |
    | Function App (SystemAssigned) | `AcrPull` | Container Registry | Pull Docker images without credentials |
    | Function App (SystemAssigned) | `Key Vault Secrets User` | Key Vault | Read secrets (get + list) |
    | Container App (SystemAssigned) | `AcrPull` | Container Registry | Pull Docker images without credentials |

    ## 📋 Secrets automatically generated in Key Vault
    The `keyvault/secrets.bicep` module creates 10 secrets at deployment time using `listKeys()` / `listAdminKeys()`:

    | Secret name | Source |
    |---|---|
    | `azure-search-endpoint` | AI Search service URL |
    | `azure-search-api-key` | AI Search admin key |
    | `azure-openai-endpoint` | Azure OpenAI endpoint |
    | `azure-openai-api-key` | Azure OpenAI API key |
    | `azure-openai-deployment-chat` | Chat deployment name |
    | `azure-openai-deployment-embeddings` | Embeddings deployment name |
    | `azure-openai-api-version` | API version (`2024-08-01-preview`) |
    | `azure-datalake-account-name` | ADLS Gen2 account name |
    | `azure-datalake-account-key` | ADLS Gen2 access key |
    | `azure-datalake-filesystem-name` | Root container name (`landing`) |

    ## ⚡ Resource naming
    All names are generated automatically following the
    [Microsoft CAF abbreviations](https://learn.microsoft.com/es-es/azure/cloud-adoption-framework/ready/azure-best-practices/resource-abbreviations)
    with the pattern `{abbreviation}-{company}-{project}-{projectType}-{environment}-{enumerator}`.

    ### Abbreviations and resource names table
    The following table shows the names generated with the sample values from `params/dev.bicepparam`
    (`company=acme`, `project=aciac`, `projectType=poc`, `environment=dev`, `enumerator=001`):
    | Resource | Generated name (dev example) | CAF abbreviation |
    |---|---|---|
    | Resource Group | `rg-acme-aciac-poc-dev-001` | `rg` |
    | Data Lake Storage (ADLS Gen2) | `dlsacmeaciacpocdev001` | `dls` |
    | Storage Account (Blob, AI Foundry) | `stacmeaciacpocdev001` | `st` |
    | Log Analytics Workspace | `log-acme-aciac-poc-dev-001` | `log` |
    | Application Insights | `appi-acme-aciac-poc-dev-001` | `appi` |
    | Azure AI Search | `srch-acme-aciac-poc-dev-001` | `srch` |
    | Event Grid Topic | `evgt-acme-aciac-poc-dev-001` | `evgt` |
    | App Service Plan | `asp-acme-aciac-poc-dev-001` | `asp` |
    | Web App | `app-acme-aciac-poc-dev-001` | `app` |
    | Function App | `func-acme-aciac-poc-dev-001` | `func` |
    | Azure OpenAI | `oai-acme-aciac-poc-dev-001` | `oai` |
    | Key Vault | `kv-acme-aciac-poc-dev-001` | `kv` |
    | AI Foundry Hub | `hub-acme-aciac-poc-dev-001` | `hub` |
    | AI Foundry Project | `proj-acme-aciac-poc-dev-001` | `proj` |
    | Cosmos DB for NoSQL | `cosmos-acme-aciac-poc-dev-001` | `cosmos` |
    | Container Registry | `cracmeaciacpocdev001` | `cr` |
    | Container Apps Environment | `cae-acme-aciac-poc-dev-001` | `cae` |
    | Container App | `ca-acme-aciac-poc-dev-001` | `ca` |
    | Azure AI Document Intelligence | `di-acme-aciac-poc-dev-001` | `di` |
    | Email Communication Services | `ecs-acme-aciac-poc-dev-001` | `ecs` |
    | Azure Communication Services | `acs-acme-aciac-poc-dev-001` | `acs` |
    > **Note on Storage Accounts and Data Lake:** Names do not allow hyphens and are limited to 24 characters.
    > `dls` = ADLS Gen2 (Hierarchical Namespace enabled, for data).
    > `st` = classic Blob Storage (no HNS, required by AI Foundry Hub).
    
    ---
    ## 📌 Step 1 — Copy the accelerator
    The recommended approach is to clone and copy the IaC accelerator; its structure is shown below:

    ```
    infra/
    ├─ src/
    │  ├─ main.bicep              # Adapt it: remove the modules you do not need (see Step 2)
    │  └─ modules/                # Do not modify (reusable modules, do not touch)
    │     ├─ appservice/
    │     ├─ appservice/
    │     ├─ communication/
    │     ├─ documentintelligence/
    │     ├─ containerapps/
    │     ├─ containerregistry/
    │     ├─ cosmosdb/
    │     ├─ eventgrid/
    │     ├─ foundry/
    │     ├─ function/
    │     ├─ keyvault/
    │     ├─ monitor/
    │     ├─ search/
    │     └─ storage/
    └─ params/
    └─ dev.bicepparam           # Adapt it: your project values + params of the modules you keep
    ```
    
    ---
    ## 📌 Step 2 — Identify which resources your project needs
    Not every project requires the full stack. Before configuring the parameters,
    review the following table and decide which services you need. Those you do not need must
    be removed from `main.bicep` **to avoid creating unnecessary resources and incurring unneeded costs**.

    | # | Service | Module | Needed when... | Depends on |
    |---|---|---|---|---|
    | 1 | Resource Group | — | **Always required** | — |
    | 2 | Log Analytics | `monitor/loganalytics.bicep` | **Always required** (monitoring foundation) | — |
    | 3 | Application Insights | `monitor/appinsights.bicep` | You need app telemetry or AI Foundry Hub | Log Analytics |
    | 4 | ADLS Gen2 (Data Lake) | `storage/account.bicep` | You need a data store or a Function App | — |
    | 5 | Blob Storage (Hub) | `storage/account.bicep` | You use AI Foundry Hub | — |
    | 6 | Key Vault | `keyvault/keyvault.bicep` | You use AI Foundry Hub or need secret management | — |
    | 7 | AI Search | `search/aisearch.bicep` | You implement a RAG pattern / vector search | — |
    | 8 | Event Grid | `eventgrid/topic.bicep` | You need an event pipeline (e.g.: new files in Storage) | — |
    | 9 | App Service Plan | `appservice/plan.bicep` | You use a Web App or Function App | — |
    | 10 | Web App | `appservice/webapp.bicep` | You need a frontend or API on App Service | App Service Plan, Container Registry, Key Vault |
    | 11 | Function App | `function/functionapp.bicep` | You need background processing / triggers | App Service Plan, ADLS Gen2, App Insights, Container Registry, Key Vault |
    | 12 | Azure OpenAI Account | `foundry/openai-account.bicep` | You use Azure LLM or embedding models | — |
    | 13 | OpenAI Deployments | `foundry/deployments.bicep` | You use an Azure OpenAI Account | OpenAI Account |
    | 14 | AI Foundry Hub + Project | `foundry/hub.bicep` | You need the AI Foundry portal or AI experiments | Blob Storage, Key Vault, App Insights, OpenAI |
    | 15 | Cosmos DB for NoSQL | `cosmosdb/account.bicep` | You need a JSON document / NoSQL database | — |
    | 16 | Container Registry | `containerregistry/registry.bicep` | You use your own Docker images or a Web App / Function App with Managed Identity | — |
    | 17 | Container Apps Environment | `containerapps/environment.bicep` | You deploy Container Apps | Log Analytics |
    | 18 | Container App | `containerapps/app.bicep` | You have a containerized workload | Container Apps Environment, Container Registry |
    | 19 | Azure AI Document Intelligence | `documentintelligence/account.bicep` | You extract text/data from documents (PDFs, images, forms) | — |
    | 20 | Email Communication Services | `communication/email.bicep` | You need to send transactional emails from the app | — |
    | 21 | Azure Communication Services | `communication/services.bicep` | You need the ACS platform (email, SMS, chat, voice) | Email Communication Services |
    | 22 | KV Secrets | `keyvault/secrets.bicep` | Whenever you use Key Vault + Search + OpenAI + ADLS (generates the secrets automatically) | Key Vault, AI Search, OpenAI Account, OpenAI Deployments, ADLS Gen2 |

    ### How to remove a module from main.bicep

    For each module you do not need, remove **four things** in `main.bicep`:

    1. The resource name **variable** (`// VARIABLES` section)
    2. The whole **`module` block**
    3. The **`output`(s)** that reference that module (`// OUTPUTS` section)
    4. The **`param`** in main.bicep if only that module used it — and remove it from the `.bicepparam` too.

    If another module receives an output of the module you are removing as input, you must update
    that dependent module by removing the affected param from its call in main.bicep.

    > After editing, run `az bicep build --file infra/src/main.bicep` to confirm
that no broken references remain.
    
    ---
    ## 📌 Step 3 — Create the parameter file for your project

    Edit `infra/params/dev.bicepparam` with your project values.
    If you removed modules in the previous step, also remove their params from the file.

    ### 3.1 — Creating Dev-QA-Prod environments

    ```bash
    # If you are going to create a new dev environment:
    cp infra/params/dev.bicepparam infra/params/dev.bicepparam

    # For a qa or prod environment, create an additional file:
    cp infra/params/dev.bicepparam infra/params/qa.bicepparam
    cp infra/params/dev.bicepparam infra/params/prod.bicepparam
    ```

    ### 3.2 — Edit the 5 identity parameters

    Open `infra/params/dev.bicepparam` and adjust these values:

    ```bicep
    param company    = '<company-initials>'   // E.g.: 'msft', 'akt', 'acme'
    param project   = '<project-code>'     // E.g.: 'crm', 'rag', 'portal'
    param projectType       = '<projectType-workload>'       // poc | mvp | app | plat | ops | data | int
    param environment    = '<environment>'             // dev | qa | prod
    param enumerator = '001'                   // first instance: 001, second: 002, etc.
    param location   = '<azure-region>'        // E.g.: 'eastus', 'brazilsouth', 'westeurope'
                                            // IMPORTANT: must support Azure OpenAI
    ```

    > **Global uniqueness:** The names of App Service, Function App, Key Vault, AI Search,
    > OpenAI and Container Registry must be unique across all of Azure (they are part of public endpoints).
    > If the deployment fails because of a duplicate name, change `company`, `project` or increment `enumerator`.

    ### 3.3 — Adjust the SKUs per environment

    ```bicep
    // For dev/poc (low cost):
    param appServiceSku   = 'B1'
    param searchSkuName   = 'basic'
    param linuxFxVersion  = 'PYTHON|3.11'   // or 'NODE|20-lts', 'DOTNETCORE|8.0', etc.
    param logRetentionDays = 30

    // For prod (higher availability):
    param appServiceSku   = 'P1v3'
    param searchSkuName   = 'standard'
    param logRetentionDays = 90
    ```

    ### 3.4 — Update the tags

    ```bicep
    param tags = {
    Company:     '<company>'       // resource owner
    Project:     '<project>'      // project name
    Type:        '<projectType>'          // workload projectType
    Environment: '<environment>'       // dev / qa / prod
    Owner:       '<team>'        // responsible team or person
    CostCenter:  '<cost-center>'  // for billing allocation
    }
    ```
    
    ### 3.5 — Configure deploy.sh

    ```bash
    #1. Open the deploy.sh file and set the following values:

    INFRA_PARAM_FILE="infra/params/dev.bicepparam"
    INFRA_MAIN_BICEP="infra/src/main.bicep"

    #2. Save the file so you can launch the provisioning.
    ```

    ---
    ## 📌 Step 4 — Automatic execution

    ```bash
    # 1. Open VS CODE

    # 2. Switch to BASH at the top of the VS CODE terminal

    # 3. Run ./deploy.sh

    # 4. Wait until the infrastructure is provisioned.
    ```
    ---

    ## 📌 Step 5 (Manual process) — Validate the template (without touching Azure)
    ### 5.1 — Build (detects syntax errors)

    ```bash
    # Pattern:
    az bicep build --file infra/src/main.bicep

    # No errors = ready to continue. Linter warnings are informational.
    ```

    ### 5.2 — What-If (simulates the deployment)

    ```bash
    # Pattern:
    az deployment sub what-if \
    --location <location> \
    --template-file infra/src/main.bicep \
    --parameters infra/params/<environment>.bicepparam

    # Example (acme/aciac/poc/dev/001 — eastus):
    az deployment sub what-if \
    --location eastus \
    --template-file infra/src/main.bicep \
    --parameters infra/params/dev.bicepparam

    # from the VSCODE - Antigravity - Cursor - Kiro terminal:
    az deployment sub what-if `
    --location eastus `
    --template-file infra/src/main.bicep `
    --parameters infra/params/dev.bicepparam
    ```

    What-If shows in color the resources that would be created (+), modified (~) or deleted (-).
    Review the list before continuing.

    ---
    ## 📌 Step 6 —  (Manual process) Deploy

    ```bash
    # Pattern:
    az deployment sub create \
    --location <location> \
    --name "<{company}-{project}-{projectType}-{environment}-{enumerator}-deploy>" \
    --template-file infra/src/main.bicep \
    --parameters infra/params/<environment>.bicepparam

    # Example (acme/aciac/poc/dev/001 — eastus):
    az deployment sub create \
    --location eastus \
    --name "acme-aciac-poc-dev-001-deploy" \
    --template-file infra/src/main.bicep \
    --parameters infra/params/dev.bicepparam

    # from the VSCODE - Antigravity - Cursor - Kiro terminal:
    az deployment sub create `
    --location eastus `
    --name "acme-aciac-poc-dev-001-deploy" `
    --template-file infra/src/main.bicep `
    --parameters infra/params/dev.bicepparam
    ```

    The deployment takes approximately **8-15 minutes** (the AI Foundry Hub is the slowest).
    You can follow the progress in **Azure Portal > Subscription > Deployments**.
    
    ### Check the result

    ```bash
    # Pattern:
    az deployment sub show \
    --name "<deployment-name>" \
    --query properties.outputs

    # Example:
    az deployment sub show \
    --name "acme-aciac-poc-dev-001-deploy" \
    --query properties.outputs

    # from the VSCODE - Antigravity - Cursor - Kiro terminal:
    az deployment sub show `
    --name "acme-aciac-poc-dev-001-deploy" `
    --query properties.outputs
    ```

    The outputs include the endpoints, names and secret URIs of all the created resources:
    `webAppHostName`, `openAiEndpoint`, `searchEndpoint`, `acrLoginServer`,
    `webAppPrincipalId`, `functionAppPrincipalId`, `kvOpenAiEndpointSecretUri`, etc.

    ---

    ## 📌 Step 7 —  (Manual process) Clean up resources
    ### Full stack deletion

    ```bash
    # Pattern:
    az group delete --name <rg-{company}-{project}-{projectType}-{environment}-{enumerator}> --yes --no-wait

    # Example (acme/aciac/poc/dev/001):
    az group delete --name rg-acme-aciac-poc-dev-001 --yes --no-wait
    ```

    ### Redeploying after deletion (soft-delete purge)

    Two services in this stack require a **manual purge** before they can be recreated
    with the same name: Azure OpenAI and Key Vault.
    If you skip this step, the deployment will fail with `FlagMustBeSetForRestore`
    or `ConflictError: vault in deleted state` errors.

    **Full cleanup and recreation sequence:**

    ```bash
    # 1. Delete the RG (without --no-wait, to wait until it finishes)
    # Pattern:
    az group delete --name <rg-{company}-{project}-{projectType}-{environment}-{enumerator}> --yes

    # Example:
    az group delete --name rg-acme-aciac-poc-dev-001 --yes

    # ----------------------------------------------------------------

    # 2. Confirm that there are resources in soft-delete
    az cognitiveservices account list-deleted \
    --query "[].{name:name, location:location}" -o table

    az keyvault list-deleted 
    --query "[].{name:name, location:properties.location}" -o table

    # ----------------------------------------------------------------

    # 3. Purge Azure OpenAI (irreversible)
    # Pattern:
    az cognitiveservices account purge \
    --name <oai-{company}-{project}-{projectType}-{environment}-{enumerator}> \
    --location <location> \
    --resource-group <rg-{company}-{project}-{projectType}-{environment}-{enumerator}>

    # Example:
    az cognitiveservices account purge 
    --name oai-acme-aciac-poc-dev-001 
    --location eastus 
    --resource-group rg-acme-aciac-poc-dev-001

    # ----------------------------------------------------------------

    # 4. Purge Key Vault (irreversible)
    # Pattern:
    az keyvault purge \
    --name <kv-{company}-{project}-{projectType}-{environment}-{enumerator}> \
    --location <location>

    # Example:
    az keyvault purge \
    --name kv-acme-aciac-poc-dev-001 \
    --location eastus

    # ----------------------------------------------------------------

    # 5. Redeploy
    # Pattern:
    az deployment sub create \
    --location <location> \
    --name "<{company}-{project}-{projectType}-{environment}-{enumerator}-redeploy>" \
    --template-file infra/src/main.bicep \
    --parameters infra/params/<environment>.bicepparam

    # Example:
    az deployment sub create \
    --location eastus \
    --name "acme-aciac-poc-dev-001-redeploy" \
    --template-file infra/src/main.bicep \
    --parameters infra/params/dev.bicepparam

    # from the VSCODE - Antigravity - Cursor - Kiro terminal:
    az deployment sub create `
    --location eastus `
    --name "acme-aciac-poc-dev-001-deploy" `
    --template-file infra/src/main.bicep `
    --parameters infra/params/dev.bicepparam
    ```

    > **Note:** The Key Vault purge can take 1-2 minutes to propagate.
    > If the deployment fails with `ConflictError` right after purging,
    > wait a moment and retry.

    ---

    ## ✨ Quick command reference

    | Action | Command |
    |---|---|
    | Build | `az bicep build --file infra/src/main.bicep` |
    | Simulate | `az deployment sub what-if --location <loc> --template-file infra/src/main.bicep --parameters infra/params/<env>.bicepparam` |
    | Deploy | `az deployment sub create --location <loc> --name <name> --template-file infra/src/main.bicep --parameters infra/params/<env>.bicepparam` |
    | View outputs | `az deployment sub show --name <name> --query properties.outputs` |
    | Delete stack | `az group delete --name <rg-name> --yes` |
    | Purge OpenAI | `az cognitiveservices account purge --name <oai-name> --location <loc> --resource-group <rg-name>` |
    | Purge Key Vault | `az keyvault purge --name <kv-name> --location <loc>` |

    ---

    ## 👋 Troubleshooting common errors

    | Error | Cause | Solution |
    |---|---|---|
    | `FlagMustBeSetForRestore` | OpenAI in soft-delete with the same name | Purge with `az cognitiveservices account purge` |
    | `ConflictError: vault in deleted state` | Key Vault in soft-delete | Purge with `az keyvault purge` |
    | `AccountPropertyCannotBeUpdated: isHnsEnabled` | An attempt was made to change HNS on an existing storage account | Delete the storage account and redeploy |
    | `LinuxDynamicWorkersNotAllowedInResourceGroup` | A Y1 (Consumption) plan coexists with another plan in the same RG | This accelerator already solves this: the Function App shares the B1 plan |
    | `ContainerAppOperationError: Operation expired` | `registries` is configured on the Container App before the AcrPull role propagates | This accelerator omits the `registries` block in the initial deployment |
    | Globally duplicate name | Another Azure resource already uses that name (AI Search, OpenAI, Key Vault, etc.) | Change `company`, `project` or increment `enumerator` in the .bicepparam |
    | Insufficient OpenAI quota | No capacity available for the models in the region | Change the region or request a quota increase in the Azure Portal |
    | `ServiceUnavailable` in Cosmos DB | High demand in the chosen region; Azure cannot create the account at that moment | It is transient: 1) delete the failed account with `az cosmosdb delete --name <name> --resource-group <rg> --yes`, 2) retry the deployment in a few minutes, or change region |
    | `DatabaseAccount ... is in a failed provisioning state` | The previous Cosmos DB deployment failed and left the account in an inconsistent state | Delete the failed account with `az cosmosdb delete` before redeploying |
    | `(Forbidden) ... does not have secrets set permission on key vault` | The deployment SP does not have the `Key Vault Secrets Officer` role on the KV | Assign the role: `az role assignment create --role "Key Vault Secrets Officer" --assignee <SP_ID> --scope <KV_ID>` |
    | `AuthorizationFailed` when creating role assignments | The SP does not have `User Access Administrator` or `Owner` | Assign `User Access Administrator` to the deployment SP at subscription or RG level |

    ---

    ## 📚 Module structure

    Each module is independent and reusable. The following table shows the responsibility
    of each one and its dependencies:

    | Module | File | Depends on |
    |---|---|---|
    | Storage (ADLS Gen2 / Blob) | `modules/storage/account.bicep` | — |
    | Key Vault | `modules/keyvault/keyvault.bicep` | — |
    | Log Analytics | `modules/monitor/loganalytics.bicep` | — |
    | Application Insights | `modules/monitor/appinsights.bicep` | Log Analytics |
    | AI Search | `modules/search/aisearch.bicep` | — |
    | Event Grid | `modules/eventgrid/topic.bicep` | — |
    | App Service Plan | `modules/appservice/plan.bicep` | — |
    | Web App + Managed Identity + AcrPull + KV Secrets User | `modules/appservice/webapp.bicep` | App Service Plan, AI Search, Event Grid, Container Registry, Key Vault |
    | Function App + Managed Identity + AcrPull + KV Secrets User | `modules/function/functionapp.bicep` | App Service Plan, Storage, App Insights, Container Registry, Key Vault |
    | Azure OpenAI Account | `modules/foundry/openai-account.bicep` | — |
    | OpenAI Deployments | `modules/foundry/deployments.bicep` | OpenAI Account |
    | AI Foundry Hub + Project | `modules/foundry/hub.bicep` | Storage Blob, Key Vault, App Insights, OpenAI |
    | Cosmos DB for NoSQL | `modules/cosmosdb/account.bicep` | — |
    | Container Registry | `modules/containerregistry/registry.bicep` | — |
    | Container Apps Environment | `modules/containerapps/environment.bicep` | Log Analytics |
    | Container App + AcrPull | `modules/containerapps/app.bicep` | Container Registry, Container Apps Environment |
    | KV Secrets (auto-generated) | `modules/keyvault/secrets.bicep` | Key Vault, AI Search, OpenAI Account, OpenAI Deployments, ADLS Gen2 |

    ---
- ## ❇️ Contribution guide (how to extend the accelerator with new modules/services):

    ## 📑 Anatomy of a module

    Every `.bicep` file in `modules/` follows this five-section structure:

    ```bicep
    // =============================================================================
    // MODULE: <Service name>
    // =============================================================================
    // Service description: what it does, when to use it, key dependencies.
    // SCOPE: 'resourceGroup'
    // =============================================================================

    targetScope = 'resourceGroup'


    // =============================================================================
    // PARAMETERS
    // =============================================================================

    param nombreRecurso string   // name generated by main.bicep via a CAF variable
    param location string        // Azure region
    param tags object            // tags inherited from the parent deployment
    // ... additional service-specific params


    // =============================================================================
    // VARIABLES  (optional, only if there are internal calculations)
    // =============================================================================

    // var something = '...'


    // =============================================================================
    // RESOURCES
    // =============================================================================

    resource miRecurso 'Microsoft.Servicio/projectType@version-api' = {
    name: nombreRecurso
    location: location
    tags: tags
    properties: {
        // ...
    }
    }


    // =============================================================================
    // OUTPUTS
    // =============================================================================

    output resourceId string = miRecurso.id
    output resourceName string = miRecurso.name
    // ... other outputs consumed by dependent modules or main.bicep
    ```

    ## 🔤 Naming convention and file organization

    ### Module folder

    ```
    infra/src/modules/<service>/
    ```

    The folder name uses the service name in lowercase, without the CAF abbreviation.
    Examples:

    | Service | Folder |
    |---|---|
    | Azure Service Bus | `modules/servicebus/` |
    | Azure Cosmos DB | `modules/cosmosdb/` |
    | Azure SQL Database | `modules/sql/` |
    | Azure API Management | `modules/apim/` |
    | Azure Redis Cache | `modules/redis/` |

    If the service has multiple related resources (account + configuration, environment + app),
    multiple files are created inside the same folder:

    ```
    modules/servicebus/
    ├─ namespace.bicep    # main resource
    └─ queue.bicep        # child resource (optional, if needed separately)
    ```

    ### Variable name in main.bicep

    Use the service's CAF abbreviation as the prefix of the variable name:

    ```bicep
    var sbName  = toLower('sb-${company}-${project}-${projectType}-${environment}-${enumerator}')
    ```

    See the abbreviations at:
    [learn.microsoft.com — CAF resource abbreviations](https://learn.microsoft.com/es-es/azure/cloud-adoption-framework/ready/azure-best-practices/resource-abbreviations)

    ### Naming restrictions per service

    Some services have restrictions that require a special format:

    | Restriction | Affected services | Solution |
    |---|---|---|
    | No hyphens, alphanumeric only | Storage Account, Container Registry | `toLower('sb${company}${project}...')` |
    | Maximum 24 characters | Storage Account, Key Vault | Check the length with your project params |
    | Maximum 50 characters | Container Registry | Check the length |
    | Globally unique in Azure | AI Search, Web App, Function App, OpenAI, Key Vault, Container Registry, Service Bus | If there is a collision, adjust `company`, `project` or `enumerator` |

    ---


    ## ☑️ Checklist before contributing

    Before merging a new module into the accelerator, verify each item:

    ### Module (.bicep)

    - [ ] Has a complete header with the service description, when to use it and dependencies
    - [ ] `targetScope = 'resourceGroup'` declared
    - [ ] `nombreRecurso`, `location` and `tags` params present
    - [ ] Every per-environment configurable value is a `param` with `@description` and a default value
    - [ ] Hardcoded values justified with a comment (e.g.: `minimumTlsVersion: 'TLS1_2'`)
    - [ ] Resources have `tags: tags` for tag inheritance
    - [ ] Outputs include at least the `id` and `name` of the main resource
    - [ ] No secrets or keys are exposed in outputs (use Key Vault for that)
    - [ ] If there are role assignments: scope restricted to the resource, deterministic `guid()`, `principalType: 'ServicePrincipal'` specified
    - [ ] If the module writes secrets to Key Vault: document in the prerequisites that `Key Vault Secrets Officer` is required

    ### main.bicep

    - [ ] Name variable added in the correct section with a CAF abbreviation comment
    - [ ] `module` block numbered and with a header comment
    - [ ] The `module` block is in the correct place according to its dependencies
    - [ ] If the module receives outputs from other modules, those modules are listed before it
    - [ ] New `param` in main.bicep has `@description` and a sensible default value
    - [ ] Output added in the corresponding section (if applicable)
    - [ ] The file header (deployment order comment) is up to date

    ### Parameters and documentation

    - [ ] New `param` added to `infra/params/dev.bicepparam` with an explanatory comment
    - [ ] The resources table in `infra/README.md` includes the new resource with its CAF abbreviation
    - [ ] The modules table in `01_GUIA_IMPLEMENTACION.md` includes the new module and its dependencies
    - [ ] The "resource decision" table in `01_GUIA_IMPLEMENTACION.md` includes the new module

    ### Quality

    - [ ] `az bicep build` with no errors (warnings must be justified)
    - [ ] `az deployment sub what-if` shows only the expected resources
    - [ ] Successful deployment in the dev environment (status `Succeeded`)
    - [ ] The resource is reachable and working after the deployment

    ---
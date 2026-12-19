## 🚀🤖 Azure ACME IaC Accelerator - Infrastructure - Biceps

Infrastructure as Code (IaC) using Azure Bicep with a **solution + modules** pattern:
an orchestrator (`main.bicep`) that calls reusable modules per service.

> **Parameterized guide:** The resource names, commands and examples in this README
> use the values from the `infra/params/dev.bicepparam` file as a reference.
> If you change `company`, `project`, `projectType`, `environment` or `enumerator` in that file,
> all resource names will change automatically. Adjust the commands in this
> README to the actual values of your configuration.

---

## 📖 Project structure

```
infra/
├─ src/
│  ├─ main.bicep                  # Orchestrator: creates the RG and calls the modules
│  └─ modules/
│     ├─ appservice/
│     │  ├─ plan.bicep            # App Service Plan (Linux)
│     │  └─ webapp.bicep          # Web App + Managed Identity + AcrPull + KV Secrets User
│     ├─ communication/
│     │  ├─ email.bicep           # Email Communication Services + Azure domain
│     │  └─ services.bicep        # Azure Communication Services
│     ├─ containerapps/
│     │  ├─ app.bicep             # Container App + Managed Identity + AcrPull
│     │  └─ environment.bicep     # Container Apps Environment
│     ├─ containerregistry/
│     │  └─ registry.bicep        # Azure Container Registry
│     ├─ cosmosdb/
│     │  └─ account.bicep         # Cosmos DB for NoSQL (Serverless) + database
│     ├─ documentintelligence/
│     │  └─ account.bicep         # Azure AI Document Intelligence
│     ├─ eventgrid/
│     │  └─ topic.bicep           # Event Grid Topic
│     ├─ foundry/
│     │  ├─ deployments.bicep     # OpenAI Model Deployments (chat + embeddings)
│     │  ├─ hub.bicep             # AI Foundry Hub + Project + OpenAI connection
│     │  └─ openai-account.bicep  # Azure OpenAI Account
│     ├─ function/
│     │  └─ functionapp.bicep     # Function App + Managed Identity + AcrPull + KV Secrets User
│     ├─ keyvault/
│     │  ├─ keyvault.bicep        # Key Vault (RBAC, soft delete)
│     │  └─ secrets.bicep         # Auto-generated secrets: Search, OpenAI, ADLS
│     ├─ monitor/
│     │  ├─ appinsights.bicep     # Application Insights (workspace-based)
│     │  └─ loganalytics.bicep    # Log Analytics Workspace
│     ├─ search/
│     │  └─ aisearch.bicep        # Azure AI Search
│     └─ storage/
│        └─ account.bicep         # ADLS Gen2 or classic Blob Storage Account + container
├─ params/
│  └─ dev.bicepparam              # Values for the dev environment (acme/aciac/poc/dev/001)
└─ README.md
```

**Design pattern:**
- `main.bicep` = *orchestrator* — knows **which** resources to create and in what order
- `modules/`   = *implementation* — knows **how** to create each type of resource
- `params/`    = *configuration*  — values that change per environment or project

---

## 🎯 Deployed resources

Names are built automatically in `main.bicep` following the
[Cloud Adoption Framework (CAF)](https://learn.microsoft.com/es-es/azure/cloud-adoption-framework/ready/azure-best-practices/resource-abbreviations) abbreviations
with the pattern:

```
{abbreviation}-{company}-{project}-{projectType}-{environment}-{enumerator}
```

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

## 🛠️ Key concepts

| Concept | Description |
|---|---|
| `targetScope = 'subscription'` | The deployment runs at subscription level, which allows creating Resource Groups |
| `targetScope = 'resourceGroup'` | The deployment runs inside an RG (used in the modules) |
| `module` | Calls another `.bicep` file as a reusable sub-template |
| `scope: resourceGroup(rg.name)` | Tells the module which RG to deploy its resources into |
| `param` | Input value injected at deployment time (comes from the `.bicepparam`) |
| `var` | Value computed internally, derived from the parameters |
| `output` | Value exposed by the deployment when it finishes (queryable with the CLI) |
| `.bicepparam` | Per-environment parameter file; replaces `parameters.json` |
| `existing` | Imports a reference to an already-created resource without recreating it (to read props or call `listKeys()`) |
| `identity: { type: 'SystemAssigned' }` | Creates a Managed Identity in Entra ID tied to the resource lifecycle |
| `Microsoft.Authorization/roleAssignments` | Assigns an Azure RBAC role to a principal (Managed Identity, user, group) on a specific scope |
| `guid()` | Generates a deterministic GUID for role assignments — guarantees idempotency on re-deployments |

---
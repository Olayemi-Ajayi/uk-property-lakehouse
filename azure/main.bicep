// UK property landing zone: ADLS Gen2 + Data Factory (managed identity) + Key Vault.
// Deploy to a resource group:  az deployment group create -g <rg> -f azure/main.bicep
targetScope = 'resourceGroup'

@description('Short lowercase prefix (letters and digits only) used in resource names')
@minLength(3)
@maxLength(8)
param prefix string = 'ukprop'

@description('Azure region. Defaults to the resource group region.')
param location string = resourceGroup().location

@description('Base URL of the HM Land Registry Price Paid files (anonymous HTTP)')
param sourceBaseUrl string = 'https://price-paid-data.publicdata.landregistry.gov.uk/'

@description('Optional Entra object ID of the person deploying, so they can browse the lake in the portal. Get it with: az ad signed-in-user show --query id -o tsv')
param adminObjectId string = ''

var suffix = take(uniqueString(resourceGroup().id), 6)
var storageName = toLower('${prefix}${suffix}lake')
var vaultName = '${prefix}-kv-${suffix}'
var factoryName = 'adf-${prefix}-${suffix}'
var tags = {
  project: 'uk-property-lakehouse'
  env: 'dev'
}

// Built-in role definition IDs
var storageBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var keyVaultSecretsUser = '4633458b-17de-408a-b874-0445c86b69e6'

// ---------------------------------------------------------------- storage (ADLS Gen2)
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  tags: tags
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true // hierarchical namespace = ADLS Gen2
    accessTier: 'Hot'
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false // identity-based access only: no account keys
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {
    deleteRetentionPolicy: {
      enabled: true
      days: 7
    }
  }
}

resource landingContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: 'landing'
}

// ---------------------------------------------------------------- key vault
resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: vaultName
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: {
      family: 'A'
      name: 'standard'
    }
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
  }
}

// ---------------------------------------------------------------- data factory
resource factory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: factoryName
  location: location
  tags: tags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    publicNetworkAccess: 'Enabled'
  }
}

// ---------------------------------------------------------------- access (RBAC, no secrets)
resource factoryToStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, factory.id, storageBlobDataContributor)
  scope: storage
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', storageBlobDataContributor)
    principalId: factory.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource factoryToVault 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(vault.id, factory.id, keyVaultSecretsUser)
  scope: vault
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', keyVaultSecretsUser)
    principalId: factory.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource adminToStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminObjectId)) {
  name: guid(storage.id, adminObjectId, storageBlobDataContributor)
  scope: storage
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', storageBlobDataContributor)
    principalId: adminObjectId
    principalType: 'User'
  }
}

// ---------------------------------------------------------------- linked services
resource lsLake 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_adls'
  properties: {
    type: 'AzureBlobFS'
    typeProperties: {
      // No credential supplied: Data Factory uses its system-assigned managed identity.
      url: storage.properties.primaryEndpoints.dfs
    }
  }
}

resource lsHttp 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_landregistry_http'
  properties: {
    type: 'HttpServer'
    typeProperties: {
      url: sourceBaseUrl
      authenticationType: 'Anonymous'
      enableServerCertificateValidation: true
    }
  }
}

// Not used by the current pipeline (the sources need no secrets). Ready for the EPC API key.
resource lsVault 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_keyvault'
  properties: {
    type: 'AzureKeyVault'
    typeProperties: {
      baseUrl: vault.properties.vaultUri
    }
  }
}

// ---------------------------------------------------------------- datasets
resource dsHttp 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: factory
  name: 'ds_http_binary'
  dependsOn: [
    lsHttp
  ]
  properties: {
    type: 'Binary'
    linkedServiceName: {
      referenceName: 'ls_landregistry_http'
      type: 'LinkedServiceReference'
    }
    parameters: {
      relativeUrl: {
        type: 'String'
      }
    }
    typeProperties: {
      location: {
        type: 'HttpServerLocation'
        relativeUrl: {
          value: '@dataset().relativeUrl'
          type: 'Expression'
        }
      }
    }
  }
}

resource dsLake 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: factory
  name: 'ds_adls_binary'
  dependsOn: [
    lsLake
    landingContainer
  ]
  properties: {
    type: 'Binary'
    linkedServiceName: {
      referenceName: 'ls_adls'
      type: 'LinkedServiceReference'
    }
    parameters: {
      folderPath: {
        type: 'String'
      }
      fileName: {
        type: 'String'
      }
    }
    typeProperties: {
      location: {
        type: 'AzureBlobFSLocation'
        fileSystem: 'landing'
        folderPath: {
          value: '@dataset().folderPath'
          type: 'Expression'
        }
        fileName: {
          value: '@dataset().fileName'
          type: 'Expression'
        }
      }
    }
  }
}

// ---------------------------------------------------------------- pipeline: one generic, metadata-driven
resource pipeline 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = {
  parent: factory
  name: 'pl_ingest_sources'
  dependsOn: [
    dsHttp
    dsLake
  ]
  properties: {
    description: 'Copies every configured source file from HTTP into the landing container, partitioned by load date.'
    parameters: {
      sources: {
        type: 'Array'
        defaultValue: [
          {
            name: 'ppd_monthly'
            relativeUrl: 'pp-monthly-update-new-version.csv'
            fileName: 'pp-monthly-update-new-version.csv'
          }
        ]
      }
    }
    activities: [
      {
        name: 'ForEachSource'
        type: 'ForEach'
        typeProperties: {
          items: {
            value: '@pipeline().parameters.sources'
            type: 'Expression'
          }
          isSequential: false
          batchCount: 2
          activities: [
            {
              name: 'CopyToLanding'
              type: 'Copy'
              policy: {
                timeout: '0.01:00:00'
                retry: 2
                retryIntervalInSeconds: 30
              }
              inputs: [
                {
                  referenceName: 'ds_http_binary'
                  type: 'DatasetReference'
                  parameters: {
                    relativeUrl: '@item().relativeUrl'
                  }
                }
              ]
              outputs: [
                {
                  referenceName: 'ds_adls_binary'
                  type: 'DatasetReference'
                  parameters: {
                    folderPath: '@concat(item().name, \'/load_date=\', formatDateTime(utcNow(), \'yyyy-MM-dd\'))'
                    fileName: '@item().fileName'
                  }
                }
              ]
              typeProperties: {
                source: {
                  type: 'BinarySource'
                  storeSettings: {
                    type: 'HttpReadSettings'
                    requestMethod: 'GET'
                  }
                }
                sink: {
                  type: 'BinarySink'
                  storeSettings: {
                    type: 'AzureBlobFSWriteSettings'
                  }
                }
              }
            }
          ]
        }
      }
    ]
  }
}

// ---------------------------------------------------------------- trigger (deploys stopped)
resource monthlyTrigger 'Microsoft.DataFactory/factories/triggers@2018-06-01' = {
  parent: factory
  name: 'tr_monthly'
  dependsOn: [
    pipeline
  ]
  properties: {
    type: 'ScheduleTrigger'
    typeProperties: {
      recurrence: {
        frequency: 'Month'
        interval: 1
        startTime: '2027-01-01T00:00:00Z'
        timeZone: 'UTC'
        schedule: {
          monthDays: [
            1
          ]
          hours: [
            8
          ]
          minutes: [
            0
          ]
        }
      }
    }
    pipelines: [
      {
        pipelineReference: {
          referenceName: 'pl_ingest_sources'
          type: 'PipelineReference'
        }
        parameters: {}
      }
    ]
  }
}

output storageAccountName string = storage.name
output dataFactoryName string = factory.name
output keyVaultName string = vault.name
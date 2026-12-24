// The whole Azure platform for this project. Services sign in to each other with managed
// identities; the only stored secrets are the two source connection strings, in Key Vault.
targetScope = 'resourceGroup'

@description('Short name used in every resource, lower-case letters and digits.')
@minLength(3)
@maxLength(8)
param prefix string = 'ffl'
param location string = resourceGroup().location
@description('Entra ID user or group that administers the SQL endpoints.')
param adminLogin string
param adminObjectId string
@secure()
param postgresConnectionString string
@secure()
param mongoConnectionString string
@description('Databricks job id printed by `databricks bundle deploy`. Leave empty on the first deployment.')
param databricksJobId string = ''
param alertEmail string

var suffix = uniqueString(resourceGroup().id)
var name = '${prefix}${suffix}'
var roles = {
  blobContributor: 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
  blobReader: '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'
  secretsUser: '4633458b-17de-408a-b874-0445c86b69e6'
  contributor: 'b24988ac-6180-42a0-ab88-20f7382dd24c'
}

// ---------------------------------------------------------------- data lake
resource lake 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: take('st${name}', 24)
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true // hierarchical namespace: this is what makes it Data Lake Storage Gen2
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
  }

  resource blob 'blobServices' = {
    name: 'default'
    resource lakeContainer 'containers' = { name: 'lake' }
    resource synapseContainer 'containers' = { name: 'synapse' }
  }

  // Landing files are only needed for a replay, so they move to cheaper storage and then expire.
  resource lifecycle 'managementPolicies' = {
    name: 'default'
    properties: {
      policy: {
        rules: [
          {
            name: 'expire-landing'
            type: 'Lifecycle'
            definition: {
              filters: { blobTypes: ['blockBlob'], prefixMatch: ['lake/landing/'] }
              actions: {
                baseBlob: {
                  tierToCool: { daysAfterModificationGreaterThan: 30 }
                  delete: { daysAfterModificationGreaterThan: 180 }
                }
              }
            }
          }
        ]
      }
    }
  }
}

// ---------------------------------------------------------------- secrets
resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: take('kv-${name}', 24)
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
  }
  resource postgres 'secrets' = {
    name: 'postgres-connection'
    properties: { value: postgresConnectionString }
  }
  resource mongo 'secrets' = {
    name: 'mongo-connection'
    properties: { value: mongoConnectionString }
  }
}

// ---------------------------------------------------------------- control database (pauses when idle)
resource sqlServer 'Microsoft.Sql/servers@2023-08-01-preview' = {
  name: 'sql-${name}'
  location: location
  properties: {
    minimalTlsVersion: '1.2'
    administrators: {
      administratorType: 'ActiveDirectory'
      azureADOnlyAuthentication: true
      login: adminLogin
      sid: adminObjectId
      tenantId: subscription().tenantId
    }
  }
  resource azureServices 'firewallRules' = {
    name: 'AllowAzureServices'
    properties: { startIpAddress: '0.0.0.0', endIpAddress: '0.0.0.0' }
  }
  resource control 'databases' = {
    name: 'control'
    location: location
    sku: { name: 'GP_S_Gen5_1', tier: 'GeneralPurpose' }
    properties: {
      autoPauseDelay: 60
      minCapacity: json('0.5')
    }
  }
}

// ---------------------------------------------------------------- Databricks
resource databricks 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: 'dbw-${name}'
  location: location
  sku: { name: 'premium' }
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', 'rg-dbw-${name}')
  }
}

// Unity Catalog reaches the lake through this identity.
resource connector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: 'dbac-${name}'
  location: location
  identity: { type: 'SystemAssigned' }
}

// ---------------------------------------------------------------- Synapse (serverless SQL only)
resource synapse 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: 'syn-${name}'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    defaultDataLakeStorage: {
      accountUrl: lake.properties.primaryEndpoints.dfs
      filesystem: 'synapse'
    }
    azureADOnlyAuthentication: true
  }
  resource admin 'administrators' = {
    name: 'activeDirectory'
    properties: {
      administratorType: 'ActiveDirectory'
      login: adminLogin
      sid: adminObjectId
      tenantId: subscription().tenantId
    }
  }
}

// ---------------------------------------------------------------- orchestration and alerting
module dataFactory 'datafactory.bicep' = {
  name: 'dataFactory'
  params: {
    location: location
    factoryName: 'adf-${name}'
    lakeUrl: lake.properties.primaryEndpoints.dfs
    vaultUrl: vault.properties.vaultUri
    controlServer: sqlServer.properties.fullyQualifiedDomainName
    databricksUrl: 'https://${databricks.properties.workspaceUrl}'
    databricksResourceId: databricks.id
    databricksJobId: databricksJobId
    alertEmail: alertEmail
  }
}

// ---------------------------------------------------------------- who may do what
resource adfWritesLake 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(lake.id, 'adf', roles.blobContributor)
  scope: lake
  properties: {
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.blobContributor)
  }
}
resource adfReadsSecrets 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(vault.id, 'adf', roles.secretsUser)
  scope: vault
  properties: {
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.secretsUser)
  }
}
resource adfRunsDatabricks 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(databricks.id, 'adf', roles.contributor)
  scope: databricks
  properties: {
    principalId: dataFactory.outputs.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.contributor)
  }
}
resource databricksWritesLake 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(lake.id, 'databricks', roles.blobContributor)
  scope: lake
  properties: {
    principalId: connector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.blobContributor)
  }
}
resource synapseReadsLake 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(lake.id, 'synapse', roles.blobReader)
  scope: lake
  properties: {
    principalId: synapse.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.blobReader)
  }
}

output lakeRoot string = 'abfss://lake@${lake.name}.dfs.${environment().suffixes.storage}'
output databricksHost string = 'https://${databricks.properties.workspaceUrl}'
output accessConnectorId string = connector.id
output dataFactoryName string = dataFactory.outputs.factoryName
output controlServer string = sqlServer.properties.fullyQualifiedDomainName

param location string
param factoryName string
param lakeUrl string
param vaultUrl string
param controlServer string
param databricksUrl string
param databricksResourceId string
param databricksJobId string
param alertEmail string

var pipelineText = replace(loadTextContent('adf/pipeline.json'), '__DATABRICKS_JOB_ID__', databricksJobId)

resource factory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: factoryName
  location: location
  identity: { type: 'SystemAssigned' }
}

// ---------------------------------------------------------------- connections
resource vaultLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_keyvault'
  properties: { type: 'AzureKeyVault', typeProperties: { baseUrl: vaultUrl } }
}
resource lakeLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_lake'
  properties: { type: 'AzureBlobFS', typeProperties: { url: lakeUrl } } // no key given: uses managed identity
}
resource controlLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_control'
  properties: {
    type: 'AzureSqlDatabase'
    typeProperties: {
      connectionString: 'Data Source=tcp:${controlServer},1433;Initial Catalog=control;Encrypt=True;Connection Timeout=60'
    }
  }
}
resource postgresLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_postgres'
  dependsOn: [vaultLink]
  properties: {
    type: 'AzurePostgreSql'
    typeProperties: {
      connectionString: {
        type: 'AzureKeyVaultSecret'
        store: { referenceName: 'ls_keyvault', type: 'LinkedServiceReference' }
        secretName: 'postgres-connection'
      }
    }
  }
}
resource mongoLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_mongo'
  dependsOn: [vaultLink]
  properties: {
    type: 'MongoDbAtlas'
    typeProperties: {
      database: 'logistics'
      connectionString: {
        type: 'AzureKeyVaultSecret'
        store: { referenceName: 'ls_keyvault', type: 'LinkedServiceReference' }
        secretName: 'mongo-connection'
      }
    }
  }
}
resource databricksLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: factory
  name: 'ls_databricks'
  properties: {
    type: 'AzureDatabricks'
    typeProperties: { domain: databricksUrl, authentication: 'MSI', workspaceResourceId: databricksResourceId }
  }
}

// ---------------------------------------------------------------- datasets
resource controlData 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: factory
  name: 'ds_control'
  properties: {
    type: 'AzureSqlTable'
    linkedServiceName: { referenceName: controlLink.name, type: 'LinkedServiceReference' }
    typeProperties: { schema: 'etl', table: 'source_object' }
  }
}
resource postgresData 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: factory
  name: 'ds_postgres'
  properties: {
    type: 'AzurePostgreSqlTable'
    linkedServiceName: { referenceName: postgresLink.name, type: 'LinkedServiceReference' }
    typeProperties: {}
  }
}
resource mongoData 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: factory
  name: 'ds_mongo'
  properties: {
    type: 'MongoDbAtlasCollection'
    linkedServiceName: { referenceName: mongoLink.name, type: 'LinkedServiceReference' }
    typeProperties: { collection: 'shipment' }
  }
}
resource landingData 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: factory
  name: 'ds_landing'
  properties: {
    type: 'Json'
    linkedServiceName: { referenceName: lakeLink.name, type: 'LinkedServiceReference' }
    parameters: { objectName: { type: 'String' }, batchId: { type: 'String' } }
    typeProperties: {
      location: {
        type: 'AzureBlobFSLocation'
        fileSystem: 'lake'
        folderPath: {
          value: '@concat(\'landing/\', dataset().objectName, \'/batch_id=\', dataset().batchId)'
          type: 'Expression'
        }
        fileName: 'part-000.json' // fixed name: a re-run overwrites its own file
      }
    }
  }
}

// ---------------------------------------------------------------- pipeline and schedule
resource pipeline 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = if (!empty(databricksJobId)) {
  parent: factory
  name: 'pl_daily_fulfillment'
  #disable-next-line BCP036 // the JSON is the pipeline definition exactly as Data Factory stores it
  properties: json(pipelineText)
  dependsOn: [controlData, postgresData, mongoData, landingData, databricksLink]
}
// A tumbling window gives every day its own window, runs them in order and can backfill the past.
// It is created stopped; start it when the first manual run has succeeded.
resource daily 'Microsoft.DataFactory/factories/triggers@2018-06-01' = if (!empty(databricksJobId)) {
  parent: factory
  name: 'tr_daily'
  properties: {
    type: 'TumblingWindowTrigger'
    pipeline: {
      pipelineReference: { referenceName: 'pl_daily_fulfillment', type: 'PipelineReference' }
      parameters: { windowEnd: '@formatDateTime(trigger().outputs.windowEndTime, \'yyyy-MM-ddTHH:mm:ssZ\')' }
    }
    typeProperties: {
      frequency: 'Hour'
      interval: 24
      startTime: '2026-12-01T00:00:00Z'
      delay: '00:30:00'
      maxConcurrency: 1
      retryPolicy: { count: 1, intervalInSeconds: 900 }
    }
  }
  dependsOn: [pipeline]
}

// ---------------------------------------------------------------- monitoring
resource logs 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: 'log-${factoryName}'
  location: location
  properties: { sku: { name: 'PerGB2018' }, retentionInDays: 30 }
}
resource factoryLogs 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'to-log-analytics'
  scope: factory
  properties: {
    workspaceId: logs.id
    logs: [
      { category: 'PipelineRuns', enabled: true }
      { category: 'ActivityRuns', enabled: true }
    ]
  }
}
resource oncall 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: 'ag-${factoryName}'
  location: 'global'
  properties: {
    groupShortName: 'ffl-oncall'
    enabled: true
    emailReceivers: [{ name: 'owner', emailAddress: alertEmail, useCommonAlertSchema: true }]
  }
}
resource failed 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: 'pipeline-failed-${factoryName}'
  location: 'global'
  properties: {
    description: 'A pipeline run failed. The watermark did not move, so re-running it is safe.'
    severity: 1
    enabled: true
    scopes: [factory.id]
    evaluationFrequency: 'PT5M'
    windowSize: 'PT5M'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          name: 'failed-runs'
          criterionType: 'StaticThresholdCriterion'
          metricName: 'PipelineFailedRuns'
          operator: 'GreaterThan'
          threshold: 0
          timeAggregation: 'Total'
        }
      ]
    }
    actions: [{ actionGroupId: oncall.id }]
  }
}

output principalId string = factory.identity.principalId
output factoryName string = factory.name

targetScope = 'resourceGroup'

@description('Name for the isolated synthetic forecast job.')
param jobName string
@description('Approved region matching the Container Apps environment.')
param location string
@description('Approved nonproduction Container Apps environment with restricted logs.')
param environmentId string
@description('Dedicated registry login server; no public or shared-production registry.')
param registryServer string
@description('Dedicated image-pull-only user-assigned identity resource ID.')
param pullIdentityId string
@description('Untagged repository in the component registry.')
@minLength(1)
@maxLength(255)
param imageRepository string
@description('Verified protected release OCI index digest.')
@minLength(71)
@maxLength(71)
param imageDigest string

func charactersIn(value string, alphabet string) bool => empty(filter(range(0, length(value)), i => !contains(alphabet, substring(value, i, 1))))

var validDigest = substring(imageDigest, 0, 7) == 'sha256:' && charactersIn(substring(imageDigest, 7, 64), '0123456789abcdef')
var validRepository = charactersIn(imageRepository, 'abcdefghijklmnopqrstuvwxyz0123456789._-/') && !startsWith(imageRepository, '/') && !endsWith(imageRepository, '/') && !contains(imageRepository, '//')
var validServer = endsWith(registryServer, '.azurecr.io') && charactersIn(registryServer, 'abcdefghijklmnopqrstuvwxyz0123456789-.')
var image = validDigest && validRepository && validServer
  ? '${registryServer}/${imageRepository}@${imageDigest}'
  : fail('Provide an ACR login server, an untagged repository path, and a lowercase SHA-256 image digest.')

// Start requests can override images, commands and environment; grant start only to trusted operators.
resource job 'Microsoft.App/jobs@2025-07-01' = {
  name: jobName
  location: location
  tags: { environment: 'nonproduction', workload: 'synthetic-forecast' }
  identity: {
    type: 'UserAssigned'
    userAssignedIdentities: {
      '${pullIdentityId}': {}
    }
  }
  properties: {
    environmentId: environmentId
    workloadProfileName: 'Consumption'
    configuration: {
      triggerType: 'Manual'
      replicaTimeout: 300
      replicaRetryLimit: 0
      manualTriggerConfig: {
        parallelism: 1
        replicaCompletionCount: 1
      }
      registries: [{ server: registryServer, identity: pullIdentityId }]
      identitySettings: [{ identity: pullIdentityId, lifecycle: 'None' }]
    }
    template: {
      containers: [
        {
          name: 'forecast-synthetic'
          image: image
          resources: {
            cpu: json('0.5')
            memory: '1Gi'
          }
        }
      ]
    }
  }
}

output jobResourceId string = job.id
output deployedImageReference string = image

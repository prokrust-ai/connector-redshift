# connector-redshift

Install one controller per System namespace. Install the matching
`prokrust-redshift-crds` chart once for the cluster first. Use the provider's
signed release and [external image evidence](https://github.com/prokrust-ai/helm-charts/blob/main/charts/prokrust-system/README.md#external-evidence).
The chart validates that the rendered descriptor matches `descriptorDigest`.
Set `controllerImage` and `runtimeImage` to the verified image references
pinned by digest. Enable System discovery and include `redshift` in
`connectors.discovery.providers`.

The controller publishes `prokrust-connector-redshift-registry` through
Helm. Add each enrolled workspace to `workspaceRbacBindings`. Set
`controllerApiServerEndpoints` to the Kubernetes API addresses and ports
seen by the network policy. Set `runtimeServiceAccountName` to
`prokrust-connector-runtime-redshift` and give that account staging access
in each workspace.

## Source access and egress

Allow TCP 443 to the regional STS and Redshift Data API endpoints in
`egress`. Keep DNS and approved staging and identity endpoints. Use a
dedicated ServiceAccount per workspace. Restrict the IAM trust policy to its
cluster issuer, exact subject and `sts.amazonaws.com` audience.

Set both audience options. Each entry in `providerConfig.bindings` names
a workspace and the exact allowed connection spec, excluding the optional
runtime placement reference. The empty list rejects all source bindings.
The role identifies the workload in both database authentication modes.

```yaml
runtimeServiceAccountName: prokrust-connector-runtime-redshift
runtimeTokenAudiences: [sts.amazonaws.com]
runtimeSourceTokenAudience: sts.amazonaws.com
workspaceRbacBindings: [analytics]
providerConfig:
  bindings:
    - workspace: analytics
      spec:
        region: us-east-1
        roleArn: arn:aws:iam::123456789012:role/retail-reader
        targetType: workgroup
        targetName: analytics-dev
        database: analytics
        schemas: [retail]
        expectedUser: IAMR:retail-reader
        authMode: iam
```

See the [connector guide](../../README.md) for database and role permissions.
Keep staging credentials separate.

## Pod placement

Set `imagePullSecrets`, `nodeSelector`, and `tolerations` for the controller
Pod. Set `runtimeNodeSelector` and `runtimeTolerations` for runtime Pods.
Runtime Pods use the image pull secrets of their workspace ServiceAccount.

## Manage the runtime ServiceAccount

When a separate installer manages the runtime ServiceAccount in a workspace,
set its exact Kubernetes username under that workspace name. This example allows the installer in `platform` to manage the account in `analytics`.

```yaml
runtimeServiceAccountManagers:
  analytics:
    - system:serviceaccount:platform:workspace-installer
```

The installer also needs Kubernetes RBAC to create, update or delete the
configured `runtimeServiceAccountName`. This setting grants an admission
exception for those account operations in that workspace. Token requests and
other connector resources retain their own admission checks.

## Runtime token admission

Runtime root protection denies ordinary callers access to the reserved service
account, including `serviceaccounts/token`. Set `runtimeTokenAudiences` only to
workload-identity audiences already authorized by the cluster. The empty default
does not permit node token minting.

The exception permits only `CREATE` on the exact runtime account's `token`
subresource, with a nonempty audience list entirely contained in the configured
allowlist. Both the authenticated `system:nodes` group and a nonempty
`system:node:` username are required. It grants no RBAC permissions and does not
permit node changes to service accounts, Pods, Secrets or other runtime roots.
Cluster authentication and node TokenRequest authorization remain the trust
boundary; a compromised node remains a trusted node for this narrow request.

For clusters using a workload identity pool, check the exact token audience
and node permissions before enabling this exception. Keep the metadata service
out of `additionalTrustedUsers`.

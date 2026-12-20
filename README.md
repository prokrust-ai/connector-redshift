# Prokrust Amazon Redshift connector

Read one Redshift table through the [Data API](https://docs.aws.amazon.com/redshift/latest/mgmt/data-api.html)
from a provisioned cluster or Serverless workgroup. The runtime stages typed
Parquet and aligned row lineage. Install the [CRD and controller charts](charts/connector-redshift/README.md)
before creating an `aws.sources.prokrust.ai/v1beta1` `RedshiftConnection`.

## Authentication

Both modes exchange the workspace ServiceAccount token for short-lived AWS
credentials using STS and check the caller's account and role. The runtime
reads a new token for each invocation. It never uses ambient profiles,
metadata service credentials or staging credentials for the source.

| Database mode | Connection | How Redshift authenticates |
| --- | --- | --- |
| `iam` | [Serverless example](examples/retail.json) | Temporary IAM database credentials derived from the assumed role |
| `secretsManager` | [Cluster example](examples/retail-secret.json) | A database username and password stored in AWS Secrets Manager, referenced by full `secretArn` in the same region and account |

Configure the [role and database permissions](https://docs.aws.amazon.com/redshift/latest/mgmt/data-api-access.html)
for the chosen target. Allow STS web identity only from the exact cluster
issuer, ServiceAccount subject and `sts.amazonaws.com` audience. Permit
`redshift-data:ExecuteStatement`, `redshift-data:DescribeStatement`,
`redshift-data:GetStatementResult` and `redshift-data:CancelStatement` for
the approved workload. Use a dedicated role since statement access can be
shared by sessions of that role.

For IAM, allow `redshift-serverless:GetCredentials` on the workgroup or
`redshift:GetClusterCredentialsWithIAM` on the cluster. For Secrets Manager,
allow access to the specific secret and its required encryption key. The
[ExecuteStatement reference](https://docs.aws.amazon.com/redshift-data/latest/APIReference/API_ExecuteStatement.html)
describes both modes. Configure the database principal with read access
only on the intended schemas and tables. Supply the exact database
`CURRENT_USER` as `expectedUser`.

## Create and verify a connection

1. Bind the workspace and complete spec in the installer’s
   `providerConfig.bindings`. Include the expected user, role, target, database,
   authentication mode and allowed schemas. Keep credentials out of manifests.
2. Edit the chosen example to match that binding. Apply it in the enrolled
   workspace, for example with `kubectl -n analytics apply -f examples/retail.json`.
3. Probe the connection. Browse a schema with
   `{"kind":"schema","schema":"retail"}`, then inspect a
   [table selector](examples/invoices-selector.json). Use non-production
   data to verify row counts and projected values before relying on the scan.
   Discovery runs SQL and may start compute. Configure warehouse query
   timeouts and cost controls before use.

## Read contract

* Restrict database, schema, table and column names to lowercase ASCII
  identifiers up to 127 bytes. The first character must be a letter or an
  underscore. Later characters can also be digits. The connector checks the
  schema allowlist and uses `SVV_REDSHIFT_TABLES` to select accessible tables.
  No caller SQL, writes or custom endpoints.
* A metadata-only query determines up to 128 columns. Supported values include
  booleans, integer and floating-point types, fixed decimals up to precision
  38, text, dates, local timestamps and UTC timestamps. Temporal expressions
  preserve microseconds. Columns are conservatively nullable. Exclude
  unsupported fields using projection.
* Planning submits one generated data query and pins the completed result
  for a single partition. A per-connection authentication tag binds the
  statement, projection, schema, target and source identity. A retry fetches
  the same cached result from page zero. The connector checks the statement
  details, metadata, page tokens and final row count. There is no consistency
  guarantee across tables. Replan after expiration or a missing result.
* The connector rejects more than 10 million rows or 500 million reported
  result bytes, caps pagination at 4,096 pages, and sets a local expiration
  20 hours after submission. The Data API may impose tighter limits or
  expire results earlier. Its [result cache](https://docs.aws.amazon.com/redshift/latest/mgmt/data-api.html)
  retains results independently of Prokrust staging and cleanup.
* Each AWS operation gets up to three attempts for transient failures.
  Submissions reuse the same idempotency token. Polling stops after 24
  status requests or the SDK deadline. Cancellation is best effort while
  the attempt still has time and request budget. A lost response or a hard
  deadline may leave a warehouse query running.
* Usage counts requests, buffered STS and Data API responses, table rows
  retrieved and staged bytes. These limits do not cap warehouse billing.
  Leave headroom for identity checks, metadata, polling and retries.

## Development

Run `sh scripts/check.sh` for formatting, Clippy, tests, chart rendering,
descriptor compatibility and SDK admission checks. An isolated loopback
fixture exercises the Rust AWS SDK against STS XML and Data API JSON for
both modes, with a transient submission failure and paginated result replay.
This suite uses no AWS resources. Live warehouse qualification requires an
enrolled cluster, trusted AWS role and a test warehouse with a query budget.

Licensed under Apache-2.0.

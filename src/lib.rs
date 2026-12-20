//! Immutable single-statement Amazon Redshift scans.
mod api;
mod data;
mod scan;
#[cfg(test)]
mod tests;

use async_trait::async_trait;
use aws_sdk_redshiftdata::types::Field as Cell;
use bytes::Bytes;
use connectrpc::ErrorCode;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, Result, RuntimeSettings, SelectorSchemas, SourceDiscovery,
    aws_identity::AwsRoleArn, make_selector, provider_config, source_config,
};
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::json;

use api::Api;
use data::Columns;

pub const CAPABILITIES: &[&str] = &[
    "atomic-source-snapshot",
    "browse",
    "inspect",
    "logical-rows",
    "probe",
    "source-byte-budget",
    "source-request-budget",
    "source-row-budget",
    "staged-byte-budget",
];
pub const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    region: String,
    role_arn: String,
    target_type: Target,
    target_name: String,
    database: String,
    schemas: Vec<String>,
    expected_user: String,
    auth_mode: Auth,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "secret_arn"
    )]
    secret_arn: Option<String>,
}

fn secret_arn<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Auth {
    Iam,
    SecretsManager,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Target {
    Cluster,
    Workgroup,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Policy {
    audience: String,
    bindings: Vec<Binding>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    workspace: String,
    spec: Config,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Table {
    schema: String,
    table: String,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Selection {
    Schema { schema: String },
    Table(Table),
}

impl Table {
    fn sql(&self) -> Result<String> {
        if !identifier(&self.schema) || !identifier(&self.table) {
            return Err(invalid_selection());
        }
        Ok(format!("\"{}\".\"{}\"", self.schema, self.table))
    }
}

fn identifier(value: &str) -> bool {
    (1..=127).contains(&value.len())
        && value
            .bytes()
            .enumerate()
            .all(|(i, b)| b.is_ascii_lowercase() || b == b'_' || (i != 0 && b.is_ascii_digit()))
}

impl Config {
    fn validate(&self) -> Result<()> {
        let schema = SelectorSchemas::new([("config-v1", CONNECTION_SCHEMA)])?;
        let spec = serde_json::to_value(self).map_err(|_| invalid_config())?;
        let role = AwsRoleArn::parse(&self.role_arn).map_err(|_| invalid_config())?;
        role.endpoint_suffix(&self.region)
            .map_err(|_| invalid_config())?;
        if schema
            .validate(&make_selector("config-v1", &spec)?)
            .is_err()
            || !identifier(&self.database)
            || self
                .schemas
                .iter()
                .any(|s| !identifier(s) || s.starts_with("pg_") || s == "information_schema")
            || self.target_name.contains(char::is_control)
            || self.expected_user.contains(char::is_control)
            || self.secret_arn.as_ref().is_some_and(|s| {
                s.contains(char::is_control)
                    || !s.starts_with(&format!(
                        "arn:{}:secretsmanager:{}:{}:secret:",
                        role.partition, self.region, role.account
                    ))
            })
            || (self.auth_mode == Auth::SecretsManager) != self.secret_arn.is_some()
        {
            return Err(invalid_config());
        }
        Ok(())
    }
}

pub struct Redshift {
    config: Config,
    key: hmac::Key,
}

impl Redshift {
    pub async fn from_environment() -> Result<Self> {
        let config = source_config()?;
        let runtime: RuntimeSettings = serde_json::from_str(
            &std::env::var("PROKRUST_CONNECTOR_RUNTIME_JSON").map_err(|_| invalid_config())?,
        )
        .map_err(|_| invalid_config())?;
        let key: [u8; 32] = tokio::fs::read("/etc/prokrust/connector/pages/key")
            .await
            .map_err(|_| invalid_config())?
            .try_into()
            .map_err(|_| invalid_config())?;
        Self::new(
            config,
            &runtime.identity.connection.namespace,
            provider_config()?,
            &key,
        )
    }

    fn new(config: Config, workspace: &str, policy: Policy, key: &[u8; 32]) -> Result<Self> {
        config.validate()?;
        if workspace.is_empty()
            || policy.audience != "sts.amazonaws.com"
            || !policy
                .bindings
                .iter()
                .any(|b| b.workspace == workspace && b.spec == config)
        {
            return Err(invalid_config());
        }
        let master = hmac::Key::new(hmac::HMAC_SHA256, key);
        let tag = hmac::sign(&master, b"prokrust/redshift/statement-snapshot/v1");
        Ok(Self {
            config,
            key: hmac::Key::new(hmac::HMAC_SHA256, tag.as_ref()),
        })
    }

    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn selection(&self, selector: &Selector) -> Result<Selection> {
        let parsed: Selection =
            serde_json::from_slice(&selector.canonical_json).map_err(|_| invalid_selection())?;
        match &parsed {
            Selection::Schema { schema } if self.config.schemas.contains(schema) => Ok(parsed),
            Selection::Table(t)
                if self.config.schemas.contains(&t.schema) && identifier(&t.table) =>
            {
                Ok(parsed)
            }
            _ => Err(invalid_selection()),
        }
    }

    fn table(&self, selector: &Selector) -> Result<Table> {
        let Selection::Table(table) = self.selection(selector)? else {
            return Err(invalid_selection());
        };
        Ok(table)
    }

    async fn list(
        &self,
        api: Option<&Api<'_>>,
        parent: Option<Selection>,
        page_size: u32,
        cursor: &[u8],
    ) -> Result<BrowseSourcesResponse> {
        if page_size == 0 {
            return Err(invalid_selection());
        }
        let after = std::str::from_utf8(cursor).map_err(|_| invalid_selection())?;
        if !cursor.is_empty() && !identifier(after) {
            return Err(invalid_selection());
        }
        let limit = page_size.min(256) as usize;
        let mut entries = Vec::new();
        match parent {
            None => {
                let mut schemas = self
                    .config
                    .schemas
                    .iter()
                    .filter(|s| s.as_str() > after)
                    .collect::<Vec<_>>();
                schemas.sort();
                for name in schemas {
                    entries.push(SourceEntry {
                        display_name: name.clone(),
                        category: "schema".into(),
                        selector: make_selector("v1", &json!({"kind":"schema","schema":name}))?
                            .into(),
                        ..Default::default()
                    });
                }
            }
            Some(Selection::Table(_)) => {}
            Some(Selection::Schema { schema }) => {
                if !self.config.schemas.contains(&schema) {
                    return Err(invalid_selection());
                }
                let api = api.ok_or_else(invalid_config)?;
                api.identify().await?;
                let sql = format!(
                    "SELECT table_name FROM svv_redshift_tables WHERE database_name=current_database() \
                    AND schema_name='{schema}' AND table_type='TABLE' AND table_name>'{after}' AND table_name ~ '^[a-z_][a-z0-9_]*$' \
                    ORDER BY table_name LIMIT {}",
                    limit + 1
                );
                let page = api.metadata(&sql, limit + 1).await?;
                let mut prev = after;
                for row in page.records() {
                    let [Cell::StringValue(name)] = row.as_slice() else {
                        return Err(malformed());
                    };
                    if !identifier(name) || name.as_str() <= prev {
                        return Err(malformed());
                    }
                    prev = name;
                    entries.push(SourceEntry {
                        display_name: name.clone(),
                        category: "table".into(),
                        selectable: true,
                        selector: make_selector(
                            "v1",
                            &json!({"kind":"table","schema":schema,"table":name}),
                        )?
                        .into(),
                        ..Default::default()
                    });
                }
            }
        }
        let next_page_token = if entries.len() > limit {
            entries.truncate(limit);
            entries
                .last()
                .ok_or_else(malformed)?
                .display_name
                .as_bytes()
                .to_vec()
        } else {
            vec![]
        };
        Ok(BrowseSourcesResponse {
            entries,
            next_page_token,
            ..Default::default()
        })
    }
}

impl Api<'_> {
    async fn columns(&self, table: &Table, projection: &[String]) -> Result<Columns> {
        let reference = table.sql()?;
        if !self.config.schemas.contains(&table.schema)
            || projection.len() > 128
            || projection.iter().any(|p| !identifier(p))
            || projection.windows(2).any(|p| p[0] >= p[1])
        {
            return Err(invalid_selection());
        }
        self.identify().await?;
        let catalog=self.metadata(&format!("SELECT table_name FROM svv_redshift_tables WHERE database_name=current_database() \
            AND schema_name='{}' AND table_name='{}' AND table_type='TABLE' LIMIT 1", table.schema, table.table),1).await?;
        if !matches!(catalog.records().first().map(Vec::as_slice),Some([Cell::StringValue(name)]) if name==&table.table)
        {
            return Err(Failure::new(
                ErrorCode::NotFound,
                "SOURCE_NOT_FOUND",
                "Redshift table is unavailable",
            ));
        }
        let fields = if projection.is_empty() {
            "*".to_owned()
        } else {
            projection
                .iter()
                .map(|v| format!("\"{v}\""))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let schema = self
            .metadata(&format!("SELECT {fields} FROM {reference} LIMIT 0"), 0)
            .await?;
        Columns::new(schema.column_metadata(), projection)
    }
}

#[async_trait]
impl SourceDiscovery for Redshift {
    async fn probe(&self, context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        context.source_rows(0)?;
        let api = Api::open(&self.config, context).await?;
        api.identify().await?;
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        page_size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        context.source_rows(0)?;
        let selection = parent.map(|s| self.selection(s)).transpose()?;
        let api = if matches!(&selection, Some(Selection::Schema { .. })) {
            Some(Api::open(&self.config, context).await?)
        } else {
            None
        };
        self.list(api.as_ref(), selection, page_size, &cursor).await
    }

    async fn inspect(
        &self,
        selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        context.source_rows(0)?;
        let table = self.table(selector)?;
        let api = Api::open(&self.config, context).await?;
        let columns = api.columns(&table, &[]).await?;
        Ok(InspectSourceResponse {
            schema: columns.fields().into(),
            detected_formats: vec!["parquet".into()],
            metadata: SourceMetadata {
                basis: "redshift-data-api".into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        })
    }
}

fn invalid_config() -> Failure {
    Failure::invalid(
        "SOURCE_CONFIG_INVALID",
        "Redshift connection requires an approved workspace, target and role binding",
    )
}
fn invalid_selection() -> Failure {
    Failure::invalid(
        "SELECTOR_INVALID",
        "Select an approved Redshift schema, table and projection",
    )
}
fn changed() -> Failure {
    Failure::new(
        ErrorCode::FailedPrecondition,
        "SOURCE_CHANGED",
        "Redshift statement expired or differs from the pinned source",
    )
}
fn malformed() -> Failure {
    Failure::corrupted("Unexpected Redshift response, schema or column value")
}

//! Pin the completed statement, authenticate its handle, replay the result by
//! NextToken from page zero and fail the whole attempt on inconsistent totals.
use aws_sdk_redshiftdata::operation::get_statement_result::GetStatementResultOutput;
use prokrust_connector_sdk::{
    OutputWriter, PartitionWriter, PartitionedSource, PlanDefinition, now, protocol::sha256_hex,
};
use std::collections::HashSet;

use super::*;
use api::Statement;

const TTL: i64 = 20 * 3600;
const MAX_DESCRIPTOR: usize = 65536;
const MAX_PAGES: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Frozen {
    identity: String,
    table: Table,
    projection: Vec<String>,
    pub(crate) columns: Columns,
    statement: Statement,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    frozen: Frozen,
    tag: String,
}

fn canonical(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json_canonicalizer::to_vec(value).map_err(|_| changed())?;
    if bytes.len() > MAX_DESCRIPTOR {
        return Err(Failure::invalid(
            "SOURCE_SNAPSHOT_LIMIT",
            "Redshift statement metadata exceeds 64 KiB",
        ));
    }
    Ok(bytes)
}

impl Redshift {
    fn locator(&self, t: &Table) -> String {
        format!(
            "redshift://{}/{}/{}/{}/{}",
            self.config.region, self.config.target_name, self.config.database, t.schema, t.table
        )
    }
    fn identity(&self, t: &Table) -> Result<String> {
        Ok(format!(
            "{}#source={}",
            self.locator(t),
            sha256_hex(&canonical(&self.config)?)
        ))
    }

    pub(crate) async fn freeze(
        &self,
        api: &Api<'_>,
        table: Table,
        projection: Vec<String>,
    ) -> Result<SourceView> {
        let columns = api.columns(&table, &projection).await?;
        let statement = api.execute(&columns.query(&table)?).await?;
        self.sign(table, projection, columns, statement)
    }

    pub(crate) fn sign(
        &self,
        table: Table,
        projection: Vec<String>,
        columns: Columns,
        statement: Statement,
    ) -> Result<SourceView> {
        let resolved = now();
        if statement.created > resolved.seconds + 60 || statement.created <= resolved.seconds - TTL
        {
            return Err(changed());
        }
        let mut expires = resolved.clone();
        expires.seconds = statement.created + TTL;
        expires.nanos = 0;
        let identity = self.identity(&table)?;
        let frozen = Frozen {
            identity: identity.clone(),
            table,
            projection,
            columns,
            statement,
        };
        let tag = hex::encode(hmac::sign(&self.key, &canonical(&frozen)?));
        Ok(SourceView {
            consistency: Consistency::AtomicSourceSnapshot.into(),
            source_identity: identity,
            snapshot_descriptor: canonical(&Signed { frozen, tag })?,
            resolved_at: resolved.into(),
            expires_at: expires.into(),
            ..Default::default()
        })
    }

    pub(crate) fn decode(&self, view: &SourceView) -> Result<Frozen> {
        if view.snapshot_descriptor.len() > MAX_DESCRIPTOR {
            return Err(changed());
        }
        let signed: Signed =
            serde_json::from_slice(&view.snapshot_descriptor).map_err(|_| changed())?;
        if canonical(&signed)? != view.snapshot_descriptor {
            return Err(changed());
        }
        let frozen = signed.frozen;
        hmac::verify(
            &self.key,
            &canonical(&frozen)?,
            &hex::decode(signed.tag).map_err(|_| changed())?,
        )
        .map_err(|_| changed())?;
        let expiry = frozen
            .statement
            .created
            .checked_add(TTL)
            .ok_or_else(changed)?;
        if !self.config.schemas.contains(&frozen.table.schema)
            || !identifier(&frozen.table.table)
            || !api::valid_id(&frozen.statement.id)
            || expiry <= now().seconds
            || view
                .expires_at
                .as_option()
                .is_none_or(|t| t.seconds != expiry || t.nanos != 0)
            || view.source_identity != frozen.identity
            || frozen.identity != self.identity(&frozen.table)?
            || view.consistency.as_known() != Some(Consistency::AtomicSourceSnapshot)
        {
            return Err(changed());
        }
        frozen.columns.validate(&frozen.projection)?;
        Ok(frozen)
    }
}

impl Frozen {
    pub(crate) async fn verify(&self, api: &Api<'_>) -> Result<()> {
        let id = &self.statement.id;
        let description = api.describe(id).await?;
        let sql = self.columns.query(&self.table)?;
        if Statement::verify(api.config, id, &sql, &description)? != self.statement {
            return Err(changed());
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Pages {
    next: Option<String>,
    seen: HashSet<String>,
    rows: u64,
    finished: bool,
}

impl Pages {
    pub(crate) async fn read(
        &mut self,
        frozen: &Frozen,
        api: &Api<'_>,
    ) -> Result<Option<GetStatementResultOutput>> {
        if self.finished {
            return Ok(None);
        }
        let page = api.page(&frozen.statement.id, self.next.as_deref()).await?;
        let n = page.records().len() as u64;
        api.meter.rows(n)?;
        self.accept(frozen, &page)?;
        Ok(Some(page))
    }

    pub(crate) fn accept(
        &mut self,
        frozen: &Frozen,
        page: &GetStatementResultOutput,
    ) -> Result<()> {
        let n = page.records().len() as u64;
        if self.finished {
            return Err(changed());
        }
        self.rows = self.rows.checked_add(n).ok_or_else(changed)?;
        if self.seen.is_empty() || !page.column_metadata().is_empty() {
            frozen.columns.check_page(page.column_metadata())?;
        }
        if page.total_num_rows() != frozen.statement.rows
            || self.rows > frozen.statement.rows as u64
        {
            return Err(changed());
        }
        self.next = page
            .next_token()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if let Some(next) = &self.next {
            if n == 0
                || next.len() > 16384
                || self.seen.len() >= MAX_PAGES - 1
                || !self.seen.insert(sha256_hex(next.as_bytes()))
            {
                return Err(malformed());
            }
        } else {
            if self.rows != frozen.statement.rows as u64 {
                return Err(changed());
            }
            self.finished = true;
        }
        Ok(())
    }
}

#[async_trait]
impl PartitionedSource for Redshift {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        context.source_rows(0)?;
        let options = &input.planning_options;
        if !options
            .accepted_consistency
            .contains(&Consistency::AtomicSourceSnapshot.into())
        {
            return Err(Failure::invalid(
                "SOURCE_VIEW_UNSUPPORTED",
                "Redshift requires an atomic statement result",
            ));
        }
        let table = self.table(&input.selector)?;
        let projection = &options.projected_source_fields;
        let api = Api::open(&self.config, context).await?;
        let view = match options.required_source_view.as_option() {
            Some(view) => {
                let frozen = self.decode(view)?;
                if frozen.table != table || frozen.projection != *projection {
                    return Err(changed());
                }
                frozen.verify(&api).await?;
                view.clone()
            }
            None => self.freeze(&api, table, projection.clone()).await?,
        };
        let frozen = self.decode(&view)?;
        partitions
            .append(
                sha256_hex(&view.snapshot_descriptor).into_bytes(),
                Some(frozen.statement.bytes as u64),
                Some(frozen.statement.rows as u64),
            )
            .await?;
        Ok(PlanDefinition {
            source_view: view,
            output_kind: OutputKind::LogicalRows,
            schema: Some(frozen.columns.fields()),
            max_parallelism: 1,
            release_descriptor: Bytes::new(),
            projected_source_fields: projection.clone(),
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        partition: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        context.source_rows(0)?;
        let view = &plan.source_view;
        let frozen = self.decode(view)?;
        let version = sha256_hex(&view.snapshot_descriptor);
        if plan.partition_count != 1
            || partition.ordinal != 0
            || partition.read_descriptor != version.as_bytes()
            || plan.projected_source_fields != frozen.projection
            || plan.schema.as_option() != Some(&frozen.columns.fields())
        {
            return Err(changed());
        }
        if context
            .budget()
            .max_source_rows
            .is_some_and(|n| n < frozen.statement.rows as u64)
        {
            return Err(Failure::new(
                ErrorCode::ResourceExhausted,
                "BUDGET_EXCEEDED",
                "Pinned Redshift result exceeds row budget",
            ));
        }
        let api = Api::open(&self.config, context).await?;
        frozen.verify(&api).await?;
        let source = SourceObject {
            source_id: sha256_hex(&canonical(&(&view.source_identity, &version))?),
            original_locator: self.locator(&frozen.table),
            version,
            ..Default::default()
        };
        let mut pages = Pages::default();
        let mut offset = 0;
        while let Some(page) = pages.read(&frozen, &api).await? {
            for rows in page.records().chunks(4096) {
                context.check()?;
                let batch = frozen.columns.batch(rows)?;
                let (data, lineage) = data::logical_pair(&batch, &source.source_id, offset)?;
                output
                    .logical(
                        data,
                        lineage,
                        SourceInventory {
                            sources: vec![source.clone()],
                            ..Default::default()
                        },
                        rows.len() as u64,
                    )
                    .await?;
                offset += rows.len() as u64;
            }
        }
        if offset != frozen.statement.rows as u64 {
            return Err(changed());
        }
        Ok(())
    }

    async fn release(&self, _: &ExecutionInput, _: Option<&ScanPlan>) -> Result<()> {
        // The Data API expires completed results and has no delete-results API.
        Ok(())
    }
}

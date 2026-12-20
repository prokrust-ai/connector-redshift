//! One exact mapping from Redshift metadata to SDK and Arrow columns.
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow::datatypes::{DataType as ArrowType, Field as ArrowField, Schema, TimeUnit};
use aws_sdk_redshiftdata::types::{ColumnMetadata, Field as Cell};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prokrust_connector_sdk::wire::{DataType, Field, RowSchema, TypeKind};
use prokrust_connector_sdk::{Failure, Result};
use serde::{Deserialize, Serialize};

use crate::{Table, api::MAX_ROWS, changed, identifier, malformed};

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Columns(Vec<Column>);

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    kind: Kind,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
enum Kind {
    Bool,
    Int,
    Float,
    Text,
    Date,
    Local,
    Utc,
    Decimal(u8, u8),
}

impl Column {
    fn parse(metadata: &ColumnMetadata) -> Result<Self> {
        let name = metadata
            .label()
            .filter(|s| !s.is_empty())
            .or_else(|| metadata.name())
            .ok_or_else(malformed)?;
        if !identifier(name) {
            return Err(unsupported());
        }
        let kind = match metadata
            .type_name()
            .ok_or_else(malformed)?
            .to_ascii_lowercase()
            .as_str()
        {
            "bool" | "boolean" => Kind::Bool,
            "int2" | "int4" | "int8" | "bigint" | "integer" | "smallint" | "int" => Kind::Int,
            "float4" | "float8" | "float" | "real" | "double precision" | "double" => Kind::Float,
            "text" | "varchar" | "character varying" | "bpchar" | "char" | "character" => {
                Kind::Text
            }
            "date" => Kind::Date,
            "timestamp" | "timestamp without time zone" => Kind::Local,
            "timestamptz" | "timestamp with time zone" => Kind::Utc,
            "decimal" | "numeric"
                if (1..=38).contains(&metadata.precision())
                    && (0..=metadata.precision()).contains(&metadata.scale()) =>
            {
                Kind::Decimal(metadata.precision() as u8, metadata.scale() as u8)
            }
            _ => return Err(unsupported()),
        };
        Ok(Self {
            name: name.to_owned(),
            kind,
        })
    }

    fn expr(&self) -> String {
        let name = format!("\"{}\"", self.name);
        // DATEDIFF produces integral boundary counts without losing fractions
        // to a floating point epoch or relying on a session's display format.
        match self.kind {
            Kind::Date => format!("datediff(day, DATE '1970-01-01', {name}) AS {name}"),
            Kind::Local => {
                format!("datediff(microsecond, TIMESTAMP '1970-01-01 00:00:00', {name}) AS {name}")
            }
            Kind::Utc => format!(
                "datediff(microsecond, TIMESTAMP '1970-01-01 00:00:00', timezone('UTC', {name})) AS {name}"
            ),
            _ => name,
        }
    }
    fn types(&self) -> (DataType, ArrowType) {
        let mut logical = DataType::default();
        let (kind, physical) = match self.kind {
            Kind::Bool => (TypeKind::Boolean, ArrowType::Boolean),
            Kind::Int => (TypeKind::Int64, ArrowType::Int64),
            Kind::Float => (TypeKind::Float64, ArrowType::Float64),
            Kind::Text => (TypeKind::Utf8, ArrowType::Utf8),

            Kind::Date => (TypeKind::Date32, ArrowType::Date32),
            Kind::Local => (
                TypeKind::LocalDatetimeMicros,
                ArrowType::Timestamp(TimeUnit::Microsecond, None),
            ),
            Kind::Utc => (
                TypeKind::TimestampMicrosUtc,
                ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
            Kind::Decimal(p, s) => {
                logical.decimal_precision = Some(u32::from(p));
                logical.decimal_scale = Some(u32::from(s));
                (TypeKind::Decimal128, ArrowType::Decimal128(p, s as i8))
            }
        };
        logical.kind = kind.into();
        (logical, physical)
    }

    fn array(&self, index: usize, rows: &[Vec<Cell>]) -> Result<ArrayRef> {
        macro_rules! values {
            ($variant:ident, $convert:expr) => {
                rows.iter()
                    .map(|row| match row.get(index) {
                        Some(Cell::IsNull(true)) => Ok(None),
                        Some(Cell::$variant(v)) => ($convert)(v).map(Some),
                        _ => Err(malformed()),
                    })
                    .collect::<Result<Vec<_>>>()?
            };
        }
        Ok(match self.kind {
            Kind::Bool => Arc::new(BooleanArray::from(values!(BooleanValue, |v: &bool| Ok(*v)))),
            Kind::Int => Arc::new(Int64Array::from(values!(LongValue, |v: &i64| Ok(*v)))),
            Kind::Float => Arc::new(Float64Array::from(values!(DoubleValue, |v: &f64| Ok(*v)))),
            Kind::Text => Arc::new(StringArray::from(values!(StringValue, |s: &String| Ok(
                s.clone()
            )))),
            Kind::Date => Arc::new(Date32Array::from(values!(LongValue, |v: &i64| {
                i32::try_from(*v).map_err(|_| malformed())
            }))),
            Kind::Local => Arc::new(TimestampMicrosecondArray::from(values!(
                LongValue,
                |v: &i64| Ok(*v)
            ))),
            Kind::Utc => Arc::new(
                TimestampMicrosecondArray::from(values!(LongValue, |v: &i64| Ok(*v)))
                    .with_timezone("UTC"),
            ),
            Kind::Decimal(p, s) => Arc::new(
                Decimal128Array::from(values!(StringValue, |v: &String| scaled(v, p, s)))
                    .with_precision_and_scale(p, s as i8)
                    .map_err(|_| malformed())?,
            ),
        })
    }
}

impl Columns {
    pub fn new(columns: &[ColumnMetadata], projection: &[String]) -> Result<Self> {
        let values = Self(columns.iter().map(Column::parse).collect::<Result<_>>()?);
        values.validate(projection)?;
        Ok(values)
    }

    pub fn validate(&self, projection: &[String]) -> Result<()> {
        let columns = &self.0;
        let mut names = std::collections::HashSet::new();
        if columns.is_empty()
            || columns.len() > 128
            || columns.iter().any(|c| {
                !identifier(&c.name)
                    || !names.insert(&c.name)
                    || matches!(c.kind,Kind::Decimal(p,s) if p==0 || p>38 || s>p)
            })
            || (!projection.is_empty() && !columns.iter().map(|c| &c.name).eq(projection))
        {
            return Err(unsupported());
        }
        Ok(())
    }

    pub fn fields(&self) -> RowSchema {
        RowSchema {
            fields: self
                .0
                .iter()
                .map(|col| Field {
                    name: col.name.clone(),
                    nullable: true,
                    r#type: col.types().0.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    pub fn query(&self, table: &Table) -> Result<String> {
        let fields = self
            .0
            .iter()
            .map(Column::expr)
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!(
            "SELECT {fields} FROM {} LIMIT {}",
            table.sql()?,
            MAX_ROWS + 1
        ))
    }

    pub fn check_page(&self, columns: &[ColumnMetadata]) -> Result<()> {
        if columns.len() != self.0.len() {
            return Err(changed());
        }
        for (raw, expected) in columns.iter().zip(&self.0) {
            let actual = Column::parse(raw)?;
            let physical = match expected.kind {
                Kind::Date | Kind::Utc | Kind::Local => Kind::Int,
                k => k,
            };
            if actual.name != expected.name || actual.kind != physical {
                return Err(changed());
            }
        }
        Ok(())
    }

    pub fn batch(&self, rows: &[Vec<Cell>]) -> Result<RecordBatch> {
        if rows.iter().any(|r| r.len() != self.0.len()) {
            return Err(malformed());
        }
        let schema = Schema::new(
            self.0
                .iter()
                .map(|c| ArrowField::new(&c.name, c.types().1, true))
                .collect::<Vec<_>>(),
        );
        let arrays = self
            .0
            .iter()
            .enumerate()
            .map(|(i, c)| c.array(i, rows))
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new(Arc::new(schema), arrays).map_err(|_| malformed())
    }
}

fn unsupported() -> Failure {
    Failure::invalid(
        "SOURCE_TYPE_UNSUPPORTED",
        "Expected at most 128 distinct supported Redshift columns",
    )
}
fn scaled(value: &str, precision: u8, scale: u8) -> Result<i128> {
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(malformed());
    }
    let fraction = fraction.trim_end_matches('0');
    if fraction.len() > scale as usize {
        return Err(Failure::invalid(
            "SOURCE_PRECISION_LOSS",
            "Value cannot be represented exactly at the supported scale",
        ));
    }
    let digits = whole
        .bytes()
        .chain(fraction.bytes())
        .chain(std::iter::repeat_n(b'0', scale as usize - fraction.len()));
    let n = digits
        .into_iter()
        .try_fold(0i128, |n, d| {
            n.checked_mul(10)?.checked_add(i128::from(d - b'0'))
        })
        .ok_or_else(malformed)?;
    if n >= 10i128.pow(u32::from(precision)) {
        return Err(malformed());
    }
    Ok(if value.starts_with('-') { -n } else { n })
}

pub(crate) fn logical_pair(
    batch: &RecordBatch,
    source_id: &str,
    offset: u64,
) -> Result<(Bytes, Bytes)> {
    let end = offset
        .checked_add(batch.num_rows() as u64)
        .ok_or_else(malformed)?;
    let lineage_schema = Arc::new(Schema::new(vec![
        ArrowField::new("source_id", ArrowType::Utf8, false),
        ArrowField::new("source_row", ArrowType::UInt64, false),
    ]));
    let lineage = RecordBatch::try_new(
        lineage_schema,
        vec![
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                source_id,
                batch.num_rows(),
            ))),
            Arc::new(UInt64Array::from_iter_values(offset..end)),
        ],
    )
    .map_err(|_| malformed())?;
    Ok((parquet(batch)?, parquet(&lineage)?))
}

fn parquet(batch: &RecordBatch) -> Result<Bytes> {
    let options = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(Vec::new(), batch.schema(), Some(options)).map_err(|_| malformed())?;
    writer.write(batch).map_err(|_| malformed())?;
    writer
        .into_inner()
        .map(Bytes::from)
        .map_err(|_| malformed())
}

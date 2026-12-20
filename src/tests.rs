use super::*;
use crate::api::{Meter, Statement};
use crate::scan::Pages;
use arrow::array::{Decimal128Array, UInt64Array};
use aws_sdk_redshiftdata::types::ColumnMetadata as Col;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prokrust_connector_sdk::now;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn example(secret: bool) -> Value {
    let mut value: Value = serde_json::from_str(if secret {
        include_str!("../examples/retail-secret.json")
    } else {
        include_str!("../examples/retail.json")
    })
    .unwrap();
    value["spec"].take()
}

fn provider(spec: Value, workspace: &str) -> Result<Redshift> {
    let policy =
        json!({"bindings":[{"workspace":"test","spec":spec}],"audience":"sts.amazonaws.com"});
    Redshift::new(
        serde_json::from_value(spec).map_err(|_| invalid_config())?,
        workspace,
        serde_json::from_value(policy).map_err(|_| invalid_config())?,
        &[7; 32],
    )
}

fn demo() -> Table {
    Table {
        schema: "retail".into(),
        table: "invoices".into(),
    }
}

#[test]
fn both_examples_and_exact_workspace_binding() {
    let selector: Value =
        serde_json::from_str(include_str!("../examples/invoices-selector.json")).unwrap();
    let selector = make_selector("v1", &selector["config"]).unwrap();
    Redshift::schemas().unwrap().validate(&selector).unwrap();
    for secret in [true, false] {
        let source = provider(example(secret), "test").unwrap();
        assert!(source.table(&selector).unwrap() == demo());
        assert!(provider(example(secret), "other").is_err());
        for bad in [
            json!({"kind":"table","schema":"secret","table":"invoices"}),
            json!({"kind":"table","schema":"retail","table":"a\";--"}),
            json!({"kind":"schema","schema":"retail"}),
            json!({"kind":"table","schema":"retail","table":"a.b"}),
            json!({"kind":"table","schema":"retail","table":"invoices","sql":"SELECT *"}),
        ] {
            assert!(source.table(&make_selector("v1", &bad).unwrap()).is_err());
        }
    }
}

#[test]
fn no_inline_credentials_account_confusion_or_ambient_endpoint() {
    for (key, val) in [
        ("region", json!("us-east-1.example")),
        ("region", json!("cn-north-1")),
        ("targetName", json!("name\n")),
        ("targetType", json!("other")),
        ("database", json!("a-b")),
        ("roleArn", json!("arn:aws:iam::123456789012:user/admin")),
        ("roleArn", json!("*")),
        ("schemas", json!(["retail", "retail"])),
        ("schemas", json!(["pg_catalog"])),
        ("password", json!("inline")),
        ("secretArn", Value::Null),
        ("secretArn", example(true)["secretArn"].clone()),
        ("authMode", json!("secretsManager")),
        ("endpoint", json!("http://external.invalid")),
    ] {
        let mut spec = example(false);
        spec[key] = val;
        assert!(provider(spec, "test").is_err(), "accepted {key}");
    }
    for bad in [
        "arn:aws:secretsmanager:us-east-2:123456789012:secret:retail-aBc123",
        "arn:aws:secretsmanager:us-east-1:000000000000:secret:retail-aBc123",
    ] {
        let mut spec = example(true);
        spec["secretArn"] = json!(bad);
        assert!(provider(spec, "test").is_err());
    }
}

fn column(name: &str, kind: &str) -> Col {
    Col::builder()
        .name(name)
        .type_name(kind)
        .precision(12)
        .scale(2)
        .build()
}

#[test]
fn strict_typed_pages_and_parquet_lineage() {
    let metadata = [
        column("price", "numeric"),
        column("placed", "timestamptz"),
        column("name", "varchar"),
    ];
    let columns = Columns::new(&metadata, &[]).unwrap();
    let sql = columns.query(&demo()).unwrap();
    assert!(sql.contains("timezone('UTC', \"placed\")"));
    assert!(sql.ends_with("FROM \"retail\".\"invoices\" LIMIT 10000001"));
    assert!(columns.check_page(&metadata).is_err());
    columns
        .check_page(&[
            column("price", "numeric"),
            column("placed", "int8"),
            column("name", "varchar"),
        ])
        .unwrap();
    for bad in ["12.345", "NaN", "12345678901.23"] {
        assert!(
            columns
                .batch(&[vec![
                    Cell::StringValue(bad.into()),
                    Cell::IsNull(true),
                    Cell::IsNull(true)
                ]])
                .is_err()
        );
    }
    assert!(columns.batch(&[vec![Cell::LongValue(5)]]).is_err());
    assert!(Columns::new(&[column("a", "super")], &[]).is_err());
    assert!(Columns::new(&[column("a", "float8"), column("a", "timestamp")], &[]).is_err());
    let batch = columns
        .batch(&[vec![
            Cell::StringValue("-123.45".into()),
            Cell::LongValue(92765),
            Cell::IsNull(true),
        ]])
        .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        -12345
    );
    let (data, lineage) = data::logical_pair(&batch, "source", 99).unwrap();
    let read = |bytes: Bytes| {
        ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    };
    assert_eq!(read(data), batch);
    assert_eq!(
        read(lineage)
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        99
    );
}

#[test]
fn signed_handles_cannot_cross_connections_or_change() {
    let source = provider(example(false), "test").unwrap();
    let statement = Statement {
        id: "00000000-0000-4000-a000-000000000001".into(),
        created: now().seconds,
        rows: 1,
        bytes: 51,
    };
    let columns = Columns::new(&[column("id", "int8")], &[]).unwrap();
    let mut view = source.sign(demo(), vec![], columns, statement).unwrap();
    source.decode(&view).unwrap();
    assert!(
        provider(example(true), "test")
            .unwrap()
            .decode(&view)
            .is_err()
    );
    let mut payload: Value = serde_json::from_slice(&view.snapshot_descriptor).unwrap();
    payload["frozen"]["statement"]["rows"] = json!(2);
    view.snapshot_descriptor = serde_json_canonicalizer::to_vec(&payload).unwrap();
    assert!(source.decode(&view).is_err());
}

#[derive(Default)]
struct Count {
    requests: AtomicU64,
    bytes: AtomicU64,
    rows: AtomicU64,
}
impl Meter for Count {
    fn request(&self) -> Result<()> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn bytes(&self, n: u64) -> Result<()> {
        self.bytes.fetch_add(n, Ordering::Relaxed);
        Ok(())
    }
    fn rows(&self, n: u64) -> Result<()> {
        self.rows.fetch_add(n, Ordering::Relaxed);
        Ok(())
    }
}

// An isolated loopback HTTP fixture accepts the real AWS SDK XML and JSON
// protocols. No source tokens, AWS accounts or live data are used.
async fn fixture(secret: bool) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut sql = String::new();
        let mut retried = None;
        let mut pages = 0;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let (headers, body) = loop {
                let mut buf = [0; 4096];
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                request.extend(&buf[..n]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let h = std::str::from_utf8(&request[..end]).unwrap().to_lowercase();
                    let size = h
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length: "))
                        .unwrap()
                        .parse::<usize>()
                        .unwrap();
                    if request.len() >= end + 4 + size {
                        break (h, std::str::from_utf8(&request[end + 4..]).unwrap());
                    }
                }
            };
            let mut code = "200 OK";
            let response = if body.contains("Action=AssumeRoleWithWebIdentity") {
                assert!(body.contains("WebIdentityToken=fixture"));
                "<AssumeRoleWithWebIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>TESTONLY</AccessKeyId><SecretAccessKey>fixture</SecretAccessKey><SessionToken>test-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".into()
            } else if body.contains("Action=GetCallerIdentity") {
                assert!(headers.contains("authorization: aws4-hmac-sha256"));
                "<GetCallerIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><GetCallerIdentityResult><Arn>arn:aws:sts::123456789012:assumed-role/retail-reader/prokrust-redshift</Arn><UserId>AROA123:prokrust-redshift</UserId><Account>123456789012</Account></GetCallerIdentityResult></GetCallerIdentityResponse>".into()
            } else {
                assert!(headers.contains("authorization: aws4-hmac-sha256"));
                let body: Value = serde_json::from_str(body).unwrap();
                let id = "00000000-0000-4000-a000-000000000001";
                let target = if secret {
                    "ClusterIdentifier"
                } else {
                    "WorkgroupName"
                };
                let spec = example(secret);
                let identify = sql.contains("current_user");
                let catalog = sql.contains("svv_redshift_tables");
                let schema = sql.ends_with("LIMIT 0");
                let count = if identify || catalog {
                    1
                } else if schema {
                    0
                } else {
                    2
                };
                if headers.contains(".executestatement") {
                    assert_eq!(body[target], "analytics-dev");
                    assert_eq!(body["Database"], "analytics");
                    assert_eq!(body["SecretArn"], spec["secretArn"]);
                    assert_eq!(pages, 0, "fresh SQL during replay");
                    sql = body["Sql"].as_str().unwrap().to_owned();
                    assert!(sql.starts_with("SELECT "));
                    if retried.is_none() {
                        retried = Some(body["ClientToken"].clone());
                        code = "500 Error";
                        json!({"__type":"InternalServerException","Message":"transient"})
                            .to_string()
                    } else {
                        if sql.contains("current_user") {
                            assert_eq!(retried.as_ref(), Some(&body["ClientToken"]));
                        }
                        json!({"Id":id}).to_string()
                    }
                } else if headers.contains(".describestatement") {
                    assert_eq!(body["Id"], id);
                    let mut out = json!({"Id":id,"Database":"analytics","QueryString":sql,"ResultRows":count,
                        "ResultSize":128,"HasResultSet":true,"Status":"FINISHED","CreatedAt":now().seconds});
                    out[target] = json!("analytics-dev");
                    if secret {
                        out["SecretArn"] = spec["secretArn"].clone();
                    }
                    out.to_string()
                } else {
                    assert!(headers.contains(".getstatementresult"));
                    assert_eq!(body["Id"], id);
                    let mut out = json!({"TotalNumRows":count,"ColumnMetadata":[{"name":"id","typeName":"int8"}]});
                    out["Records"] = if identify {
                        json!([[{"stringValue":"analytics"},{"stringValue":spec["expectedUser"]}]])
                    } else if catalog {
                        json!([[{"stringValue":"invoices"}]])
                    } else if schema {
                        json!([])
                    } else {
                        pages += 1;
                        if pages % 2 == 1 {
                            assert!(body["NextToken"].is_null());
                            out["NextToken"] = json!("second");
                            json!([[{"longValue":1}]])
                        } else {
                            assert_eq!(body["NextToken"], "second");
                            json!([[{"longValue":2}]])
                        }
                    };
                    out.to_string()
                }
            };
            let kind = if response.starts_with('<') {
                "text/xml"
            } else {
                "application/x-amz-json-1.1"
            };
            let out = format!(
                "HTTP/1.1 {code}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                response.len()
            );
            socket.write_all(out.as_bytes()).await.unwrap();
            if pages == 4 {
                break;
            }
        }
    });
    (url, task)
}

#[tokio::test]
async fn sdk_assumes_web_identity_then_replays_both_database_modes_from_page_zero() -> Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    for secret in [false, true] {
        let (url, task) = fixture(secret).await;
        let source = provider(example(secret), "test")?;
        let role = AwsRoleArn::parse(&source.config.role_arn).unwrap();
        let count = Count::default();
        let api = Api::connect(&source.config, &count, "fixture", &role, &url, &url).await?;
        let view = source.freeze(&api, demo(), vec!["id".into()]).await?;
        assert_eq!(count.rows.load(Ordering::Relaxed), 0);
        let frozen = source.decode(&view)?;
        for _ in 0..2 {
            let second = Api::connect(&source.config, &count, "fixture", &role, &url, &url).await?;
            frozen.verify(&second).await?;
            let mut pages = Pages::default();
            for expected in 1..=2 {
                let page = pages.read(&frozen, &second).await?.unwrap();
                assert_eq!(&page.records()[0][0], &Cell::LongValue(expected));
            }
            assert!(pages.read(&frozen, &second).await?.is_none());
        }
        task.await.unwrap();
        assert_eq!(count.rows.load(Ordering::Relaxed), 4);
        assert_eq!(count.requests.load(Ordering::Relaxed), 24);
        assert!(count.bytes.load(Ordering::Relaxed) > 0);
    }
    Ok(())
}

#[test]
fn failed_paging_cannot_publish_partial_or_repeated_results() {
    use aws_sdk_redshiftdata::operation::get_statement_result::GetStatementResultOutput;
    let source = provider(example(false), "test").unwrap();
    let statement = Statement {
        id: "00000000-0000-4000-a000-000000000001".into(),
        created: now().seconds,
        rows: 2,
        bytes: 120,
    };
    let columns = Columns::new(&[column("id", "int8")], &[]).unwrap();
    let view = source.sign(demo(), vec![], columns, statement).unwrap();
    let frozen = source.decode(&view).unwrap();
    let page = |token: Option<&str>, name: &str, total: i64| {
        GetStatementResultOutput::builder()
            .column_metadata(column(name, "int8"))
            .records(vec![Cell::LongValue(1)])
            .total_num_rows(total)
            .set_next_token(token.map(str::to_owned))
            .build()
            .unwrap()
    };
    assert!(
        Pages::default()
            .accept(&frozen, &page(None, "id", 2))
            .is_err()
    );
    assert!(
        Pages::default()
            .accept(&frozen, &page(Some("p"), "wrong_name", 2))
            .is_err()
    );
    assert!(
        Pages::default()
            .accept(&frozen, &page(Some("p"), "id", 3))
            .is_err()
    );
    let mut pages = Pages::default();
    pages.accept(&frozen, &page(Some("p"), "id", 2)).unwrap();
    assert!(pages.accept(&frozen, &page(Some("p"), "id", 2)).is_err());
}

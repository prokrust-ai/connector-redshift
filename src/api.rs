//! Redshift Data API only. No shared AWS profile, IMDS or staging credentials.
use crate::{Config, Target, changed, invalid_config, malformed};
use aws_credential_types::Credentials;
use aws_sdk_redshiftdata as redshift;
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::AfterDeserializationInterceptorContextRef},
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::config_bag::ConfigBag;
use connectrpc::ErrorCode;
use prokrust_connector_sdk::{AttemptContext, Failure, Result, aws_identity::AwsRoleArn};
use redshift::config::{Region, retry::RetryConfig};
use redshift::error::{ProvideErrorMetadata, SdkError};
use redshift::operation::describe_statement::DescribeStatementOutput;
use redshift::operation::get_statement_result::GetStatementResultOutput;
use redshift::types::{Field as Cell, ResultFormatString, StatusString};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::{
    fs,
    io::AsyncReadExt,
    time::{sleep, timeout},
};

pub trait Meter: Send + Sync {
    fn request(&self) -> Result<()>;
    fn bytes(&self, n: u64) -> Result<()>;
    fn rows(&self, n: u64) -> Result<()>;
}
impl Meter for AttemptContext {
    fn request(&self) -> Result<()> {
        self.source_request()
    }
    fn bytes(&self, n: u64) -> Result<()> {
        self.source_bytes(n)
    }
    fn rows(&self, n: u64) -> Result<()> {
        self.source_rows(n)
    }
}

#[derive(Debug, Default, Clone)]
struct Payload(Arc<AtomicUsize>);
impl Intercept for Payload {
    fn name(&self) -> &'static str {
        "ProkrustResponseSize"
    }
    fn read_after_deserialization(
        &self,
        ctx: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> std::result::Result<(), BoxError> {
        // These SDK operations use fully buffered JSON or XML responses.
        let size = ctx
            .response()
            .body()
            .bytes()
            .ok_or("missing buffered AWS response")?
            .len();
        self.0.store(size, Ordering::Relaxed);
        Ok(())
    }
}

fn denied() -> Failure {
    Failure::new(
        ErrorCode::PermissionDenied,
        "SOURCE_ACCESS_DENIED",
        "Redshift workload identity, database principal or access is invalid",
    )
}

async fn request<
    T,
    E: ProvideErrorMetadata,
    F: Future<Output = std::result::Result<T, SdkError<E>>>,
>(
    meter: &dyn Meter,
    send: impl Fn(Payload) -> F,
) -> Result<T> {
    for attempt in 0..3 {
        meter.request()?;
        let size = Payload::default();
        let response = timeout(Duration::from_secs(20), send(size.clone())).await;
        let n = size.0.load(Ordering::Relaxed);
        meter.bytes(n as u64)?;
        match response {
            Ok(Ok(v)) if n > 0 => return Ok(v),
            Ok(Ok(_)) => return Err(malformed()),
            Ok(Err(err)) => match err.as_service_error().and_then(ProvideErrorMetadata::code) {
                Some(
                    "AccessDenied"
                    | "AccessDeniedException"
                    | "UnauthorizedException"
                    | "InvalidIdentityToken"
                    | "ExpiredToken"
                    | "InvalidClientTokenId"
                    | "SignatureDoesNotMatch",
                ) => return Err(denied()),
                Some("ResourceNotFoundException") => return Err(changed()),
                Some(
                    "Throttling"
                    | "ThrottlingException"
                    | "RequestLimitExceeded"
                    | "InternalServerException"
                    | "ServiceUnavailable"
                    | "ActiveStatementsExceededException",
                )
                | None => {}
                _ => {
                    return Err(Failure::new(
                        ErrorCode::FailedPrecondition,
                        "SOURCE_REQUEST_FAILED",
                        "AWS rejected the Redshift operation",
                    ));
                }
            },
            Err(_) => {}
        }
        if attempt < 2 {
            let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0]);
            sleep(Duration::from_millis((250 << attempt) + jitter)).await;
        }
    }
    Err(Failure::unavailable(
        "SOURCE_UNAVAILABLE",
        "Redshift service request failed after bounded retries",
    ))
}

pub struct Api<'a> {
    pub config: &'a Config,
    pub client: redshift::Client,
    pub meter: &'a dyn Meter,
}

impl<'a> Api<'a> {
    pub async fn open(config: &'a Config, meter: &'a dyn Meter) -> Result<Self> {
        let mut token = String::new();
        fs::File::open("/var/run/prokrust/connector/source-identity/token")
            .await
            .map_err(|_| denied())?
            .take(32769)
            .read_to_string(&mut token)
            .await
            .map_err(|_| denied())?;
        if token.is_empty() || token.len() > 32768 || token.contains(char::is_whitespace) {
            return Err(denied());
        }
        let role = AwsRoleArn::parse(&config.role_arn).map_err(|_| invalid_config())?;
        let suffix = role
            .endpoint_suffix(&config.region)
            .map_err(|_| invalid_config())?;
        let sts = format!("https://sts.{}.{suffix}", config.region);
        let data = format!("https://redshift-data.{}.{suffix}", config.region);
        Self::connect(config, meter, &token, &role, &sts, &data).await
    }

    pub(crate) async fn connect(
        config: &'a Config,
        meter: &'a dyn Meter,
        token: &str,
        role: &AwsRoleArn,
        sts_url: &str,
        data_url: &str,
    ) -> Result<Self> {
        let region = Region::new(config.region.clone());
        let sts = || {
            aws_sdk_sts::Config::builder()
                .behavior_version_latest()
                .retry_config(RetryConfig::disabled())
                .region(region.clone())
                .endpoint_url(sts_url)
        };
        let assume = aws_sdk_sts::Client::from_conf(sts().build());
        let response = request(meter, |size| {
            assume
                .assume_role_with_web_identity()
                .role_arn(&config.role_arn)
                .role_session_name("prokrust-redshift")
                .duration_seconds(1800)
                .web_identity_token(token)
                .customize()
                .interceptor(size)
                .send()
        })
        .await?;
        let auth = response.credentials().ok_or_else(denied)?;
        let credentials = Credentials::new(
            auth.access_key_id(),
            auth.secret_access_key(),
            Some(auth.session_token().to_owned()),
            Some(
                auth.expiration()
                    .to_owned()
                    .try_into()
                    .map_err(|_| denied())?,
            ),
            "prokrust-redshift-oidc",
        );
        let sts =
            aws_sdk_sts::Client::from_conf(sts().credentials_provider(credentials.clone()).build());
        let identity = request(meter, |size| {
            sts.get_caller_identity()
                .customize()
                .interceptor(size)
                .send()
        })
        .await?;
        if !role.matches_caller(
            identity.account().ok_or_else(denied)?,
            identity.arn().ok_or_else(denied)?,
            identity.user_id().ok_or_else(denied)?,
        ) {
            return Err(denied());
        }
        let client = redshift::Client::from_conf(
            redshift::Config::builder()
                .behavior_version_latest()
                .region(region)
                .endpoint_url(data_url)
                .credentials_provider(credentials)
                .retry_config(RetryConfig::disabled())
                .build(),
        );
        Ok(Self {
            config,
            client,
            meter,
        })
    }

    pub async fn execute(&self, sql: &str) -> Result<Statement> {
        // Even if the first response is lost, every retry carries this same token.
        let token = uuid::Uuid::new_v4().to_string();
        let c = self.config;
        let response = request(self.meter, |size| {
            self.client
                .execute_statement()
                .database(&c.database)
                .sql(sql)
                .client_token(&token)
                .set_cluster_identifier(
                    (c.target_type == Target::Cluster).then(|| c.target_name.clone()),
                )
                .set_workgroup_name(
                    (c.target_type == Target::Workgroup).then(|| c.target_name.clone()),
                )
                .set_secret_arn(c.secret_arn.clone())
                .result_format(ResultFormatString::Json)
                .customize()
                .interceptor(size)
                .send()
        })
        .await?;
        let id = response
            .id()
            .filter(|id| valid_id(id))
            .ok_or_else(malformed)?;
        for _ in 0..24 {
            let description = match self.describe(id).await {
                Ok(description) => description,
                Err(err) => {
                    self.cancel(id).await;
                    return Err(err);
                }
            };
            match description.status() {
                Some(StatusString::Finished) => return Statement::verify(c, id, sql, &description),
                Some(StatusString::Submitted | StatusString::Started | StatusString::Picked) => {
                    sleep(Duration::from_millis(250)).await
                }
                Some(StatusString::Failed | StatusString::Aborted) => {
                    return Err(Failure::new(
                        ErrorCode::FailedPrecondition,
                        "SOURCE_QUERY_FAILED",
                        "Redshift rejected or aborted the generated SELECT",
                    ));
                }
                _ => {
                    self.cancel(id).await;
                    return Err(malformed());
                }
            }
        }
        self.cancel(id).await;
        Err(Failure::unavailable(
            "SOURCE_TIMEOUT",
            "Redshift statement exceeded the polling limit",
        ))
    }

    async fn cancel(&self, id: &str) {
        let _ = request(self.meter, |size| {
            self.client
                .cancel_statement()
                .id(id)
                .customize()
                .interceptor(size)
                .send()
        })
        .await;
    }

    pub async fn describe(&self, id: &str) -> Result<DescribeStatementOutput> {
        request(self.meter, |size| {
            self.client
                .describe_statement()
                .id(id)
                .wait_time_seconds(5)
                .customize()
                .interceptor(size)
                .send()
        })
        .await
    }

    pub async fn page(&self, id: &str, next: Option<&str>) -> Result<GetStatementResultOutput> {
        request(self.meter, |size| {
            self.client
                .get_statement_result()
                .id(id)
                .set_next_token(next.map(str::to_owned))
                .customize()
                .interceptor(size)
                .send()
        })
        .await
    }

    pub async fn metadata(&self, sql: &str, max_rows: usize) -> Result<GetStatementResultOutput> {
        let statement = self.execute(sql).await?;
        let page = self.page(&statement.id, None).await?;
        if page.next_token().is_some_and(|s| !s.is_empty())
            || page.records().len() > max_rows
            || page.records().len() as i64 != page.total_num_rows()
            || page.total_num_rows() != statement.rows
        {
            return Err(malformed());
        }
        Ok(page)
    }

    pub async fn identify(&self) -> Result<()> {
        let page = self
            .metadata("SELECT current_database(), current_user", 1)
            .await?;
        if !matches!(page.records().first().map(Vec::as_slice),
            Some([Cell::StringValue(db),Cell::StringValue(user)]) if db==&self.config.database && user==&self.config.expected_user)
        {
            return Err(denied());
        }
        Ok(())
    }
}

pub fn valid_id(value: &str) -> bool {
    value.len() == 36 && uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub const MAX_ROWS: i64 = 10_000_000;

#[derive(serde::Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Statement {
    pub id: String,
    pub created: i64,
    pub rows: i64,
    pub bytes: i64,
}
impl Statement {
    pub fn verify(c: &Config, id: &str, sql: &str, d: &DescribeStatementOutput) -> Result<Self> {
        let target = match c.target_type {
            Target::Cluster => d.cluster_identifier(),
            Target::Workgroup => d.workgroup_name(),
        };
        if !valid_id(id)
            || d.id() != id
            || target != Some(c.target_name.as_str())
            || d.database() != Some(c.database.as_str())
            || d.secret_arn() != c.secret_arn.as_deref()
            || d.status() != Some(&StatusString::Finished)
            || d.query_string() != Some(sql)
            || !d.query_parameters().is_empty()
            || !d.sub_statements().is_empty()
            || d.has_result_set() != Some(true)
            || d.result_format()
                .is_some_and(|fmt| *fmt != ResultFormatString::Json)
            || d.result_rows() < 0
            || d.result_size() < 0
        {
            return Err(changed());
        }
        if d.result_rows() > MAX_ROWS || d.result_size() > 500_000_000 {
            return Err(Failure::invalid(
                "SOURCE_RESULT_LIMIT",
                "Redshift result exceeds the connector limit",
            ));
        }
        Ok(Self {
            id: id.to_owned(),
            created: d.created_at().ok_or_else(changed)?.secs(),
            rows: d.result_rows(),
            bytes: d.result_size(),
        })
    }
}

// Copyright 2025 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use core::num::NonZeroU64;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

use anyhow::anyhow;
use phf::{Set, phf_set};
use risingwave_common::array::StreamChunk;
use risingwave_common::catalog::Schema;
use risingwave_common::types::DataType;
use risingwave_common::util::hash_util::XxHash64Builder;
use risingwave_pb::connector_service::{SinkMetadata, sink_metadata};
use risingwave_pb::stream_plan::PbSinkSchemaChange;
use serde::Deserialize;
use serde_with::{DisplayFromStr, serde_as};
use thiserror_ext::AsReport;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::time::{MissedTickBehavior, interval};
use tonic::async_trait;
use with_options::WithOptions;

use crate::connector_common::IcebergSinkCompactionUpdate;
use crate::enforce_secret::EnforceSecret;
use crate::sink::catalog::SinkId;
use crate::sink::coordinate::CoordinatedLogSinker;
use crate::sink::decouple_checkpoint_log_sink::default_commit_checkpoint_interval;
use crate::sink::file_sink::s3::S3Common;
use crate::sink::jdbc_jni_client::{self, JdbcJniClient};
use crate::sink::snowflake_redshift::{
    __OP, __ROW_ID, SnowflakeRedshiftSinkJdbcWriter, SnowflakeRedshiftSinkS3Writer,
};
use crate::sink::writer::SinkWriter;
use crate::sink::{
    Result, SINK_TYPE_APPEND_ONLY, SINK_TYPE_OPTION, SINK_TYPE_UPSERT,
    SinglePhaseCommitCoordinator, Sink, SinkCommitCoordinator, SinkError, SinkParam,
    SinkWriterParam,
};

pub const SNOWFLAKE_SINK_V2: &str = "snowflake_v2";
pub const SNOWFLAKE_CDC_PROTOCOL_VERSION_KEY: &str = "cdc.protocol.version";
pub const SNOWFLAKE_CDC_PROTOCOL_VERSION: u32 = 2;

const SNOWFLAKE_CDC_BATCH_TABLE_PREFIX: &str = "rw_snowflake_sink_cdc_batch";
const SNOWFLAKE_CDC_FILE_NAME_COLUMN: &str = "__rw_cdc_file_name";
const SNOWFLAKE_CDC_HANDOFF_MARKER_TASK_PREFIX: &str = "rw_snowflake_sink_cdc_handoff";
const SNOWFLAKE_CDC_HANDOFF_MARKER_TASK_COMMENT: &str =
    "RisingWave Snowflake CDC handoff marker. Do not modify.";
const SNOWFLAKE_CDC_MANIFEST_FILE_NAME_COLUMN: &str = "file_name";
const SNOWFLAKE_CDC_MANIFEST_TABLE_COMMENT: &str =
    "RisingWave Snowflake CDC file manifest. Do not modify.";
const SNOWFLAKE_CDC_MANIFEST_TABLE_PREFIX: &str = "rw_snowflake_sink_cdc_manifest";
const SNOWFLAKE_CDC_STAGE_SUFFIX: &str = "__rw_cdc_v2";
const SNOWFLAKE_CDC_TASK_PREFIX: &str = "rw_snowflake_sink_cdc_task";
const SNOWFLAKE_MAX_IDENTIFIER_LENGTH: usize = 255;
const SNOWFLAKE_TASK_QUIESCENCE_TIMEOUT_SECONDS: u32 = 60;
const SNOWFLAKE_LEGACY_PIPE_DRAIN_TIMEOUT_SECONDS: u32 = 600;

const AUTH_METHOD_PASSWORD: &str = "password";
const AUTH_METHOD_KEY_PAIR_FILE: &str = "key_pair_file";
const AUTH_METHOD_KEY_PAIR_OBJECT: &str = "key_pair_object";
const PROP_AUTH_METHOD: &str = "auth.method";

pub fn build_full_table_name(database: &str, schema_name: &str, table_name: &str) -> String {
    format!(r#""{}"."{}"."{}""#, database, schema_name, table_name)
}

fn build_snowflake_cdc_stage_path(target_table_name: &str, sink_id: SinkId) -> String {
    format!(
        "{target_table_name}{SNOWFLAKE_CDC_STAGE_SUFFIX}_{}",
        sink_id.as_raw_id()
    )
}

fn build_snowflake_cdc_batch_table_name(sink_id: u32) -> String {
    format!("{SNOWFLAKE_CDC_BATCH_TABLE_PREFIX}_{sink_id}")
}

fn snowflake_cdc_destination_hash(cdc_table_name: &str, target_table_name: &str) -> u64 {
    let mut hasher = XxHash64Builder.build_hasher();
    hasher.write(cdc_table_name.as_bytes());
    hasher.write_u8(0);
    hasher.write(target_table_name.as_bytes());
    hasher.finish()
}

fn build_snowflake_cdc_handoff_marker_task_name(target_table_name: &str) -> String {
    // The legacy pipe is target-scoped. Keep its completion marker independent of the sink ID and
    // intermediate table so a fully drained drop/recreate can recognize the retained paused pipe.
    let mut hasher = XxHash64Builder.build_hasher();
    hasher.write(target_table_name.as_bytes());
    format!(
        "{SNOWFLAKE_CDC_HANDOFF_MARKER_TASK_PREFIX}_{:016x}",
        hasher.finish()
    )
}

fn build_snowflake_cdc_manifest_table_name(
    cdc_table_name: &str,
    target_table_name: &str,
    sink_id: u32,
) -> String {
    format!(
        "{SNOWFLAKE_CDC_MANIFEST_TABLE_PREFIX}_{sink_id}_{:016x}",
        snowflake_cdc_destination_hash(cdc_table_name, target_table_name)
    )
}

fn is_snowflake_cdc_internal_column(column_name: &str) -> bool {
    [__ROW_ID, __OP, SNOWFLAKE_CDC_FILE_NAME_COLUMN]
        .iter()
        .any(|internal_name| column_name.eq_ignore_ascii_case(internal_name))
}

fn validate_snowflake_cdc_column_names<'a>(
    column_names: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    if let Some(column_name) = column_names
        .into_iter()
        .find(|column_name| is_snowflake_cdc_internal_column(column_name))
    {
        return Err(SinkError::Config(anyhow!(
            "Snowflake upsert sink column `{column_name}` conflicts with a RisingWave internal CDC column"
        )));
    }
    Ok(())
}

fn build_legacy_snowflake_merge_task_name(
    cdc_table_name: &str,
    target_table_name: &str,
) -> Option<String> {
    // Versions before sink-specific CDC staging used this shared task name. Keep it only for the
    // upgrade handoff so new sink coordinators never share ownership of a task. A legacy name over
    // Snowflake's identifier limit could never have existed, so skip migration SQL for it.
    let task_name = format!("rw_snowflake_sink_from_{cdc_table_name}_to_{target_table_name}");
    (task_name.chars().count() <= SNOWFLAKE_MAX_IDENTIFIER_LENGTH).then_some(task_name)
}

fn build_snowflake_merge_task_name(
    cdc_table_name: &str,
    target_table_name: &str,
    sink_id: u32,
) -> String {
    // Keep the task sink-specific so independently created sinks cannot replace each other's
    // durable Snowflake objects. Hash user-provided names to keep the generated identifier well
    // below Snowflake's limit while retaining the sink ID for operator diagnostics.
    format!(
        "{SNOWFLAKE_CDC_TASK_PREFIX}_{sink_id}_{:016x}",
        snowflake_cdc_destination_hash(cdc_table_name, target_table_name)
    )
}

#[serde_as]
#[derive(Debug, Clone, Deserialize, WithOptions)]
pub struct SnowflakeV2Config {
    #[serde(rename = "type")]
    pub r#type: String,

    #[serde(rename = "intermediate.table.name")]
    pub snowflake_cdc_table_name: Option<String>,

    #[serde(rename = "table.name")]
    pub snowflake_target_table_name: Option<String>,

    #[serde(rename = "database")]
    pub snowflake_database: Option<String>,

    #[serde(rename = "schema")]
    pub snowflake_schema: Option<String>,

    #[serde(default = "default_target_interval_schedule")]
    #[serde(rename = "write.target.interval.seconds")]
    #[serde_as(as = "DisplayFromStr")]
    pub writer_target_interval_seconds: u64,

    #[serde(default = "default_intermediate_interval_schedule")]
    #[serde(rename = "write.intermediate.interval.seconds")]
    #[serde_as(as = "DisplayFromStr")]
    pub write_intermediate_interval_seconds: u64,

    /// Warehouse for user-managed tasks. For serverless tasks, this is only selected on the
    /// coordinator's JDBC session when provided.
    #[serde(rename = "warehouse")]
    pub snowflake_warehouse: Option<String>,

    #[serde(default, rename = "task.serverless")]
    #[serde_as(as = "DisplayFromStr")]
    pub task_serverless: bool,

    #[serde(rename = "task.target_completion_interval")]
    pub task_target_completion_interval: Option<String>,

    /// Internal generation stamp persisted in new sink catalogs. Its absence identifies a sink
    /// created by the legacy Snowpipe-based CDC protocol.
    #[serde(rename = "cdc.protocol.version")]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub cdc_protocol_version: Option<u32>,

    #[serde(rename = "jdbc.url")]
    pub jdbc_url: Option<String>,

    #[serde(rename = "username")]
    pub username: Option<String>,

    #[serde(rename = "password")]
    pub password: Option<String>,

    // Authentication method control (password | key_pair_file | key_pair_object)
    #[serde(rename = "auth.method")]
    pub auth_method: Option<String>,

    // Key-pair authentication via connection Properties (Option 2: file-based)
    #[serde(rename = "private_key_file")]
    pub private_key_file: Option<String>,

    #[serde(rename = "private_key_file_pwd")]
    pub private_key_file_pwd: Option<String>,

    // Key-pair authentication via connection Properties (Option 1: object-based, PEM content)
    #[serde(rename = "private_key_pem")]
    pub private_key_pem: Option<String>,

    /// Commit every n(>0) checkpoints, default is 10.
    #[serde(default = "default_commit_checkpoint_interval")]
    #[serde_as(as = "DisplayFromStr")]
    #[with_option(allow_alter_on_fly)]
    pub commit_checkpoint_interval: u64,

    /// Enable auto schema change for upsert sink.
    /// If enabled, the sink will automatically alter the target table to add new columns.
    #[serde(default)]
    #[serde(rename = "auto.schema.change")]
    #[serde_as(as = "DisplayFromStr")]
    pub auto_schema_change: bool,

    #[serde(default)]
    #[serde(rename = "create_table_if_not_exists")]
    #[serde_as(as = "DisplayFromStr")]
    pub create_table_if_not_exists: bool,

    #[serde(default = "default_with_s3")]
    #[serde(rename = "with_s3")]
    #[serde_as(as = "DisplayFromStr")]
    pub with_s3: bool,

    #[serde(flatten)]
    pub s3_inner: Option<S3Common>,

    #[serde(rename = "stage")]
    pub stage: Option<String>,

    #[serde(flatten)]
    pub unknown_fields: std::collections::HashMap<String, String>,
}

crate::impl_sink_unknown_fields!(SnowflakeV2Config);

fn default_target_interval_schedule() -> u64 {
    3600 // Default to 1 hour
}

fn default_intermediate_interval_schedule() -> u64 {
    1800 // Default to 0.5 hour
}

fn default_with_s3() -> bool {
    true
}

impl SnowflakeV2Config {
    /// Build JDBC Properties for the Snowflake JDBC connection (no URL parameters).
    /// Returns (`jdbc_url`, `driver_properties`).
    /// - `driver_properties` are transformed/used by the Java runner and passed to `DriverManager::getConnection(url, props)`
    ///
    /// Note: This method assumes the config has been validated by `from_btreemap`.
    pub fn build_jdbc_connection_properties(&self) -> Result<(String, Vec<(String, String)>)> {
        let jdbc_url = self
            .jdbc_url
            .clone()
            .ok_or(SinkError::Config(anyhow!("jdbc.url is required")))?;
        let username = self
            .username
            .clone()
            .ok_or(SinkError::Config(anyhow!("username is required")))?;

        let mut connection_properties: Vec<(String, String)> = vec![("user".to_owned(), username)];
        if let Some(warehouse) = &self.snowflake_warehouse {
            connection_properties.push(("warehouse".to_owned(), warehouse.clone()));
        }

        // auth_method is guaranteed to be Some after validation in from_btreemap
        match self.auth_method.as_deref().unwrap() {
            AUTH_METHOD_PASSWORD => {
                // password is guaranteed to exist by from_btreemap validation
                connection_properties.push(("password".to_owned(), self.password.clone().unwrap()));
            }
            AUTH_METHOD_KEY_PAIR_FILE => {
                // private_key_file is guaranteed to exist by from_btreemap validation
                connection_properties.push((
                    "private_key_file".to_owned(),
                    self.private_key_file.clone().unwrap(),
                ));
                if let Some(pwd) = self.private_key_file_pwd.clone() {
                    connection_properties.push(("private_key_file_pwd".to_owned(), pwd));
                }
            }
            AUTH_METHOD_KEY_PAIR_OBJECT => {
                connection_properties.push((
                    PROP_AUTH_METHOD.to_owned(),
                    AUTH_METHOD_KEY_PAIR_OBJECT.to_owned(),
                ));
                // private_key_pem is guaranteed to exist by from_btreemap validation
                connection_properties.push((
                    "private_key_pem".to_owned(),
                    self.private_key_pem.clone().unwrap(),
                ));
                if let Some(pwd) = self.private_key_file_pwd.clone() {
                    connection_properties.push(("private_key_file_pwd".to_owned(), pwd));
                }
            }
            _ => {
                // This should never happen since from_btreemap validates auth_method
                unreachable!(
                    "Invalid auth_method - should have been caught during config validation"
                )
            }
        }

        Ok((jdbc_url, connection_properties))
    }

    pub fn from_btreemap(properties: &BTreeMap<String, String>) -> Result<Self> {
        let mut config =
            serde_json::from_value::<SnowflakeV2Config>(serde_json::to_value(properties).unwrap())
                .map_err(|e| SinkError::Config(anyhow!(e)))?;
        if config.r#type != SINK_TYPE_APPEND_ONLY && config.r#type != SINK_TYPE_UPSERT {
            return Err(SinkError::Config(anyhow!(
                "`{}` must be {}, or {}",
                SINK_TYPE_OPTION,
                SINK_TYPE_APPEND_ONLY,
                SINK_TYPE_UPSERT
            )));
        }
        if config.r#type == SINK_TYPE_UPSERT && !config.with_s3 {
            return Err(SinkError::Config(anyhow!(
                "Snowflake upsert sinks require `with_s3 = true` so all CDC rows are loaded by the serialized COPY INTO task"
            )));
        }
        let has_upsert_task_config = config.snowflake_cdc_table_name.is_some()
            || properties.contains_key("write.target.interval.seconds")
            || config.snowflake_warehouse.is_some()
            || config.task_serverless
            || config.task_target_completion_interval.is_some()
            || config.cdc_protocol_version.is_some();
        if config.r#type != SINK_TYPE_UPSERT && has_upsert_task_config {
            return Err(SinkError::Config(anyhow!(
                "`intermediate.table.name`, `write.target.interval.seconds`, `warehouse`, \
                 `task.serverless`, `task.target_completion_interval`, and \
                 `{SNOWFLAKE_CDC_PROTOCOL_VERSION_KEY}` require `{}` = {}",
                SINK_TYPE_OPTION,
                SINK_TYPE_UPSERT
            )));
        }
        if config.task_target_completion_interval.is_some() && !config.task_serverless {
            return Err(SinkError::Config(anyhow!(
                "`task.target_completion_interval` requires `task.serverless` to be true"
            )));
        }
        if let Some(version) = config.cdc_protocol_version
            && version != SNOWFLAKE_CDC_PROTOCOL_VERSION
        {
            return Err(SinkError::Config(anyhow!(
                "unsupported Snowflake CDC protocol version `{version}`"
            )));
        }
        // Normalize and validate authentication method
        let has_password = config.password.is_some();
        let has_file = config.private_key_file.is_some();
        let has_pem = config.private_key_pem.as_deref().is_some();

        let normalized_auth_method = match config
            .auth_method
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
        {
            Some(method) if method == AUTH_METHOD_PASSWORD => {
                if !has_password {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=password requires `password`"
                    )));
                }
                if has_file || has_pem {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=password must not set `private_key_file`/`private_key_pem`"
                    )));
                }
                AUTH_METHOD_PASSWORD.to_owned()
            }
            Some(method) if method == AUTH_METHOD_KEY_PAIR_FILE => {
                if !has_file {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=key_pair_file requires `private_key_file`"
                    )));
                }
                if has_password {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=key_pair_file must not set `password`"
                    )));
                }
                if has_pem {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=key_pair_file must not set `private_key_pem`"
                    )));
                }
                AUTH_METHOD_KEY_PAIR_FILE.to_owned()
            }
            Some(method) if method == AUTH_METHOD_KEY_PAIR_OBJECT => {
                if !has_pem {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=key_pair_object requires `private_key_pem`"
                    )));
                }
                if has_password {
                    return Err(SinkError::Config(anyhow!(
                        "auth.method=key_pair_object must not set `password`"
                    )));
                }
                AUTH_METHOD_KEY_PAIR_OBJECT.to_owned()
            }
            Some(other) => {
                return Err(SinkError::Config(anyhow!(
                    "invalid auth.method: {} (allowed: password | key_pair_file | key_pair_object)",
                    other
                )));
            }
            None => {
                // Infer auth method from supplied fields
                match (has_password, has_file, has_pem) {
                    (true, false, false) => AUTH_METHOD_PASSWORD.to_owned(),
                    (false, true, false) => AUTH_METHOD_KEY_PAIR_FILE.to_owned(),
                    (false, false, true) => AUTH_METHOD_KEY_PAIR_OBJECT.to_owned(),
                    (true, true, _) | (true, _, true) | (false, true, true) => {
                        return Err(SinkError::Config(anyhow!(
                            "ambiguous auth: multiple auth options provided; remove one or set `auth.method`"
                        )));
                    }
                    _ => {
                        return Err(SinkError::Config(anyhow!(
                            "no authentication configured: set either `password`, or `private_key_file`, or `private_key_pem` (or provide `auth.method`)"
                        )));
                    }
                }
            }
        };
        config.auth_method = Some(normalized_auth_method);
        Ok(config)
    }

    pub fn build_snowflake_task_ctx_jdbc_client(
        &self,
        is_append_only: bool,
        schema: &Schema,
        pk_indices: &Vec<usize>,
        sink_id: SinkId,
    ) -> Result<Option<(SnowflakeTaskContext, JdbcJniClient)>> {
        if !self.auto_schema_change
            && is_append_only
            && !self.create_table_if_not_exists
            && !self.with_s3
        {
            // append-only + no auto schema change is not need to create a client
            return Ok(None);
        }
        let target_table_name = self
            .snowflake_target_table_name
            .clone()
            .ok_or(SinkError::Config(anyhow!("table.name is required")))?;
        let database = self
            .snowflake_database
            .clone()
            .ok_or(SinkError::Config(anyhow!("database is required")))?;
        let schema_name = self
            .snowflake_schema
            .clone()
            .ok_or(SinkError::Config(anyhow!("schema is required")))?;
        let mut snowflake_task_ctx = SnowflakeTaskContext {
            target_table_name: target_table_name.clone(),
            database,
            schema_name,
            schema: schema.clone(),
            sink_id: sink_id.as_raw_id(),
            ..Default::default()
        };

        let (jdbc_url, connection_properties) = self.build_jdbc_connection_properties()?;
        let client = JdbcJniClient::new_with_props(jdbc_url, connection_properties)?;

        if self.with_s3 {
            let stage = self
                .stage
                .clone()
                .ok_or(SinkError::Config(anyhow!("stage is required")))?;
            snowflake_task_ctx.stage = Some(stage);
            if is_append_only {
                snowflake_task_ctx.pipe_name = Some(format!("{}_pipe", target_table_name));
                snowflake_task_ctx.stage_path = Some(target_table_name.clone());
            } else {
                snowflake_task_ctx.stage_path =
                    Some(build_snowflake_cdc_stage_path(&target_table_name, sink_id));
            }
        }
        if !is_append_only {
            let cdc_table_name = self
                .snowflake_cdc_table_name
                .clone()
                .ok_or(SinkError::Config(anyhow!(
                    "intermediate.table.name is required"
                )))?;
            if target_table_name == cdc_table_name {
                return Err(SinkError::Config(anyhow!(
                    "Snowflake target and intermediate table names must be different"
                )));
            }
            let batch_table_name = build_snowflake_cdc_batch_table_name(snowflake_task_ctx.sink_id);
            let manifest_table_name = build_snowflake_cdc_manifest_table_name(
                &cdc_table_name,
                &target_table_name,
                snowflake_task_ctx.sink_id,
            );
            if [batch_table_name.as_str(), manifest_table_name.as_str()]
                .contains(&target_table_name.as_str())
                || [batch_table_name.as_str(), manifest_table_name.as_str()]
                    .contains(&cdc_table_name.as_str())
            {
                return Err(SinkError::Config(anyhow!(
                    "Snowflake target and intermediate table names conflict with a RisingWave internal CDC table"
                )));
            }
            validate_snowflake_cdc_column_names(
                schema.fields.iter().map(|field| field.name.as_str()),
            )?;
            snowflake_task_ctx.cdc_table_name = Some(cdc_table_name.clone());
            snowflake_task_ctx.is_current_cdc_protocol =
                self.cdc_protocol_version == Some(SNOWFLAKE_CDC_PROTOCOL_VERSION);
            snowflake_task_ctx.writer_target_interval_seconds = self.writer_target_interval_seconds;
            snowflake_task_ctx.task_serverless = self.task_serverless;
            snowflake_task_ctx.task_target_completion_interval =
                self.task_target_completion_interval.clone();
            if !self.task_serverless {
                snowflake_task_ctx.warehouse = Some(
                    self.snowflake_warehouse
                        .clone()
                        .ok_or(SinkError::Config(anyhow!("warehouse is required")))?,
                );
            }
            let pk_column_names: Vec<_> = schema
                .fields
                .iter()
                .enumerate()
                .filter(|(index, _)| pk_indices.contains(index))
                .map(|(_, field)| field.name.clone())
                .collect();
            if pk_column_names.is_empty() {
                return Err(SinkError::Config(anyhow!(
                    "Primary key columns not found. Please set the `primary_key` column in the sink properties, or ensure that the sink contains the primary key columns from the upstream."
                )));
            }
            snowflake_task_ctx.pk_column_names = Some(pk_column_names);
            snowflake_task_ctx.all_column_names = Some(
                schema
                    .fields
                    .iter()
                    .map(|field| field.name.clone())
                    .collect(),
            );
            snowflake_task_ctx.task_name = Some(build_snowflake_merge_task_name(
                &cdc_table_name,
                &target_table_name,
                snowflake_task_ctx.sink_id,
            ));
        }
        Ok(Some((snowflake_task_ctx, client)))
    }
}

impl EnforceSecret for SnowflakeV2Config {
    const ENFORCE_SECRET_PROPERTIES: Set<&'static str> = phf_set! {
        "username",
        "password",
        "jdbc.url",
        // Key-pair authentication secrets
        "private_key_file_pwd",
        "private_key_pem",
    };
}

#[derive(Clone, Debug)]
pub struct SnowflakeV2Sink {
    config: SnowflakeV2Config,
    schema: Schema,
    pk_indices: Vec<usize>,
    is_append_only: bool,
    param: SinkParam,
}

impl EnforceSecret for SnowflakeV2Sink {
    fn enforce_secret<'a>(
        prop_iter: impl Iterator<Item = &'a str>,
    ) -> crate::sink::ConnectorResult<()> {
        for prop in prop_iter {
            SnowflakeV2Config::enforce_one(prop)?;
        }
        Ok(())
    }
}

impl TryFrom<SinkParam> for SnowflakeV2Sink {
    type Error = SinkError;

    fn try_from(param: SinkParam) -> std::result::Result<Self, Self::Error> {
        let schema = param.schema();
        let config = SnowflakeV2Config::from_btreemap(&param.properties)?;
        let is_append_only = param.sink_type.is_append_only();
        let pk_indices = param.downstream_pk_or_empty();
        Ok(Self {
            config,
            schema,
            pk_indices,
            is_append_only,
            param,
        })
    }
}

impl Sink for SnowflakeV2Sink {
    type LogSinker = CoordinatedLogSinker<SnowflakeSinkWriter>;

    const SINK_NAME: &'static str = SNOWFLAKE_SINK_V2;

    crate::impl_validate_sink_unknown_fields!();

    async fn validate(&self) -> Result<()> {
        risingwave_common::license::Feature::SnowflakeSink
            .check_available()
            .map_err(|e| anyhow::anyhow!(e))?;
        if let Some((snowflake_task_ctx, client)) =
            self.config.build_snowflake_task_ctx_jdbc_client(
                self.is_append_only,
                &self.schema,
                &self.pk_indices,
                self.param.sink_id,
            )?
        {
            let client = SnowflakeJniClient::new(client, snowflake_task_ctx);
            client.execute_create_table().await?;
            client.execute_create_pipe().await?;
        }

        Ok(())
    }

    fn support_schema_change() -> bool {
        true
    }

    fn validate_alter_config(config: &BTreeMap<String, String>) -> Result<()> {
        SnowflakeV2Config::from_btreemap(config)?;
        Ok(())
    }

    async fn new_log_sinker(
        &self,
        writer_param: crate::sink::SinkWriterParam,
    ) -> Result<Self::LogSinker> {
        let writer = SnowflakeSinkWriter::new(
            self.config.clone(),
            self.is_append_only,
            writer_param.clone(),
            self.param.clone(),
        )
        .await?;

        let commit_checkpoint_interval =
            NonZeroU64::new(self.config.commit_checkpoint_interval).expect(
                "commit_checkpoint_interval should be greater than 0, and it should be checked in config validation",
            );

        CoordinatedLogSinker::new(
            &writer_param,
            self.param.clone(),
            writer,
            commit_checkpoint_interval,
        )
        .await
    }

    fn is_coordinated_sink(&self) -> bool {
        true
    }

    async fn new_coordinator(
        &self,
        _iceberg_compact_stat_sender: Option<UnboundedSender<IcebergSinkCompactionUpdate>>,
    ) -> Result<SinkCommitCoordinator> {
        let coordinator = SnowflakeSinkCommitter::new(
            self.config.clone(),
            &self.schema,
            &self.pk_indices,
            self.is_append_only,
            self.param.sink_id,
        )?;
        Ok(SinkCommitCoordinator::SinglePhase(Box::new(coordinator)))
    }
}

pub enum SnowflakeSinkWriter {
    S3(SnowflakeRedshiftSinkS3Writer),
    Jdbc(SnowflakeRedshiftSinkJdbcWriter),
}

impl SnowflakeSinkWriter {
    pub async fn new(
        config: SnowflakeV2Config,
        is_append_only: bool,
        writer_param: SinkWriterParam,
        param: SinkParam,
    ) -> Result<Self> {
        let schema = param.schema();
        let database = config.snowflake_database.ok_or_else(|| {
            SinkError::Config(anyhow!("database is required for Snowflake JDBC sink"))
        })?;
        let schema_name = config.snowflake_schema.ok_or_else(|| {
            SinkError::Config(anyhow!("schema is required for Snowflake JDBC sink"))
        })?;
        let table_name = config.snowflake_target_table_name.ok_or_else(|| {
            SinkError::Config(anyhow!("table.name is required for Snowflake JDBC sink"))
        })?;
        if config.with_s3 {
            let staging_path = if is_append_only {
                table_name.clone()
            } else {
                build_snowflake_cdc_stage_path(&table_name, writer_param.sink_id)
            };
            let s3_writer = SnowflakeRedshiftSinkS3Writer::new(
                config.s3_inner.ok_or_else(|| {
                    SinkError::Config(anyhow!(
                        "S3 configuration is required for Snowflake S3 sink"
                    ))
                })?,
                schema,
                Some(writer_param.actor_id.as_raw_id()),
                is_append_only,
                staging_path,
            )?;
            Ok(Self::S3(s3_writer))
        } else {
            let jdbc_writer = SnowflakeRedshiftSinkJdbcWriter::new(
                is_append_only,
                writer_param,
                param,
                build_full_table_name(&database, &schema_name, &table_name),
            )
            .await?;
            Ok(Self::Jdbc(jdbc_writer))
        }
    }
}

#[async_trait]
impl SinkWriter for SnowflakeSinkWriter {
    type CommitMetadata = Option<SinkMetadata>;

    async fn begin_epoch(&mut self, epoch: u64) -> Result<()> {
        match self {
            Self::S3(writer) => writer.begin_epoch(epoch),
            Self::Jdbc(writer) => writer.begin_epoch(epoch).await,
        }
    }

    async fn write_batch(&mut self, chunk: StreamChunk) -> Result<()> {
        match self {
            Self::S3(writer) => writer.write_batch(chunk).await,
            Self::Jdbc(writer) => writer.write_batch(chunk).await,
        }
    }

    async fn barrier(&mut self, is_checkpoint: bool) -> Result<Option<SinkMetadata>> {
        match self {
            Self::S3(writer) => {
                writer.barrier(is_checkpoint).await?;
            }
            Self::Jdbc(writer) => {
                writer.barrier(is_checkpoint).await?;
            }
        }
        Ok(Some(SinkMetadata {
            metadata: Some(sink_metadata::Metadata::Serialized(
                risingwave_pb::connector_service::sink_metadata::SerializedMetadata {
                    metadata: vec![],
                },
            )),
        }))
    }

    async fn abort(&mut self) -> Result<()> {
        if let Self::Jdbc(writer) = self {
            writer.abort().await
        } else {
            Ok(())
        }
    }
}

#[derive(Default, Clone)]
pub struct SnowflakeTaskContext {
    // required for task creation
    pub target_table_name: String,
    pub database: String,
    pub schema_name: String,
    pub schema: Schema,
    pub sink_id: u32,

    // only upsert
    pub task_name: Option<String>,
    pub cdc_table_name: Option<String>,
    pub writer_target_interval_seconds: u64,
    pub warehouse: Option<String>,
    pub task_serverless: bool,
    pub task_target_completion_interval: Option<String>,
    pub pk_column_names: Option<Vec<String>>,
    pub all_column_names: Option<Vec<String>>,
    pub is_current_cdc_protocol: bool,

    // only s3 writer
    pub stage: Option<String>,
    pub stage_path: Option<String>,
    pub pipe_name: Option<String>,
}
pub struct SnowflakeSinkCommitter {
    client: Option<SnowflakeJniClient>,
    _periodic_task_handle: Option<tokio::task::JoinHandle<()>>,
    shutdown_sender: Option<tokio::sync::mpsc::UnboundedSender<()>>,
}

impl SnowflakeSinkCommitter {
    pub fn new(
        config: SnowflakeV2Config,
        schema: &Schema,
        pk_indices: &Vec<usize>,
        is_append_only: bool,
        sink_id: SinkId,
    ) -> Result<Self> {
        let (client, periodic_task_handle, shutdown_sender) =
            if let Some((snowflake_task_ctx, client)) = config
                .build_snowflake_task_ctx_jdbc_client(is_append_only, schema, pk_indices, sink_id)?
            {
                let (periodic_task_handle, shutdown_sender) =
                    if snowflake_task_ctx.pipe_name.is_some() {
                        let (shutdown_sender, shutdown_receiver) = unbounded_channel();
                        let snowflake_client =
                            SnowflakeJniClient::new(client.clone(), snowflake_task_ctx.clone());
                        let periodic_task_handle = tokio::spawn(async move {
                            Self::run_periodic_query_task(
                                snowflake_client,
                                config.write_intermediate_interval_seconds,
                                sink_id,
                                shutdown_receiver,
                            )
                            .await;
                        });
                        (Some(periodic_task_handle), Some(shutdown_sender))
                    } else {
                        (None, None)
                    };
                (
                    Some(SnowflakeJniClient::new(client, snowflake_task_ctx)),
                    periodic_task_handle,
                    shutdown_sender,
                )
            } else {
                (None, None, None)
            };

        Ok(Self {
            client,
            _periodic_task_handle: periodic_task_handle,
            shutdown_sender,
        })
    }

    async fn run_periodic_query_task(
        client: SnowflakeJniClient,
        write_intermediate_interval_seconds: u64,
        sink_id: SinkId,
        mut shutdown_receiver: tokio::sync::mpsc::UnboundedReceiver<()>,
    ) {
        let mut copy_timer = interval(Duration::from_secs(write_intermediate_interval_seconds));
        copy_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = shutdown_receiver.recv() => break,
                _ = copy_timer.tick() => {
                    if let Err(e) = async {
                        client.execute_flush_pipe().await?;
                        Ok::<(),SinkError>(())
                    }.await {
                        tracing::error!("Failed to execute copy into task for sink id {}: {}", sink_id, e.as_report());
                    }
                }
            }
        }
        tracing::info!("Periodic query task stopped for sink id {}", sink_id);
    }
}

#[async_trait]
impl SinglePhaseCommitCoordinator for SnowflakeSinkCommitter {
    async fn init(&mut self) -> Result<()> {
        if let Some(client) = &self.client {
            // Todo: move this to validate
            // Quiesce this sink's task on restart, then retire the shared task used by older
            // versions before enabling the destination-scoped replacement.
            client.execute_quiesce_merge_into_task().await?;
            client.execute_quiesce_legacy_merge_into_task().await?;
            client.execute_prepare_cdc_file_manifest().await?;
            client.execute_drain_legacy_pipe().await?;
            client.execute_drop_legacy_merge_into_task().await?;
            client.execute_create_pipe().await?;
            client.execute_create_merge_into_task().await?;
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        if let Some(sender) = self.shutdown_sender.take() {
            let _ = sender.send(()); // Ignore the result, as the receiver may have been dropped.
        }
        if let Some(client) = &self.client {
            client.execute_quiesce_merge_into_task().await?;
            client.execute_drop_task().await?;
        }
        Ok(())
    }

    async fn commit_data(&mut self, _epoch: u64, _metadata: Vec<SinkMetadata>) -> Result<()> {
        Ok(())
    }

    async fn commit_schema_change(
        &mut self,
        _epoch: u64,
        schema_change: PbSinkSchemaChange,
    ) -> Result<()> {
        use risingwave_pb::stream_plan::sink_schema_change::PbOp as SinkSchemaChangeOp;
        let schema_change_op = schema_change
            .op
            .ok_or_else(|| SinkError::Coordinator(anyhow!("Invalid schema change operation")))?;
        let SinkSchemaChangeOp::AddColumns(add_columns) = schema_change_op else {
            return Err(SinkError::Coordinator(anyhow!(
                "Only AddColumns schema change is supported for Snowflake sink"
            )));
        };
        validate_snowflake_cdc_column_names(
            add_columns.fields.iter().map(|field| field.name.as_str()),
        )?;
        let client = self.client.as_mut().ok_or_else(|| {
            SinkError::Config(anyhow!("Snowflake sink committer is not initialized."))
        })?;
        client
            .execute_alter_add_columns(
                &add_columns
                    .fields
                    .into_iter()
                    .map(|f| {
                        let dt = DataType::from(f.data_type.unwrap());
                        Ok((f.name, convert_snowflake_data_type(&dt)?))
                    })
                    .collect::<Result<Vec<_>>>()?,
            )
            .await
    }
}

impl Drop for SnowflakeSinkCommitter {
    fn drop(&mut self) {
        if let Some(sender) = self.shutdown_sender.take() {
            let _ = sender.send(()); // Ignore the result, as the receiver may have been dropped.
        }
        // Remote cleanup is awaited by `shutdown`. `Drop` only stops the local periodic task so it
        // cannot race with a replacement coordinator during failover or recovery.
    }
}

pub struct SnowflakeJniClient {
    jdbc_client: JdbcJniClient,
    snowflake_task_context: SnowflakeTaskContext,
}

impl SnowflakeJniClient {
    pub fn new(jdbc_client: JdbcJniClient, snowflake_task_context: SnowflakeTaskContext) -> Self {
        Self {
            jdbc_client,
            snowflake_task_context,
        }
    }

    pub async fn execute_alter_add_columns(
        &mut self,
        columns: &Vec<(String, String)>,
    ) -> Result<()> {
        // Dropping or replacing a Snowflake task does not cancel its current execution.
        self.execute_quiesce_merge_into_task().await?;
        self.execute_drop_task().await?;
        if let Some(names) = self.snowflake_task_context.all_column_names.as_mut() {
            names.extend(columns.iter().map(|(name, _)| name.clone()));
        }
        if let Some(cdc_table_name) = &self.snowflake_task_context.cdc_table_name {
            let alter_add_column_cdc_table_sql = build_alter_add_column_sql(
                cdc_table_name,
                &self.snowflake_task_context.database,
                &self.snowflake_task_context.schema_name,
                columns,
            );
            self.jdbc_client
                .execute_sql_sync(vec![alter_add_column_cdc_table_sql])
                .await?;
        }

        let alter_add_column_target_table_sql = build_alter_add_column_sql(
            &self.snowflake_task_context.target_table_name,
            &self.snowflake_task_context.database,
            &self.snowflake_task_context.schema_name,
            columns,
        );
        self.jdbc_client
            .execute_sql_sync(vec![alter_add_column_target_table_sql])
            .await?;

        self.execute_create_merge_into_task().await?;
        Ok(())
    }

    pub async fn execute_create_merge_into_task(&self) -> Result<()> {
        if self.snowflake_task_context.task_name.is_some() {
            let create_task_sql = build_create_merge_into_task_sql(&self.snowflake_task_context);
            let start_task_sql = build_start_task_sql(&self.snowflake_task_context);
            self.jdbc_client
                .execute_sql_sync(vec![create_task_sql])
                .await?;
            self.jdbc_client
                .execute_sql_sync(vec![start_task_sql])
                .await?;
        }
        Ok(())
    }

    pub async fn execute_quiesce_merge_into_task(&self) -> Result<()> {
        if let Some(task_name) = self.snowflake_task_context.task_name.as_deref() {
            self.execute_quiesce_named_task(task_name).await?;
        }
        Ok(())
    }

    pub async fn execute_quiesce_legacy_merge_into_task(&self) -> Result<()> {
        if let Some(task_name) = self.legacy_merge_task_name() {
            self.execute_quiesce_named_task(&task_name).await?;
        }
        Ok(())
    }

    async fn execute_quiesce_named_task(&self, task_name: &str) -> Result<()> {
        self.jdbc_client
            .execute_sql_sync(build_quiesce_task_sqls_for_name(
                &self.snowflake_task_context,
                task_name,
            ))
            .await?;
        Ok(())
    }

    pub async fn execute_drop_task(&self) -> Result<()> {
        if let Some(task_name) = self.snowflake_task_context.task_name.as_deref() {
            self.execute_drop_named_task(task_name).await?;
        }
        Ok(())
    }

    pub async fn execute_drop_legacy_merge_into_task(&self) -> Result<()> {
        if let Some(task_name) = self.legacy_merge_task_name() {
            self.execute_drop_named_task(&task_name).await?;
        }
        Ok(())
    }

    async fn execute_drop_named_task(&self, task_name: &str) -> Result<()> {
        let sql = build_drop_task_sql_for_name(&self.snowflake_task_context, task_name);
        if let Err(e) = self.jdbc_client.execute_sql_sync(vec![sql]).await {
            tracing::error!(
                "Failed to drop Snowflake sink task {:?}: {:?}",
                task_name,
                e.as_report()
            );
        } else {
            tracing::info!("Snowflake sink task {:?} dropped", task_name);
        }
        Ok(())
    }

    fn legacy_merge_task_name(&self) -> Option<String> {
        self.snowflake_task_context
            .cdc_table_name
            .as_deref()
            .and_then(|cdc_table_name| {
                build_legacy_snowflake_merge_task_name(
                    cdc_table_name,
                    &self.snowflake_task_context.target_table_name,
                )
            })
    }

    pub async fn execute_create_table(&self) -> Result<()> {
        // create target table
        let create_target_table_sql = build_create_table_sql(
            &self.snowflake_task_context.target_table_name,
            &self.snowflake_task_context.database,
            &self.snowflake_task_context.schema_name,
            &self.snowflake_task_context.schema,
            false,
        )?;
        self.jdbc_client
            .execute_sql_sync(vec![create_target_table_sql])
            .await?;
        if let Some(cdc_table_name) = &self.snowflake_task_context.cdc_table_name {
            let create_cdc_table_sql = build_create_table_sql(
                cdc_table_name,
                &self.snowflake_task_context.database,
                &self.snowflake_task_context.schema_name,
                &self.snowflake_task_context.schema,
                true,
            )?;
            self.jdbc_client
                .execute_sql_sync(vec![create_cdc_table_sql])
                .await?;
            self.execute_prepare_cdc_file_manifest().await?;
        }
        Ok(())
    }

    pub async fn execute_prepare_cdc_file_manifest(&self) -> Result<()> {
        if let Some(cdc_table_name) = &self.snowflake_task_context.cdc_table_name {
            let file_name_column = vec![(
                SNOWFLAKE_CDC_FILE_NAME_COLUMN.to_owned(),
                "STRING".to_owned(),
            )];
            let add_file_name_column_sql = build_alter_add_column_sql(
                cdc_table_name,
                &self.snowflake_task_context.database,
                &self.snowflake_task_context.schema_name,
                &file_name_column,
            );
            let create_manifest_table_sql =
                build_create_cdc_manifest_table_sql(&self.snowflake_task_context);
            self.jdbc_client
                .execute_sql_sync(vec![add_file_name_column_sql, create_manifest_table_sql])
                .await?;
        }
        Ok(())
    }

    pub async fn execute_create_pipe(&self) -> Result<()> {
        if let Some(pipe_name) = &self.snowflake_task_context.pipe_name {
            let table_name =
                if let Some(table_name) = self.snowflake_task_context.cdc_table_name.as_ref() {
                    table_name
                } else {
                    &self.snowflake_task_context.target_table_name
                };
            let create_pipe_sql = build_create_pipe_sql(
                table_name,
                &self.snowflake_task_context.database,
                &self.snowflake_task_context.schema_name,
                self.snowflake_task_context.stage.as_ref().ok_or_else(|| {
                    SinkError::Config(anyhow!("snowflake.stage is required for S3 writer"))
                })?,
                pipe_name,
                self.snowflake_task_context
                    .stage_path
                    .as_ref()
                    .ok_or_else(|| {
                        SinkError::Config(anyhow!("stage path is required for S3 writer"))
                    })?,
            );
            self.jdbc_client
                .execute_sql_sync(vec![create_pipe_sql])
                .await?;
        }
        Ok(())
    }

    pub async fn execute_drain_legacy_pipe(&self) -> Result<()> {
        // New upsert writers use a sibling stage prefix, so the legacy pipe cannot see their files.
        // Drain and pause the old pipe before starting the new task. This makes every queued legacy
        // row visible to the first snapshot and prevents a delayed legacy row from overwriting a
        // newer row in a later task run. A destination-stable marker records that RisingWave paused
        // the empty pipe, so an operator-paused pipe is not mistaken for a completed handoff and a
        // fully drained drop/recreate can retain the completed state.
        if self.snowflake_task_context.task_name.is_some()
            && self.snowflake_task_context.stage.is_some()
        {
            self.jdbc_client
                .execute_sql_sync(build_drain_legacy_pipe_sqls(&self.snowflake_task_context))
                .await?;
        }
        Ok(())
    }

    pub async fn execute_flush_pipe(&self) -> Result<()> {
        if let Some(pipe_name) = &self.snowflake_task_context.pipe_name {
            let flush_pipe_sql = build_flush_pipe_sql(
                &self.snowflake_task_context.database,
                &self.snowflake_task_context.schema_name,
                pipe_name,
            );
            self.jdbc_client
                .execute_sql_sync(vec![flush_pipe_sql])
                .await?;
        }
        Ok(())
    }
}

fn build_create_table_sql(
    table_name: &str,
    database: &str,
    schema_name: &str,
    schema: &Schema,
    need_op_and_row_id: bool,
) -> Result<String> {
    let full_table_name = build_full_table_name(database, schema_name, table_name);
    let mut columns: Vec<String> = schema
        .fields
        .iter()
        .map(|field| {
            let data_type = convert_snowflake_data_type(&field.data_type)?;
            Ok(format!(r#""{}" {}"#, field.name, data_type))
        })
        .collect::<Result<Vec<String>>>()?;
    if need_op_and_row_id {
        columns.push(format!(r#""{}" STRING"#, __ROW_ID));
        columns.push(format!(r#""{}" INT"#, __OP));
        columns.push(format!(r#""{}" STRING"#, SNOWFLAKE_CDC_FILE_NAME_COLUMN));
    }
    let columns_str = columns.join(", ");
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {} ({}) ENABLE_SCHEMA_EVOLUTION  = true",
        full_table_name, columns_str
    ))
}

fn build_create_cdc_manifest_table_sql(snowflake_task_context: &SnowflakeTaskContext) -> String {
    let cdc_table_name = snowflake_task_context
        .cdc_table_name
        .as_deref()
        .expect("intermediate table is required for a CDC file manifest");
    let manifest_table_name = build_snowflake_cdc_manifest_table_name(
        cdc_table_name,
        &snowflake_task_context.target_table_name,
        snowflake_task_context.sink_id,
    );
    let full_manifest_table_name = build_full_table_name(
        &snowflake_task_context.database,
        &snowflake_task_context.schema_name,
        &manifest_table_name,
    );
    format!(
        r#"CREATE TABLE IF NOT EXISTS {full_manifest_table_name} ("{SNOWFLAKE_CDC_MANIFEST_FILE_NAME_COLUMN}" STRING NOT NULL) COMMENT = '{SNOWFLAKE_CDC_MANIFEST_TABLE_COMMENT}'"#
    )
}

fn convert_snowflake_data_type(data_type: &DataType) -> Result<String> {
    let data_type = match data_type {
        DataType::Int16 => "SMALLINT".to_owned(),
        DataType::Int32 => "INTEGER".to_owned(),
        DataType::Int64 => "BIGINT".to_owned(),
        DataType::Float32 => "FLOAT4".to_owned(),
        DataType::Float64 => "FLOAT8".to_owned(),
        DataType::Boolean => "BOOLEAN".to_owned(),
        DataType::Varchar => "STRING".to_owned(),
        DataType::Date => "DATE".to_owned(),
        DataType::Timestamp => "TIMESTAMP".to_owned(),
        DataType::Timestamptz => "TIMESTAMP_TZ".to_owned(),
        DataType::Jsonb => "STRING".to_owned(),
        // RisingWave uses rust_decimal with MAX_PRECISION=28. Snowflake's DECIMAL without
        // explicit precision defaults to (38,0), which drops all fractional digits. We use
        // DECIMAL(38, 10) to preserve up to 10 fractional digits, matching the Iceberg sink
        // convention, though values with more than 10 fractional digits may still lose precision.
        DataType::Decimal => "DECIMAL(38, 10)".to_owned(),
        DataType::Bytea => "BINARY".to_owned(),
        DataType::Time => "TIME".to_owned(),
        _ => {
            return Err(SinkError::Config(anyhow!(
                "Dont support auto create table for datatype: {}",
                data_type
            )));
        }
    };
    Ok(data_type)
}

fn build_create_pipe_sql(
    table_name: &str,
    database: &str,
    schema: &str,
    stage: &str,
    pipe_name: &str,
    target_table_name: &str,
) -> String {
    let pipe_name = format!(r#""{}"."{}"."{}""#, database, schema, pipe_name);
    let copy_into_sql = build_copy_into_sql(
        table_name,
        database,
        schema,
        stage,
        target_table_name,
        false,
    );
    format!(
        "CREATE OR REPLACE PIPE {} AUTO_INGEST = FALSE AS {}",
        pipe_name, copy_into_sql
    )
}

fn build_copy_into_sql(
    table_name: &str,
    database: &str,
    schema: &str,
    stage: &str,
    target_table_name: &str,
    track_cdc_file: bool,
) -> String {
    // Trailing `/` is required to enforce exact directory matching.
    // Without it, a COPY for table "dim_project" would also match files under
    // "dim_project_contract/" since Snowflake uses prefix matching.
    let stage = format!(
        r#""{}"."{}"."{}"/{}/"#,
        database, schema, stage, target_table_name
    );
    let table_name = format!(r#""{}"."{}"."{}""#, database, schema, table_name);
    // Do not override ON_ERROR here. Snowpipe defaults to SKIP_FILE, preserving append-only sink
    // behavior, while bulk COPY defaults to ABORT_STATEMENT so an invalid CDC file fails the task
    // and remains available for operator recovery instead of being silently skipped.
    let cdc_file_options = track_cdc_file.then(|| {
        format!(
            r#" INCLUDE_METADATA = ("{SNOWFLAKE_CDC_FILE_NAME_COLUMN}" = METADATA$FILENAME) LOAD_UNCERTAIN_FILES = TRUE"#
        )
    });
    format!(
        "COPY INTO {table_name} FROM @{stage} FILE_FORMAT = (TYPE = 'JSON') MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE{cdc_file_options};",
        cdc_file_options = cdc_file_options.unwrap_or_default(),
    )
}

fn build_flush_pipe_sql(database: &str, schema: &str, pipe_name: &str) -> String {
    let pipe_name = format!(r#""{}"."{}"."{}""#, database, schema, pipe_name);
    format!("ALTER PIPE {} REFRESH;", pipe_name,)
}

fn build_drain_legacy_pipe_sqls(snowflake_task_context: &SnowflakeTaskContext) -> Vec<String> {
    let SnowflakeTaskContext {
        target_table_name,
        cdc_table_name,
        database,
        schema_name,
        stage,
        warehouse,
        task_serverless,
        is_current_cdc_protocol,
        ..
    } = snowflake_task_context;
    let pipe_name = format!("{target_table_name}_pipe");
    let full_pipe_name = format!(r#""{}"."{}"."{}""#, database, schema_name, pipe_name);
    let full_pipe_name_literal = full_pipe_name.replace('\'', "''");
    let schema_name_literal = schema_name.replace('\'', "''");
    let pipe_name_literal = pipe_name.replace('\'', "''");
    let full_cdc_table_name = build_full_table_name(
        database,
        schema_name,
        cdc_table_name
            .as_deref()
            .expect("intermediate table is required for legacy pipe handoff"),
    );
    let full_cdc_table_name_literal = full_cdc_table_name.replace('\'', "''");
    let legacy_stage_path = format!(
        r#"@"{}"."{}"."{}"/{target_table_name}/"#,
        database,
        schema_name,
        stage
            .as_deref()
            .expect("stage is required for legacy pipe handoff")
    );
    let legacy_stage_path_literal = legacy_stage_path.replace('\'', "''");
    let timeout = SNOWFLAKE_LEGACY_PIPE_DRAIN_TIMEOUT_SECONDS;
    let marker_task_name = build_snowflake_cdc_handoff_marker_task_name(target_table_name);
    let marker_task_name_literal = marker_task_name.replace('\'', "''");
    let full_marker_task_name =
        format!(r#""{}"."{}"."{}""#, database, schema_name, marker_task_name);
    let full_schema_name = format!(r#""{}"."{}""#, database, schema_name);
    let database_name_literal = database.replace('\'', "''");
    let marker_task_comment = SNOWFLAKE_CDC_HANDOFF_MARKER_TASK_COMMENT;
    let current_cdc_protocol = if *is_current_cdc_protocol {
        "TRUE"
    } else {
        "FALSE"
    };
    let marker_task_compute_clause = if *task_serverless {
        "USER_TASK_MANAGED_INITIAL_WAREHOUSE_SIZE = 'XSMALL'".to_owned()
    } else {
        format!(
            "WAREHOUSE = {}",
            warehouse
                .as_ref()
                .expect("warehouse is required for user-managed Snowflake tasks")
        )
    };

    let drain_pipe_sql = format!(
        r#"EXECUTE IMMEDIATE $$
DECLARE
    pipe_drain_timeout EXCEPTION (-20002, 'Timed out waiting for the legacy RisingWave Snowflake sink pipe to drain.');
    pipe_pause_timeout EXCEPTION (-20003, 'Timed out waiting for the legacy RisingWave Snowflake sink pipe to pause.');
    missing_pipe_handoff_state EXCEPTION (-20004, 'The legacy RisingWave Snowflake sink pipe is missing and no completed handoff was recorded. Restore the pipe, or verify that the old sink is fully drained before dropping and recreating the sink.');
    invalid_pipe_state EXCEPTION (-20005, 'The legacy RisingWave Snowflake sink pipe must be running before the first upgrade handoff.');
    unexpected_pipe_definition EXCEPTION (-20006, 'The existing Snowflake pipe is not the legacy pipe owned by this RisingWave upsert sink.');
    unexpected_handoff_marker EXCEPTION (-20007, 'A Snowflake task conflicts with the RisingWave legacy pipe handoff marker.');
    pipe_status VARIANT;
    pipe_definition STRING;
    execution_state STRING;
    pending_file_count NUMBER;
    pending_history_refresh_jobs_count NUMBER;
    pipe_name_count NUMBER;
    marker_name_count NUMBER;
    owned_marker_count NUMBER;
    marker_exists BOOLEAN;
    attempts NUMBER DEFAULT 0;
BEGIN
    SHOW TASKS LIKE '{marker_task_name_literal}' IN SCHEMA {full_schema_name};
    SELECT COUNT(*), COALESCE(COUNT_IF("comment" = '{marker_task_comment}'), 0)
    INTO :marker_name_count, :owned_marker_count
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "database_name" = '{database_name_literal}'
      AND "schema_name" = '{schema_name_literal}'
      AND "name" = '{marker_task_name_literal}';
    IF (marker_name_count > 0 AND owned_marker_count = 0) THEN
        RAISE unexpected_handoff_marker;
    END IF;
    marker_exists := owned_marker_count = 1;

    -- SHOW PIPES and RESULT_SCAN do not require a running current warehouse. This is required for
    -- serverless sinks whose coordinator connection legitimately has no warehouse configured.
    SHOW PIPES LIKE '{pipe_name_literal}' IN SCHEMA {full_schema_name};
    SELECT COUNT(*), MAX("definition")
    INTO :pipe_name_count, :pipe_definition
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "database_name" = '{database_name_literal}'
      AND "schema_name" = '{schema_name_literal}'
      AND "name" = '{pipe_name_literal}';

    IF (pipe_name_count = 0) THEN
        -- A handoff marker proves that an earlier coordinator drained the legacy pipe before it was
        -- removed. A new-protocol catalog proves that this is a freshly created sink, but does not
        -- create a handoff marker because no legacy pipe ever existed.
        IF (marker_exists) THEN
            RETURN 'Legacy pipe handoff was completed before the pipe was removed';
        END IF;
        IF ({current_cdc_protocol}) THEN
            RETURN 'No legacy pipe exists for this current-protocol sink';
        END IF;
        RAISE missing_pipe_handoff_state;
    ELSE
        IF (pipe_name_count != 1) THEN
            RAISE unexpected_pipe_definition;
        END IF;

        pipe_status := PARSE_JSON(SYSTEM$PIPE_STATUS('{full_pipe_name_literal}'));
        execution_state := GET(pipe_status, 'executionState')::STRING;
        pending_file_count := COALESCE(GET(pipe_status, 'pendingFileCount')::NUMBER, 0);
        pending_history_refresh_jobs_count := COALESCE(GET(pipe_status, 'pendingHistoryRefreshJobsCount')::NUMBER, 0);
        IF (execution_state = 'PAUSED') THEN
            IF (marker_exists AND pending_file_count = 0 AND pending_history_refresh_jobs_count = 0) THEN
                RETURN 'Legacy pipe handoff is already complete';
            END IF;
            RAISE invalid_pipe_state;
        END IF;
        IF (POSITION('{full_cdc_table_name_literal}' IN pipe_definition) = 0 OR
            POSITION('{legacy_stage_path_literal}' IN pipe_definition) = 0) THEN
            RAISE unexpected_pipe_definition;
        END IF;
        IF (execution_state != 'RUNNING') THEN
            RAISE invalid_pipe_state;
        END IF;

        -- Repeating REFRESH after an interrupted attempt is safe because Snowpipe load history
        -- prevents previously loaded files from being queued again.
        EXECUTE IMMEDIATE 'ALTER PIPE IF EXISTS {full_pipe_name_literal} REFRESH';

        attempts := 0;
        WHILE (attempts <= {timeout}) DO
            pipe_status := PARSE_JSON(SYSTEM$PIPE_STATUS('{full_pipe_name_literal}'));
            execution_state := GET(pipe_status, 'executionState')::STRING;
            pending_file_count := COALESCE(GET(pipe_status, 'pendingFileCount')::NUMBER, 0);
            pending_history_refresh_jobs_count := COALESCE(GET(pipe_status, 'pendingHistoryRefreshJobsCount')::NUMBER, 0);
            IF (execution_state != 'RUNNING') THEN
                RAISE invalid_pipe_state;
            END IF;
            IF (pending_file_count = 0 AND pending_history_refresh_jobs_count = 0) THEN
                BREAK;
            END IF;
            IF (attempts = {timeout}) THEN
                RAISE pipe_drain_timeout;
            END IF;
            CALL SYSTEM$WAIT(1, 'SECONDS');
            attempts := attempts + 1;
        END WHILE;
    END IF;

    -- Record ownership before pausing. The marker name is stable across sink IDs and intermediate
    -- table names so an intentionally drained drop/recreate can reuse the destination.
    CREATE TASK IF NOT EXISTS {full_marker_task_name}
    {marker_task_compute_clause}
    COMMENT = '{marker_task_comment}'
    AS SELECT 1;
    SHOW TASKS LIKE '{marker_task_name_literal}' IN SCHEMA {full_schema_name};
    SELECT COUNT(*), COALESCE(COUNT_IF("comment" = '{marker_task_comment}'), 0)
    INTO :marker_name_count, :owned_marker_count
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "database_name" = '{database_name_literal}'
      AND "schema_name" = '{schema_name_literal}'
      AND "name" = '{marker_task_name_literal}';
    IF (marker_name_count != 1 OR owned_marker_count != 1) THEN
        RAISE unexpected_handoff_marker;
    END IF;

    EXECUTE IMMEDIATE 'ALTER PIPE IF EXISTS {full_pipe_name_literal} SET PIPE_EXECUTION_PAUSED = TRUE';

    attempts := 0;
    WHILE (attempts <= {timeout}) DO
        pipe_status := PARSE_JSON(SYSTEM$PIPE_STATUS('{full_pipe_name_literal}'));
        execution_state := GET(pipe_status, 'executionState')::STRING;
        pending_file_count := COALESCE(GET(pipe_status, 'pendingFileCount')::NUMBER, 0);
        pending_history_refresh_jobs_count := COALESCE(GET(pipe_status, 'pendingHistoryRefreshJobsCount')::NUMBER, 0);
        IF (execution_state = 'PAUSED' AND pending_file_count = 0 AND pending_history_refresh_jobs_count = 0) THEN
            BREAK;
        END IF;
        IF (attempts = {timeout}) THEN
            RAISE pipe_pause_timeout;
        END IF;
        CALL SYSTEM$WAIT(1, 'SECONDS');
        attempts := attempts + 1;
    END WHILE;
    RETURN 'Legacy pipe handoff is complete';
END;
$$"#
    );

    vec![drain_pipe_sql]
}

fn build_alter_add_column_sql(
    table_name: &str,
    database: &str,
    schema: &str,
    columns: &Vec<(String, String)>,
) -> String {
    let full_table_name = build_full_table_name(database, schema, table_name);
    jdbc_jni_client::build_alter_add_column_sql(&full_table_name, columns, true)
}

fn build_start_task_sql(snowflake_task_context: &SnowflakeTaskContext) -> String {
    let SnowflakeTaskContext {
        task_name,
        database,
        schema_name: schema,
        ..
    } = snowflake_task_context;
    let full_task_name = format!(
        r#""{}"."{}"."{}""#,
        database,
        schema,
        task_name.as_ref().unwrap()
    );
    format!("ALTER TASK {} RESUME", full_task_name)
}

fn build_quiesce_task_sqls_for_name(
    snowflake_task_context: &SnowflakeTaskContext,
    task_name: &str,
) -> Vec<String> {
    let SnowflakeTaskContext {
        database,
        schema_name: schema,
        ..
    } = snowflake_task_context;
    let full_task_name = format!(r#""{}"."{}"."{}""#, database, schema, task_name);
    let full_task_name_literal = full_task_name.replace('\'', "''");
    let full_schema_name = format!(r#""{}"."{}""#, database, schema);
    let database_name_literal = database.replace('\'', "''");
    let schema_name_literal = schema.replace('\'', "''");
    let task_name_literal = task_name.replace('\'', "''");
    let timeout = SNOWFLAKE_TASK_QUIESCENCE_TIMEOUT_SECONDS;

    let suspend_task_sql = format!("ALTER TASK IF EXISTS {full_task_name} SUSPEND");
    let wait_for_task_sql = format!(
        r#"EXECUTE IMMEDIATE $$
DECLARE
    task_quiescence_timeout EXCEPTION (-20001, 'Timed out waiting for the existing RisingWave Snowflake sink task to stop.');
    cancel_result STRING;
    task_name_count NUMBER;
    attempts NUMBER DEFAULT 0;
BEGIN
    SHOW TASKS LIKE '{task_name_literal}' IN SCHEMA {full_schema_name};
    SELECT COUNT(*)
    INTO :task_name_count
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    WHERE "database_name" = '{database_name_literal}'
      AND "schema_name" = '{schema_name_literal}'
      AND "name" = '{task_name_literal}';
    IF (task_name_count = 0) THEN
        RETURN 'Task does not exist';
    END IF;

    WHILE (attempts <= {timeout}) DO
        cancel_result := SYSTEM$USER_TASK_CANCEL_ONGOING_EXECUTIONS('{full_task_name_literal}');
        IF (cancel_result ILIKE '%has no currently running executions%') THEN
            RETURN 'Task is quiescent';
        END IF;
        IF (attempts = {timeout}) THEN
            RAISE task_quiescence_timeout;
        END IF;
        CALL SYSTEM$WAIT(1, 'SECONDS');
        attempts := attempts + 1;
    END WHILE;
END;
$$"#
    );

    vec![suspend_task_sql, wait_for_task_sql]
}

fn build_drop_task_sql_for_name(
    snowflake_task_context: &SnowflakeTaskContext,
    task_name: &str,
) -> String {
    let SnowflakeTaskContext {
        database,
        schema_name: schema,
        ..
    } = snowflake_task_context;
    let full_task_name = format!(r#""{}"."{}"."{}""#, database, schema, task_name);
    format!("DROP TASK IF EXISTS {}", full_task_name)
}

fn build_create_merge_into_task_sql(snowflake_task_context: &SnowflakeTaskContext) -> String {
    let SnowflakeTaskContext {
        task_name,
        cdc_table_name,
        target_table_name,
        writer_target_interval_seconds,
        warehouse,
        task_serverless,
        task_target_completion_interval,
        pk_column_names,
        all_column_names,
        database,
        schema_name,
        stage,
        stage_path,
        sink_id,
        ..
    } = snowflake_task_context;
    let full_task_name = format!(
        r#""{}"."{}"."{}""#,
        database,
        schema_name,
        task_name.as_ref().unwrap()
    );
    let full_cdc_table_name = format!(
        r#""{}"."{}"."{}""#,
        database,
        schema_name,
        cdc_table_name.as_ref().unwrap()
    );
    let full_target_table_name = format!(
        r#""{}"."{}"."{}""#,
        database, schema_name, target_table_name
    );
    let batch_table_name = build_snowflake_cdc_batch_table_name(*sink_id);
    let full_batch_table_name =
        format!(r#""{}"."{}"."{}""#, database, schema_name, batch_table_name);
    let manifest_table_name = build_snowflake_cdc_manifest_table_name(
        cdc_table_name.as_ref().unwrap(),
        target_table_name,
        *sink_id,
    );
    let full_manifest_table_name = format!(
        r#""{}"."{}"."{}""#,
        database, schema_name, manifest_table_name
    );
    let copy_into_sql = build_copy_into_sql(
        cdc_table_name.as_ref().unwrap(),
        database,
        schema_name,
        stage
            .as_ref()
            .expect("stage is required for Snowflake upsert tasks"),
        stage_path
            .as_ref()
            .expect("stage path is required for Snowflake upsert tasks"),
        true,
    );

    let pk_names_str = pk_column_names
        .as_ref()
        .unwrap()
        .iter()
        .map(|name| format!(r#""{}""#, name))
        .collect::<Vec<String>>()
        .join(", ");
    let pk_names_eq_str = pk_column_names
        .as_ref()
        .unwrap()
        .iter()
        .map(|name| format!(r#"target."{}" = source."{}""#, name, name))
        .collect::<Vec<String>>()
        .join(" AND ");
    let all_column_names_set_str = all_column_names
        .as_ref()
        .unwrap()
        .iter()
        .map(|name| format!(r#"target."{}" = source."{}""#, name, name))
        .collect::<Vec<String>>()
        .join(", ");
    let all_column_names_str = all_column_names
        .as_ref()
        .unwrap()
        .iter()
        .map(|name| format!(r#""{}""#, name))
        .collect::<Vec<String>>()
        .join(", ");
    let all_column_names_insert_str = all_column_names
        .as_ref()
        .unwrap()
        .iter()
        .map(|name| format!(r#"source."{}""#, name))
        .collect::<Vec<String>>()
        .join(", ");
    let cdc_batch_match_str = all_column_names
        .as_ref()
        .unwrap()
        .iter()
        .chain(
            [
                __ROW_ID.to_owned(),
                __OP.to_owned(),
                SNOWFLAKE_CDC_FILE_NAME_COLUMN.to_owned(),
            ]
            .iter(),
        )
        .map(|name| {
            format!(
                r#"EQUAL_NULL({cdc_table}."{name}", {batch_table}."{name}")"#,
                cdc_table = full_cdc_table_name,
                batch_table = full_batch_table_name,
            )
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    let row_id_ordering = format!(
        r#"TRY_TO_NUMBER(SPLIT_PART("{row_id}", '_', 1)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("{row_id}", '_', 2)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("{row_id}", '_', 3)) DESC NULLS LAST, "{row_id}" DESC"#,
        row_id = __ROW_ID,
    );

    let compute_clause = if *task_serverless {
        task_target_completion_interval
            .as_ref()
            .map(|interval| format!("TARGET_COMPLETION_INTERVAL = '{}'", interval))
    } else {
        Some(format!("WAREHOUSE = {}", warehouse.as_ref().unwrap()))
    };

    // Snowflake Scripting autocommits each statement. Snapshot the batch before MERGE so cleanup
    // removes exactly the rows that were processed. The durable manifest filters files replayed
    // after Snowflake's load metadata expires. Recording a file after the target MERGE makes every
    // failure boundary retry-safe: reapplying a MERGE is idempotent, and a recorded file is never
    // applied again even if CDC cleanup did not finish.
    format!(
        r#"CREATE OR REPLACE TASK {task_name}
{compute_clause}
SCHEDULE = '{writer_target_interval_seconds} SECONDS'
OVERLAP_POLICY = NO_OVERLAP
AS
BEGIN
    {copy_into_sql}

    CREATE OR REPLACE TEMPORARY TABLE {batch_table_name} AS
    SELECT * FROM {cdc_table_name};

    MERGE INTO {target_table_name} AS target
    USING (
        SELECT *
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY {pk_names_str} ORDER BY {row_id_ordering}) AS dedupe_id
            FROM {batch_table_name} AS batch
            WHERE batch."{cdc_file_name_column}" IS NULL
               OR NOT EXISTS (
                    SELECT 1
                    FROM {manifest_table_name} AS manifest
                    WHERE manifest."{manifest_file_name_column}" = batch."{cdc_file_name_column}"
               )
        ) AS subquery
        WHERE dedupe_id = 1
    ) AS source
    ON {pk_names_eq_str}
    WHEN MATCHED AND source."{snowflake_sink_op}" IN (2, 4) THEN DELETE
    WHEN MATCHED AND source."{snowflake_sink_op}" IN (1, 3) THEN UPDATE SET {all_column_names_set_str}
    WHEN NOT MATCHED AND source."{snowflake_sink_op}" IN (1, 3) THEN INSERT ({all_column_names_str}) VALUES ({all_column_names_insert_str});

    MERGE INTO {manifest_table_name} AS manifest
    USING (
        SELECT DISTINCT "{cdc_file_name_column}" AS "{manifest_file_name_column}"
        FROM {batch_table_name}
        WHERE "{cdc_file_name_column}" IS NOT NULL
    ) AS loaded_file
    ON manifest."{manifest_file_name_column}" = loaded_file."{manifest_file_name_column}"
    WHEN NOT MATCHED THEN INSERT ("{manifest_file_name_column}") VALUES (loaded_file."{manifest_file_name_column}");

    DELETE FROM {cdc_table_name}
    USING {batch_table_name}
    WHERE {cdc_batch_match_str};

    DROP TABLE IF EXISTS {batch_table_name};
END;"#,
        task_name = full_task_name,
        compute_clause = compute_clause
            .map(|clause| format!("{clause}\n"))
            .unwrap_or_default(),
        writer_target_interval_seconds = writer_target_interval_seconds,
        copy_into_sql = copy_into_sql,
        cdc_table_name = full_cdc_table_name,
        batch_table_name = full_batch_table_name,
        manifest_table_name = full_manifest_table_name,
        target_table_name = full_target_table_name,
        pk_names_str = pk_names_str,
        row_id_ordering = row_id_ordering,
        pk_names_eq_str = pk_names_eq_str,
        all_column_names_set_str = all_column_names_set_str,
        all_column_names_str = all_column_names_str,
        all_column_names_insert_str = all_column_names_insert_str,
        snowflake_sink_op = __OP,
        cdc_file_name_column = SNOWFLAKE_CDC_FILE_NAME_COLUMN,
        manifest_file_name_column = SNOWFLAKE_CDC_MANIFEST_FILE_NAME_COLUMN,
        cdc_batch_match_str = cdc_batch_match_str,
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::sink::jdbc_jni_client::normalize_sql;

    fn base_properties() -> BTreeMap<String, String> {
        BTreeMap::from([
            ("type".to_owned(), "append-only".to_owned()),
            ("jdbc.url".to_owned(), "jdbc:snowflake://account".to_owned()),
            ("username".to_owned(), "RW_USER".to_owned()),
        ])
    }

    #[test]
    fn test_build_jdbc_props_password() {
        let mut props = base_properties();
        props.insert("password".to_owned(), "secret".to_owned());
        let config = SnowflakeV2Config::from_btreemap(&props).unwrap();
        let (url, connection_properties) = config.build_jdbc_connection_properties().unwrap();
        assert_eq!(url, "jdbc:snowflake://account");
        let map: BTreeMap<_, _> = connection_properties.into_iter().collect();
        assert_eq!(map.get("user"), Some(&"RW_USER".to_owned()));
        assert_eq!(map.get("password"), Some(&"secret".to_owned()));
        assert!(!map.contains_key("authenticator"));
    }

    #[test]
    fn test_build_jdbc_props_key_pair_file() {
        let mut props = base_properties();
        props.insert(
            "auth.method".to_owned(),
            AUTH_METHOD_KEY_PAIR_FILE.to_owned(),
        );
        props.insert("private_key_file".to_owned(), "/tmp/rsa_key.p8".to_owned());
        props.insert("private_key_file_pwd".to_owned(), "dummy".to_owned());
        let config = SnowflakeV2Config::from_btreemap(&props).unwrap();
        let (url, connection_properties) = config.build_jdbc_connection_properties().unwrap();
        assert_eq!(url, "jdbc:snowflake://account");
        let map: BTreeMap<_, _> = connection_properties.into_iter().collect();
        assert_eq!(map.get("user"), Some(&"RW_USER".to_owned()));
        assert_eq!(
            map.get("private_key_file"),
            Some(&"/tmp/rsa_key.p8".to_owned())
        );
        assert_eq!(map.get("private_key_file_pwd"), Some(&"dummy".to_owned()));
    }

    #[test]
    fn test_build_jdbc_props_key_pair_object() {
        let mut props = base_properties();
        props.insert(
            "auth.method".to_owned(),
            AUTH_METHOD_KEY_PAIR_OBJECT.to_owned(),
        );
        props.insert(
            "private_key_pem".to_owned(),
            "-----BEGIN PRIVATE KEY-----
...
-----END PRIVATE KEY-----"
                .to_owned(),
        );
        let config = SnowflakeV2Config::from_btreemap(&props).unwrap();
        let (url, connection_properties) = config.build_jdbc_connection_properties().unwrap();
        assert_eq!(url, "jdbc:snowflake://account");
        let map: BTreeMap<_, _> = connection_properties.into_iter().collect();
        assert_eq!(
            map.get("private_key_pem"),
            Some(
                &"-----BEGIN PRIVATE KEY-----
...
-----END PRIVATE KEY-----"
                    .to_owned()
            )
        );
        assert!(!map.contains_key("private_key_file"));
    }

    #[test]
    fn test_snowflake_task_target_completion_interval_requires_serverless() {
        let mut props = base_properties();
        props.insert("password".to_owned(), "secret".to_owned());
        props.insert("type".to_owned(), "upsert".to_owned());
        props.insert(
            "task.target_completion_interval".to_owned(),
            "5 MINUTES".to_owned(),
        );

        let err = SnowflakeV2Config::from_btreemap(&props).unwrap_err();
        assert!(
            err.as_report().to_string().contains(
                "`task.target_completion_interval` requires `task.serverless` to be true"
            )
        );
    }

    #[test]
    fn test_snowflake_serverless_task_uses_warehouse_for_jdbc_session() {
        let mut props = base_properties();
        props.insert("password".to_owned(), "secret".to_owned());
        props.insert("type".to_owned(), "upsert".to_owned());
        props.insert("task.serverless".to_owned(), "true".to_owned());
        props.insert("warehouse".to_owned(), "test_warehouse".to_owned());

        let config = SnowflakeV2Config::from_btreemap(&props).unwrap();
        let (_, connection_properties) = config.build_jdbc_connection_properties().unwrap();
        let connection_properties: BTreeMap<_, _> = connection_properties.into_iter().collect();
        assert_eq!(
            connection_properties.get("warehouse"),
            Some(&"test_warehouse".to_owned())
        );
    }

    #[test]
    fn test_snowflake_append_only_rejects_upsert_task_options() {
        for (key, value) in [
            ("intermediate.table.name", "test_intermediate"),
            ("write.target.interval.seconds", "3600"),
            ("warehouse", "test_warehouse"),
            ("task.serverless", "true"),
            ("task.target_completion_interval", "5 MINUTES"),
            ("cdc.protocol.version", "2"),
        ] {
            let mut props = base_properties();
            props.insert("password".to_owned(), "secret".to_owned());
            props.insert(key.to_owned(), value.to_owned());

            let err = SnowflakeV2Config::from_btreemap(&props).unwrap_err();
            assert!(
                err.as_report()
                    .to_string()
                    .contains("require `type` = upsert"),
                "option {key} should be rejected for append-only sink"
            );
        }
    }

    #[test]
    fn test_snowflake_upsert_requires_s3() {
        let mut props = base_properties();
        props.insert("password".to_owned(), "secret".to_owned());
        props.insert("type".to_owned(), "upsert".to_owned());
        props.insert("with_s3".to_owned(), "false".to_owned());

        let err = SnowflakeV2Config::from_btreemap(&props).unwrap_err();
        assert!(
            err.as_report()
                .to_string()
                .contains("Snowflake upsert sinks require `with_s3 = true`")
        );
    }

    #[test]
    fn test_snowflake_cdc_protocol_version() {
        let mut props = base_properties();
        props.insert("password".to_owned(), "secret".to_owned());
        props.insert("type".to_owned(), "upsert".to_owned());
        props.insert(
            SNOWFLAKE_CDC_PROTOCOL_VERSION_KEY.to_owned(),
            SNOWFLAKE_CDC_PROTOCOL_VERSION.to_string(),
        );

        let config = SnowflakeV2Config::from_btreemap(&props).unwrap();
        assert_eq!(
            config.cdc_protocol_version,
            Some(SNOWFLAKE_CDC_PROTOCOL_VERSION)
        );

        props.insert(
            SNOWFLAKE_CDC_PROTOCOL_VERSION_KEY.to_owned(),
            "1".to_owned(),
        );
        assert!(
            SnowflakeV2Config::from_btreemap(&props)
                .unwrap_err()
                .as_report()
                .to_string()
                .contains("unsupported Snowflake CDC protocol version `1`")
        );
    }

    #[test]
    fn test_snowflake_cdc_internal_columns_are_reserved_case_insensitively() {
        for column_name in ["__row_id", "__OP", "__Rw_CdC_FiLe_NaMe"] {
            let err = validate_snowflake_cdc_column_names([column_name]).unwrap_err();
            assert!(
                err.as_report()
                    .to_string()
                    .contains("conflicts with a RisingWave internal CDC column")
            );
        }
        validate_snowflake_cdc_column_names(["row_id", "op", "file_name"]).unwrap();
    }

    #[test]
    fn test_snowflake_sink_commit_coordinator() {
        let snowflake_task_context = SnowflakeTaskContext {
            task_name: Some("test_task".to_owned()),
            cdc_table_name: Some("test_cdc_table".to_owned()),
            target_table_name: "test_target_table".to_owned(),
            writer_target_interval_seconds: 3600,
            warehouse: Some("test_warehouse".to_owned()),
            task_serverless: false,
            task_target_completion_interval: None,
            is_current_cdc_protocol: true,
            pk_column_names: Some(vec!["v1".to_owned()]),
            all_column_names: Some(vec!["v1".to_owned(), "v2".to_owned()]),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            schema: Schema { fields: vec![] },
            sink_id: 1,
            stage: Some("RW_S3_STAGE".to_owned()),
            stage_path: Some("test_target_table__rw_cdc_v2_1".to_owned()),
            pipe_name: None,
        };
        let task_sql = build_create_merge_into_task_sql(&snowflake_task_context);
        let expected = r#"CREATE OR REPLACE TASK "test_db"."test_schema"."test_task"
WAREHOUSE = test_warehouse
SCHEDULE = '3600 SECONDS'
OVERLAP_POLICY = NO_OVERLAP
AS
BEGIN
    COPY INTO "test_db"."test_schema"."test_cdc_table" FROM @"test_db"."test_schema"."RW_S3_STAGE"/test_target_table__rw_cdc_v2_1/ FILE_FORMAT = (TYPE = 'JSON') MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE INCLUDE_METADATA = ("__rw_cdc_file_name" = METADATA$FILENAME) LOAD_UNCERTAIN_FILES = TRUE;

    CREATE OR REPLACE TEMPORARY TABLE "test_db"."test_schema"."rw_snowflake_sink_cdc_batch" AS
    SELECT * FROM "test_db"."test_schema"."test_cdc_table";

    MERGE INTO "test_db"."test_schema"."test_target_table" AS target
    USING (
        SELECT *
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY "v1" ORDER BY TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 1)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 2)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 3)) DESC NULLS LAST, "__row_id" DESC) AS dedupe_id
            FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_batch" AS batch
            WHERE batch."__rw_cdc_file_name" IS NULL
               OR NOT EXISTS (
                    SELECT 1
                    FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_manifest" AS manifest
                    WHERE manifest."file_name" = batch."__rw_cdc_file_name"
               )
        ) AS subquery
        WHERE dedupe_id = 1
    ) AS source
    ON target."v1" = source."v1"
    WHEN MATCHED AND source."__op" IN (2, 4) THEN DELETE
    WHEN MATCHED AND source."__op" IN (1, 3) THEN UPDATE SET target."v1" = source."v1", target."v2" = source."v2"
    WHEN NOT MATCHED AND source."__op" IN (1, 3) THEN INSERT ("v1", "v2") VALUES (source."v1", source."v2");

    MERGE INTO "test_db"."test_schema"."rw_snowflake_sink_cdc_manifest" AS manifest
    USING (
        SELECT DISTINCT "__rw_cdc_file_name" AS "file_name"
        FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"
        WHERE "__rw_cdc_file_name" IS NOT NULL
    ) AS loaded_file
    ON manifest."file_name" = loaded_file."file_name"
    WHEN NOT MATCHED THEN INSERT ("file_name") VALUES (loaded_file."file_name");

    DELETE FROM "test_db"."test_schema"."test_cdc_table"
    USING "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"
    WHERE EQUAL_NULL("test_db"."test_schema"."test_cdc_table"."v1", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."v1") AND EQUAL_NULL("test_db"."test_schema"."test_cdc_table"."v2", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."v2") AND EQUAL_NULL("test_db"."test_schema"."test_cdc_table"."__row_id", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__row_id") AND EQUAL_NULL("test_db"."test_schema"."test_cdc_table"."__op", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__op") AND EQUAL_NULL("test_db"."test_schema"."test_cdc_table"."__rw_cdc_file_name", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__rw_cdc_file_name");

    DROP TABLE IF EXISTS "test_db"."test_schema"."rw_snowflake_sink_cdc_batch";
END;"#;
        let expected = expected
            .replace(
                SNOWFLAKE_CDC_BATCH_TABLE_PREFIX,
                &build_snowflake_cdc_batch_table_name(1),
            )
            .replace(
                SNOWFLAKE_CDC_MANIFEST_TABLE_PREFIX,
                &build_snowflake_cdc_manifest_table_name("test_cdc_table", "test_target_table", 1),
            );
        assert_eq!(normalize_sql(&task_sql), normalize_sql(&expected));
    }

    #[test]
    fn test_snowflake_sink_commit_coordinator_multi_pk() {
        let snowflake_task_context = SnowflakeTaskContext {
            task_name: Some("test_task_multi_pk".to_owned()),
            cdc_table_name: Some("cdc_multi_pk".to_owned()),
            target_table_name: "target_multi_pk".to_owned(),
            writer_target_interval_seconds: 300,
            warehouse: Some("multi_pk_warehouse".to_owned()),
            task_serverless: false,
            task_target_completion_interval: None,
            is_current_cdc_protocol: true,
            pk_column_names: Some(vec!["id1".to_owned(), "id2".to_owned()]),
            all_column_names: Some(vec!["id1".to_owned(), "id2".to_owned(), "val".to_owned()]),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            schema: Schema { fields: vec![] },
            sink_id: 1,
            stage: Some("RW_S3_STAGE".to_owned()),
            stage_path: Some("target_multi_pk__rw_cdc_v2_1".to_owned()),
            pipe_name: None,
        };
        let task_sql = build_create_merge_into_task_sql(&snowflake_task_context);
        let expected = r#"CREATE OR REPLACE TASK "test_db"."test_schema"."test_task_multi_pk"
WAREHOUSE = multi_pk_warehouse
SCHEDULE = '300 SECONDS'
OVERLAP_POLICY = NO_OVERLAP
AS
BEGIN
    COPY INTO "test_db"."test_schema"."cdc_multi_pk" FROM @"test_db"."test_schema"."RW_S3_STAGE"/target_multi_pk__rw_cdc_v2_1/ FILE_FORMAT = (TYPE = 'JSON') MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE INCLUDE_METADATA = ("__rw_cdc_file_name" = METADATA$FILENAME) LOAD_UNCERTAIN_FILES = TRUE;

    CREATE OR REPLACE TEMPORARY TABLE "test_db"."test_schema"."rw_snowflake_sink_cdc_batch" AS
    SELECT * FROM "test_db"."test_schema"."cdc_multi_pk";

    MERGE INTO "test_db"."test_schema"."target_multi_pk" AS target
    USING (
        SELECT *
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY "id1", "id2" ORDER BY TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 1)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 2)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 3)) DESC NULLS LAST, "__row_id" DESC) AS dedupe_id
            FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_batch" AS batch
            WHERE batch."__rw_cdc_file_name" IS NULL
               OR NOT EXISTS (
                    SELECT 1
                    FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_manifest" AS manifest
                    WHERE manifest."file_name" = batch."__rw_cdc_file_name"
               )
        ) AS subquery
        WHERE dedupe_id = 1
    ) AS source
    ON target."id1" = source."id1" AND target."id2" = source."id2"
    WHEN MATCHED AND source."__op" IN (2, 4) THEN DELETE
    WHEN MATCHED AND source."__op" IN (1, 3) THEN UPDATE SET target."id1" = source."id1", target."id2" = source."id2", target."val" = source."val"
    WHEN NOT MATCHED AND source."__op" IN (1, 3) THEN INSERT ("id1", "id2", "val") VALUES (source."id1", source."id2", source."val");

    MERGE INTO "test_db"."test_schema"."rw_snowflake_sink_cdc_manifest" AS manifest
    USING (
        SELECT DISTINCT "__rw_cdc_file_name" AS "file_name"
        FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"
        WHERE "__rw_cdc_file_name" IS NOT NULL
    ) AS loaded_file
    ON manifest."file_name" = loaded_file."file_name"
    WHEN NOT MATCHED THEN INSERT ("file_name") VALUES (loaded_file."file_name");

    DELETE FROM "test_db"."test_schema"."cdc_multi_pk"
    USING "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"
    WHERE EQUAL_NULL("test_db"."test_schema"."cdc_multi_pk"."id1", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."id1") AND EQUAL_NULL("test_db"."test_schema"."cdc_multi_pk"."id2", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."id2") AND EQUAL_NULL("test_db"."test_schema"."cdc_multi_pk"."val", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."val") AND EQUAL_NULL("test_db"."test_schema"."cdc_multi_pk"."__row_id", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__row_id") AND EQUAL_NULL("test_db"."test_schema"."cdc_multi_pk"."__op", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__op") AND EQUAL_NULL("test_db"."test_schema"."cdc_multi_pk"."__rw_cdc_file_name", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__rw_cdc_file_name");

    DROP TABLE IF EXISTS "test_db"."test_schema"."rw_snowflake_sink_cdc_batch";
END;"#;
        let expected = expected
            .replace(
                SNOWFLAKE_CDC_BATCH_TABLE_PREFIX,
                &build_snowflake_cdc_batch_table_name(1),
            )
            .replace(
                SNOWFLAKE_CDC_MANIFEST_TABLE_PREFIX,
                &build_snowflake_cdc_manifest_table_name("cdc_multi_pk", "target_multi_pk", 1),
            );
        assert_eq!(normalize_sql(&task_sql), normalize_sql(&expected));
    }

    #[test]
    fn test_snowflake_sink_commit_coordinator_serverless_task() {
        let snowflake_task_context = SnowflakeTaskContext {
            task_name: Some("test_serverless_task".to_owned()),
            cdc_table_name: Some("serverless_cdc_table".to_owned()),
            target_table_name: "serverless_target_table".to_owned(),
            writer_target_interval_seconds: 120,
            warehouse: None,
            task_serverless: true,
            task_target_completion_interval: Some("5 MINUTES".to_owned()),
            is_current_cdc_protocol: true,
            pk_column_names: Some(vec!["id".to_owned()]),
            all_column_names: Some(vec!["id".to_owned(), "val".to_owned()]),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            schema: Schema { fields: vec![] },
            sink_id: 1,
            stage: Some("RW_S3_STAGE".to_owned()),
            stage_path: Some("serverless_target_table__rw_cdc_v2_1".to_owned()),
            pipe_name: None,
        };
        let task_sql = build_create_merge_into_task_sql(&snowflake_task_context);
        let expected = r#"CREATE OR REPLACE TASK "test_db"."test_schema"."test_serverless_task"
TARGET_COMPLETION_INTERVAL = '5 MINUTES'
SCHEDULE = '120 SECONDS'
OVERLAP_POLICY = NO_OVERLAP
AS
BEGIN
    COPY INTO "test_db"."test_schema"."serverless_cdc_table" FROM @"test_db"."test_schema"."RW_S3_STAGE"/serverless_target_table__rw_cdc_v2_1/ FILE_FORMAT = (TYPE = 'JSON') MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE INCLUDE_METADATA = ("__rw_cdc_file_name" = METADATA$FILENAME) LOAD_UNCERTAIN_FILES = TRUE;

    CREATE OR REPLACE TEMPORARY TABLE "test_db"."test_schema"."rw_snowflake_sink_cdc_batch" AS
    SELECT * FROM "test_db"."test_schema"."serverless_cdc_table";

    MERGE INTO "test_db"."test_schema"."serverless_target_table" AS target
    USING (
        SELECT *
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY "id" ORDER BY TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 1)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 2)) DESC NULLS LAST, TRY_TO_NUMBER(SPLIT_PART("__row_id", '_', 3)) DESC NULLS LAST, "__row_id" DESC) AS dedupe_id
            FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_batch" AS batch
            WHERE batch."__rw_cdc_file_name" IS NULL
               OR NOT EXISTS (
                    SELECT 1
                    FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_manifest" AS manifest
                    WHERE manifest."file_name" = batch."__rw_cdc_file_name"
               )
        ) AS subquery
        WHERE dedupe_id = 1
    ) AS source
    ON target."id" = source."id"
    WHEN MATCHED AND source."__op" IN (2, 4) THEN DELETE
    WHEN MATCHED AND source."__op" IN (1, 3) THEN UPDATE SET target."id" = source."id", target."val" = source."val"
    WHEN NOT MATCHED AND source."__op" IN (1, 3) THEN INSERT ("id", "val") VALUES (source."id", source."val");

    MERGE INTO "test_db"."test_schema"."rw_snowflake_sink_cdc_manifest" AS manifest
    USING (
        SELECT DISTINCT "__rw_cdc_file_name" AS "file_name"
        FROM "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"
        WHERE "__rw_cdc_file_name" IS NOT NULL
    ) AS loaded_file
    ON manifest."file_name" = loaded_file."file_name"
    WHEN NOT MATCHED THEN INSERT ("file_name") VALUES (loaded_file."file_name");

    DELETE FROM "test_db"."test_schema"."serverless_cdc_table"
    USING "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"
    WHERE EQUAL_NULL("test_db"."test_schema"."serverless_cdc_table"."id", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."id") AND EQUAL_NULL("test_db"."test_schema"."serverless_cdc_table"."val", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."val") AND EQUAL_NULL("test_db"."test_schema"."serverless_cdc_table"."__row_id", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__row_id") AND EQUAL_NULL("test_db"."test_schema"."serverless_cdc_table"."__op", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__op") AND EQUAL_NULL("test_db"."test_schema"."serverless_cdc_table"."__rw_cdc_file_name", "test_db"."test_schema"."rw_snowflake_sink_cdc_batch"."__rw_cdc_file_name");

    DROP TABLE IF EXISTS "test_db"."test_schema"."rw_snowflake_sink_cdc_batch";
END;"#;
        let expected = expected
            .replace(
                SNOWFLAKE_CDC_BATCH_TABLE_PREFIX,
                &build_snowflake_cdc_batch_table_name(1),
            )
            .replace(
                SNOWFLAKE_CDC_MANIFEST_TABLE_PREFIX,
                &build_snowflake_cdc_manifest_table_name(
                    "serverless_cdc_table",
                    "serverless_target_table",
                    1,
                ),
            );
        assert_eq!(normalize_sql(&task_sql), normalize_sql(&expected));
    }

    #[test]
    fn test_build_create_pipe_sql_stage_has_trailing_slash() {
        let sql = build_create_pipe_sql(
            "reservations_intermediate",
            "test_db",
            "test_schema",
            "RW_S3_STAGE",
            "reservations_pipe",
            "reservations",
        );
        assert!(
            sql.contains(r#"FROM @"test_db"."test_schema"."RW_S3_STAGE"/reservations/ "#),
            "unexpected pipe sql: {sql}"
        );
        assert!(!sql.contains("ON_ERROR"));
        assert!(!sql.contains("PURGE = TRUE"));
    }

    #[test]
    fn test_drain_and_pause_legacy_pipe_without_replacing_its_load_history() {
        let context = SnowflakeTaskContext {
            target_table_name: "reservations".to_owned(),
            cdc_table_name: Some("reservations_cdc".to_owned()),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            sink_id: 7,
            warehouse: Some("test_warehouse".to_owned()),
            stage: Some("RW_S3_STAGE".to_owned()),
            stage_path: Some("reservations__rw_cdc_v2_7".to_owned()),
            ..Default::default()
        };
        let sqls = build_drain_legacy_pipe_sqls(&context);

        assert_eq!(sqls.len(), 1);
        let drain_sql = normalize_sql(&sqls[0]);
        assert!(drain_sql.contains(
            r#"PARSE_JSON(SYSTEM$PIPE_STATUS('"test_db"."test_schema"."reservations_pipe"'))"#
        ));
        assert!(drain_sql.contains("execution_state != 'RUNNING'"));
        assert!(
            drain_sql.contains(
                r#"SHOW PIPES LIKE 'reservations_pipe' IN SCHEMA "test_db"."test_schema""#
            )
        );
        assert!(drain_sql.contains(r#"MAX("definition")"#));
        assert!(!drain_sql.contains("INFORMATION_SCHEMA"));
        assert!(drain_sql.contains("IF (FALSE) THEN"));
        assert!(drain_sql.contains("RAISE missing_pipe_handoff_state"));
        assert!(drain_sql.contains(
            r#"POSITION('"test_db"."test_schema"."reservations_cdc"' IN pipe_definition) = 0"#
        ));
        assert!(drain_sql.contains(
            r#"POSITION('@"test_db"."test_schema"."RW_S3_STAGE"/reservations/' IN pipe_definition) = 0"#
        ));
        let marker_task_name = build_snowflake_cdc_handoff_marker_task_name("reservations");
        assert!(drain_sql.contains(&format!(
            r#"SHOW TASKS LIKE '{marker_task_name}' IN SCHEMA "test_db"."test_schema""#
        )));
        assert!(drain_sql.contains(&format!(
            r#"CREATE TASK IF NOT EXISTS "test_db"."test_schema"."{marker_task_name}" WAREHOUSE = test_warehouse COMMENT = '{}' AS SELECT 1"#,
            SNOWFLAKE_CDC_HANDOFF_MARKER_TASK_COMMENT
        )));
        assert!(drain_sql.contains("IF (execution_state = 'PAUSED') THEN"));
        assert!(drain_sql.contains("IF (marker_exists AND pending_file_count = 0"));
        assert!(
            drain_sql.find("IF (execution_state = 'PAUSED')").unwrap()
                < drain_sql
                    .find("POSITION('\"test_db\".\"test_schema\".\"reservations_cdc\"'")
                    .unwrap()
        );
        assert!(!drain_sql.contains(
            "ALTER PIPE IF EXISTS \"test_db\".\"test_schema\".\"reservations_pipe\" SET COMMENT"
        ));
        assert_eq!(
            drain_sql
                .matches("GET(pipe_status, 'pendingHistoryRefreshJobsCount')")
                .count(),
            3
        );
        assert_eq!(
            drain_sql
                .matches("pending_file_count = 0 AND pending_history_refresh_jobs_count = 0")
                .count(),
            3
        );
        assert!(drain_sql.contains(
            r#"EXECUTE IMMEDIATE 'ALTER PIPE IF EXISTS "test_db"."test_schema"."reservations_pipe" REFRESH'"#
        ));
        assert!(drain_sql.contains(
            r#"EXECUTE IMMEDIATE 'ALTER PIPE IF EXISTS "test_db"."test_schema"."reservations_pipe" SET PIPE_EXECUTION_PAUSED = TRUE'"#
        ));
        let refresh_position = drain_sql.find("reservations_pipe\" REFRESH").unwrap();
        let marker_position = drain_sql
            .find(&format!(
                "CREATE TASK IF NOT EXISTS \"test_db\".\"test_schema\".\"{marker_task_name}\""
            ))
            .unwrap();
        let pause_position = drain_sql
            .find("reservations_pipe\" SET PIPE_EXECUTION_PAUSED = TRUE")
            .unwrap();
        assert!(refresh_position < marker_position);
        assert!(marker_position < pause_position);
        assert!(drain_sql.contains(&format!(
            "IF (attempts = {}) THEN",
            SNOWFLAKE_LEGACY_PIPE_DRAIN_TIMEOUT_SECONDS
        )));
    }

    #[test]
    fn test_serverless_legacy_pipe_handoff_uses_serverless_marker_task() {
        let context = SnowflakeTaskContext {
            target_table_name: "reservations".to_owned(),
            cdc_table_name: Some("reservations_cdc".to_owned()),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            sink_id: 7,
            task_serverless: true,
            stage: Some("RW_S3_STAGE".to_owned()),
            ..Default::default()
        };

        let drain_sql = normalize_sql(&build_drain_legacy_pipe_sqls(&context)[0]);
        assert!(drain_sql.contains(
            "USER_TASK_MANAGED_INITIAL_WAREHOUSE_SIZE = 'XSMALL' COMMENT = 'RisingWave Snowflake CDC handoff marker. Do not modify.' AS SELECT 1"
        ));
        assert!(!drain_sql.contains("INFORMATION_SCHEMA"));
    }

    #[test]
    fn test_current_protocol_can_initialize_without_legacy_pipe() {
        let context = SnowflakeTaskContext {
            target_table_name: "reservations".to_owned(),
            cdc_table_name: Some("reservations_cdc".to_owned()),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            warehouse: Some("test_warehouse".to_owned()),
            stage: Some("RW_S3_STAGE".to_owned()),
            is_current_cdc_protocol: true,
            ..Default::default()
        };

        let drain_sql = normalize_sql(&build_drain_legacy_pipe_sqls(&context)[0]);
        assert!(drain_sql.contains("IF (TRUE) THEN"));
        assert!(
            drain_sql.contains("RETURN 'No legacy pipe exists for this current-protocol sink'")
        );
    }

    #[test]
    fn test_cdc_batch_table_name_is_sink_specific() {
        assert_eq!(
            build_snowflake_cdc_batch_table_name(42),
            "rw_snowflake_sink_cdc_batch_42"
        );
    }

    #[test]
    fn test_cdc_stage_is_sink_specific_and_task_name_is_bounded() {
        let sink_1 = SinkId::new(1);
        let sink_2 = SinkId::new(2);

        assert_ne!(
            build_snowflake_cdc_stage_path("target", sink_1),
            build_snowflake_cdc_stage_path("target", sink_2)
        );
        let marker_task_name = build_snowflake_cdc_handoff_marker_task_name("target");
        assert!(marker_task_name.starts_with("rw_snowflake_sink_cdc_handoff_"));
        assert!(marker_task_name.len() <= SNOWFLAKE_MAX_IDENTIFIER_LENGTH);
        assert_eq!(
            marker_task_name,
            build_snowflake_cdc_handoff_marker_task_name("target")
        );
        let manifest_table_name_1 =
            build_snowflake_cdc_manifest_table_name("cdc", "target", sink_1.as_raw_id());
        let manifest_table_name_2 =
            build_snowflake_cdc_manifest_table_name("cdc", "target", sink_2.as_raw_id());
        assert_ne!(manifest_table_name_1, manifest_table_name_2);
        assert!(manifest_table_name_1.len() <= SNOWFLAKE_MAX_IDENTIFIER_LENGTH);
        let task_name = build_snowflake_merge_task_name("cdc", "target", sink_1.as_raw_id());
        assert!(task_name.starts_with("rw_snowflake_sink_cdc_task_"));
        assert!(task_name.len() <= SNOWFLAKE_MAX_IDENTIFIER_LENGTH);
        assert_eq!(
            task_name,
            build_snowflake_merge_task_name("cdc", "target", sink_1.as_raw_id())
        );
        assert_ne!(
            task_name,
            build_snowflake_merge_task_name("cdc", "target", sink_2.as_raw_id())
        );
        assert_ne!(
            task_name,
            build_snowflake_merge_task_name("other_cdc", "target", sink_1.as_raw_id())
        );
        assert_eq!(
            build_legacy_snowflake_merge_task_name("cdc", "target"),
            Some("rw_snowflake_sink_from_cdc_to_target".to_owned())
        );

        let long_name = "x".repeat(SNOWFLAKE_MAX_IDENTIFIER_LENGTH);
        assert!(
            build_snowflake_merge_task_name(&long_name, &long_name, u32::MAX).len()
                <= SNOWFLAKE_MAX_IDENTIFIER_LENGTH
        );
        assert_eq!(
            build_legacy_snowflake_merge_task_name(&long_name, &long_name),
            None
        );
    }

    #[test]
    fn test_legacy_task_handoff_does_not_target_sink_specific_task() {
        let context = SnowflakeTaskContext {
            task_name: Some(build_snowflake_merge_task_name("cdc", "target", 1)),
            cdc_table_name: Some("cdc".to_owned()),
            target_table_name: "target".to_owned(),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            ..Default::default()
        };
        let legacy_task_name = build_legacy_snowflake_merge_task_name("cdc", "target").unwrap();

        let active_task_sqls =
            build_quiesce_task_sqls_for_name(&context, context.task_name.as_deref().unwrap());
        let legacy_task_sqls = build_quiesce_task_sqls_for_name(&context, &legacy_task_name);
        assert_ne!(active_task_sqls[0], legacy_task_sqls[0]);
        assert_eq!(
            legacy_task_sqls[0],
            r#"ALTER TASK IF EXISTS "test_db"."test_schema"."rw_snowflake_sink_from_cdc_to_target" SUSPEND"#
        );
        assert_eq!(
            build_drop_task_sql_for_name(&context, &legacy_task_name),
            r#"DROP TASK IF EXISTS "test_db"."test_schema"."rw_snowflake_sink_from_cdc_to_target""#
        );
    }

    #[test]
    fn test_quiesce_task_before_legacy_pipe_refresh() {
        let context = SnowflakeTaskContext {
            task_name: Some("test_task".to_owned()),
            database: "test_db".to_owned(),
            schema_name: "test_schema".to_owned(),
            ..Default::default()
        };

        let sqls =
            build_quiesce_task_sqls_for_name(&context, context.task_name.as_deref().unwrap());
        assert_eq!(sqls.len(), 2);
        assert_eq!(
            sqls[0],
            r#"ALTER TASK IF EXISTS "test_db"."test_schema"."test_task" SUSPEND"#
        );
        let wait_sql = normalize_sql(&sqls[1]);
        assert!(
            wait_sql.contains(r#"SHOW TASKS LIKE 'test_task' IN SCHEMA "test_db"."test_schema""#)
        );
        assert!(wait_sql.contains("IF (task_name_count = 0) THEN RETURN 'Task does not exist'"));
        assert!(wait_sql.contains(
            r#"cancel_result := SYSTEM$USER_TASK_CANCEL_ONGOING_EXECUTIONS('"test_db"."test_schema"."test_task"')"#
        ));
        assert!(wait_sql.contains("has no currently running executions"));
        assert!(!wait_sql.contains("INFORMATION_SCHEMA.TASK_HISTORY"));
        assert!(wait_sql.contains(&format!(
            "IF (attempts = {}) THEN",
            SNOWFLAKE_TASK_QUIESCENCE_TIMEOUT_SECONDS
        )));
    }

    #[test]
    fn test_convert_snowflake_decimal_data_type() {
        assert_eq!(
            convert_snowflake_data_type(&DataType::Decimal).unwrap(),
            "DECIMAL(38, 10)"
        );
    }
}

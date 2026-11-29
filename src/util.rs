use std::{collections::HashMap, path::Path, sync::Arc};

use aws_sdk_s3::{
    error::SdkError,
    operation::{get_object::GetObjectError, head_object::HeadObjectError},
    primitives::{ByteStream, SdkBody},
};
use backend::S3Backend;
use fractic_server_error::ServerError;
use futures_util::{stream, StreamExt as _, TryStreamExt as _};
use serde::Serialize;

use crate::{
    constants::TARGET_CALLOUT_CONCURRENCY,
    errors::{S3CalloutError, S3InvalidOperation, S3ItemParsingError, S3NotFound},
    S3CtxView,
};

pub mod backend;

const WAIT_FOR_KEY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

pub struct S3Util {
    pub backend: Arc<dyn S3Backend>,
    pub bucket: String,
}

pub struct S3KeyGenerator {}
impl S3KeyGenerator {
    pub fn date_partitioned_unique_key(
        prefix: &str,
        datetime: &chrono::DateTime<chrono::Utc>,
    ) -> String {
        format!(
            "{prefix}/{year}/{month}/{day}/{epoch:011}-{uuid}",
            year = datetime.format("%Y"),
            month = datetime.format("%m"),
            day = datetime.format("%d"),
            epoch = datetime.timestamp(),
            uuid = uuid::Uuid::new_v4(),
        )
    }
}

impl S3Util {
    pub async fn new(ctx: &dyn S3CtxView, bucket: impl Into<String>) -> Result<Self, ServerError> {
        Ok(Self {
            backend: ctx.s3_backend().await?,
            bucket: bucket.into(),
        })
    }

    pub async fn put_serializable<T: Serialize>(
        &self,
        key: String,
        data: T,
    ) -> Result<(), ServerError> {
        let serialized = serde_json::to_string(&data)
            .map_err(|e| S3InvalidOperation::with_debug("failed to serialize object", &e))?;
        let body = ByteStream::new(SdkBody::from(serialized));
        self.backend
            .put_object(
                self.bucket.clone(),
                key,
                body,
                "application/json".to_string(),
                None,
            )
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to put serializable", &e))?;
        Ok(())
    }

    pub async fn put_string(&self, key: String, text: String) -> Result<(), ServerError> {
        self.backend
            .put_object(
                self.bucket.clone(),
                key,
                ByteStream::new(SdkBody::from(text)),
                "text/plain; charset=utf-8".to_string(),
                None,
            )
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to put raw", &e))?;
        Ok(())
    }

    pub async fn get_serializable<T: for<'de> serde::Deserialize<'de>>(
        &self,
        key: String,
    ) -> Result<T, ServerError> {
        deserialize(&self.get_bytes(key).await?)
    }

    /// `None` when no object has this key: for objects that may be absent,
    /// where a missing key is not a failure.
    pub async fn get_serializable_if_exists<T: for<'de> serde::Deserialize<'de>>(
        &self,
        key: String,
    ) -> Result<Option<T>, ServerError> {
        self.get_bytes_if_exists(key)
            .await?
            .map(|bytes| deserialize(&bytes))
            .transpose()
    }

    pub async fn get_string(&self, key: String) -> Result<String, ServerError> {
        String::from_utf8(self.get_bytes(key).await?)
            .map_err(|e| S3ItemParsingError::with_debug("failed to parse object body", &e))
    }

    pub async fn get_bytes(&self, key: String) -> Result<Vec<u8>, ServerError> {
        self.get_bytes_if_exists(key)
            .await?
            .ok_or_else(|| S3NotFound::new())
    }

    async fn get_bytes_if_exists(&self, key: String) -> Result<Option<Vec<u8>>, ServerError> {
        let output = match self.backend.get_object(self.bucket.clone(), key).await {
            Ok(output) => output,
            Err(SdkError::ServiceError(e)) if matches!(e.err(), GetObjectError::NoSuchKey(_)) => {
                return Ok(None);
            }
            Err(e) => return Err(S3CalloutError::with_debug("failed to get object", &e)),
        };
        let bytes = output
            .body
            .collect()
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to read object body", &e))?
            .into_bytes();
        Ok(Some(bytes.to_vec()))
    }

    pub async fn upload_file(
        &self,
        key: String,
        filename: &str,
        metadata: Option<HashMap<String, String>>,
    ) -> Result<(), ServerError> {
        let path = Path::new(filename);
        let content_type = mime_guess::from_path(path).first_or_octet_stream();
        let body = ByteStream::from_path(path)
            .await
            .map_err(|e| S3InvalidOperation::with_debug("failed to open file", &e))?;
        self.backend
            .put_object(
                self.bucket.clone(),
                key,
                body,
                content_type.to_string(),
                metadata,
            )
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to upload file", &e))?;
        Ok(())
    }

    pub async fn move_object(
        &self,
        source_key: String,
        target_key: String,
    ) -> Result<(), ServerError> {
        self.backend
            .copy_object(self.bucket.clone(), source_key.clone(), target_key)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to copy object", &e))?;
        self.backend
            .delete_object(self.bucket.clone(), source_key)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to delete object", &e))?;
        Ok(())
    }

    pub async fn delete_object(&self, key: String) -> Result<(), ServerError> {
        self.backend
            .delete_object(self.bucket.clone(), key)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to delete object", &e))?;
        Ok(())
    }

    pub async fn delete_objects(&self, keys: Vec<String>) -> Result<(), ServerError> {
        let _: Vec<()> = stream::iter(keys)
            .map(|key| {
                let backend = self.backend.clone();
                let bucket = self.bucket.clone();
                async move {
                    backend
                        .delete_object(bucket, key)
                        .await
                        .map(|_| ())
                        .map_err(|e| S3CalloutError::with_debug("failed to delete object", &e))
                }
            })
            .buffer_unordered(TARGET_CALLOUT_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(())
    }

    pub async fn key_exists(&self, key: String) -> Result<bool, ServerError> {
        match self.backend.head_object(self.bucket.clone(), key).await {
            Ok(_) => Ok(true),
            Err(sdk_error) => match sdk_error {
                SdkError::ServiceError(e) => match e.err() {
                    HeadObjectError::NotFound(_) => Ok(false),
                    _ => Err(S3CalloutError::with_debug(
                        "unexpected error running HeadObject operation",
                        &e.err().to_string(),
                    )),
                },
                _ => Err(S3CalloutError::with_debug(
                    "failed to check key existance",
                    &sdk_error,
                )),
            },
        }
    }

    // If key exists, returns Some(metadata), else None.
    pub async fn get_metadata_if_key_exists(
        &self,
        key: String,
    ) -> Result<Option<HashMap<String, String>>, ServerError> {
        match self.backend.head_object(self.bucket.clone(), key).await {
            Ok(output) => Ok(Some(output.metadata.unwrap_or_default())),
            Err(sdk_error) => match sdk_error {
                SdkError::ServiceError(e) => match e.err() {
                    HeadObjectError::NotFound(_) => Ok(None),
                    _ => Err(S3CalloutError::with_debug(
                        "unexpected error running HeadObject operation",
                        &e.err().to_string(),
                    )),
                },
                _ => Err(S3CalloutError::with_debug(
                    "failed to check key existance",
                    &sdk_error,
                )),
            },
        }
    }

    pub async fn wait_until_key_exists(&self, key: String) -> Result<(), ServerError> {
        self.backend
            .wait_until_object_exists(self.bucket.clone(), key, WAIT_FOR_KEY_TIMEOUT)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to wait for key existance", &e))?;
        Ok(())
    }

    pub async fn generate_presigned_url(
        &self,
        key: String,
        expires_in: std::time::Duration,
    ) -> Result<String, ServerError> {
        let presigned_request = self
            .backend
            .generate_presigned_url(self.bucket.clone(), key, expires_in)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to generate presigned URL", &e))?;
        Ok(presigned_request.uri().into())
    }

    pub async fn get_size(&self, key: String) -> Result<i64, ServerError> {
        let output = self
            .backend
            .head_object(self.bucket.clone(), key)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to get object size", &e))?;
        Ok(output.content_length.unwrap_or_default())
    }

    /// List all keys in the bucket that start with `key_prefix`.
    pub async fn list(&self, key_prefix: String) -> Result<Vec<String>, ServerError> {
        self.backend
            .list_keys(self.bucket.clone(), key_prefix)
            .await
            .map_err(|e| S3CalloutError::with_debug("failed to list keys", &e))
    }
}

// Helpers.
// ----------------------------------------------------------------------------

fn deserialize<T: for<'de> serde::Deserialize<'de>>(bytes: &[u8]) -> Result<T, ServerError> {
    serde_json::from_slice(bytes)
        .map_err(|e| S3ItemParsingError::with_debug("failed to deserialize object", &e))
}

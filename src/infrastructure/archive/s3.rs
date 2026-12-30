use super::manifest::valid_key;
use crate::{
    Error,
    observation::port::history_storage::{HistoryStorage, Metadata, StorageError},
};
use futures_util::TryStreamExt;
use object_store::{
    ClientOptions, ObjectStore, PutMode, RetryConfig,
    aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut},
    path::Path,
    prefix::PrefixStore,
};
use std::time::Duration;

pub(crate) struct S3 {
    store: PrefixStore<AmazonS3>,
    pub destination: String,
}

pub(crate) struct Connection {
    pub bucket: String,
    pub region: String,
    pub prefix: String,
    pub endpoint: Option<String>,
    pub access_key: String,
    pub secret_key: String,
    pub token: Option<String>,
}

pub(crate) fn connect(connection: Connection) -> Result<S3, Error> {
    let Connection {
        bucket,
        region,
        prefix,
        endpoint,
        access_key,
        secret_key,
        token,
    } = connection;
    if bucket.is_empty()
        || region.is_empty()
        || bucket.contains('/')
        || (!prefix.is_empty() && !valid_key(&format!("live/{prefix}")))
    {
        return Err(Error::Config(
            "Проверьте bucket, region и prefix для S3".into(),
        ));
    }
    let destination = serde_json::to_string(&(&endpoint, &region, &bucket, &prefix))?;
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region(region)
        .with_access_key_id(access_key)
        .with_secret_access_key(secret_key)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .with_client_options(
            ClientOptions::new()
                .with_connect_timeout(Duration::from_secs(3))
                .with_timeout(Duration::from_secs(30)),
        );
    if let Some(token) = token {
        builder = builder.with_token(token);
    }
    if let Some(url) = endpoint {
        let loopback = url
            .strip_prefix("http://127.0.0.1:")
            .is_some_and(|p| p.parse::<u16>().is_ok());
        if (!loopback && !url.starts_with("https://")) || url.contains(['@', '?', '#']) {
            return Err(Error::Config("S3 требует HTTPS вне 127.0.0.1".into()));
        }
        builder = builder.with_allow_http(loopback).with_endpoint(url);
    }
    let store = builder
        .build()
        .map_err(|_| Error::Config("Не удалось настроить S3".into()))?;
    Ok(S3 {
        store: PrefixStore::new(store, prefix),
        destination,
    })
}

fn path(key: &str) -> Result<Path, StorageError> {
    if !valid_key(key) {
        return Err(StorageError::Key);
    }
    Path::parse(key).map_err(|_| StorageError::Key)
}

#[async_trait::async_trait]
impl HistoryStorage for S3 {
    async fn read(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        match self.store.get(&path(key)?).await {
            Ok(data) => Ok(Some(
                data.bytes()
                    .await
                    .map_err(|_| StorageError::Unavailable)?
                    .to_vec(),
            )),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(_) => Err(StorageError::Unavailable),
        }
    }

    async fn create(&self, key: &str, data: Vec<u8>) -> Result<bool, StorageError> {
        match self
            .store
            .put_opts(&path(key)?, data.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(true),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Ok(false),
            Err(_) => Err(StorageError::Unavailable),
        }
    }

    async fn metadata(&self, key: &str) -> Result<Option<Metadata>, StorageError> {
        match self.store.head(&path(key)?).await {
            Ok(meta) => Ok(Some(Metadata {
                size: meta.size,
                modified: meta.last_modified.into(),
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(_) => Err(StorageError::Unavailable),
        }
    }

    async fn list(&self) -> Result<Vec<String>, StorageError> {
        let mut keys = Vec::new();
        for dir in ["live", "archives"] {
            let prefix = Path::from(dir);
            let mut stream = self.store.list(Some(&prefix));
            while let Some(meta) = stream
                .try_next()
                .await
                .map_err(|_| StorageError::Unavailable)?
            {
                let key = meta.location.to_string();
                if valid_key(&key) {
                    keys.push(key);
                }
            }
        }
        keys.sort();
        Ok(keys)
    }
}

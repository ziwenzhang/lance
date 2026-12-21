// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashMap;
use std::sync::Arc;

use object_store::ObjectStore as OSObjectStore;
use opendal::{Operator, services::Oss};
use url::Url;

use crate::object_store::dynamic_opendal::DynamicOpenDalStore;
use crate::object_store::opendal_store::OpendalStore;
use crate::object_store::read_dir::{FirstPageListing, RecursiveList};
use crate::object_store::{
    DEFAULT_CLOUD_BLOCK_SIZE, DEFAULT_CLOUD_IO_PARALLELISM, DEFAULT_MAX_IOP_SIZE, ObjectStore,
    ObjectStoreParams, ObjectStoreProvider, StorageOptions,
};
use lance_core::error::{Error, Result};

use super::opendal::finish_opendal_store;

#[derive(Default, Debug)]
pub struct OssStoreProvider;

impl OssStoreProvider {
    fn base_oss_options(
        base_path: &Url,
        storage_options: &StorageOptions,
    ) -> Result<HashMap<String, String>> {
        let bucket = base_path
            .host_str()
            .ok_or_else(|| Error::invalid_input("OSS URL must contain bucket name"))?
            .to_string();

        let prefix = base_path.path().trim_start_matches('/').to_string();

        // Snapshot env-backed OSS defaults at store construction time. Dynamic provider
        // options can still override these values during per-request config merging.
        let mut config_map: HashMap<String, String> = std::env::vars()
            .filter(|(key, _)| {
                key.starts_with("OSS_")
                    || key.starts_with("AWS_")
                    || key.starts_with("ALIBABA_CLOUD_")
            })
            .map(|(key, value)| {
                let normalized_key = key
                    .to_lowercase()
                    .replace("oss_", "")
                    .replace("aws_", "")
                    .replace("alibaba_cloud_", "");
                (normalized_key, value)
            })
            .collect();

        config_map.extend(storage_options.0.clone());

        config_map.insert("bucket".to_string(), bucket);
        if prefix.is_empty() {
            config_map.remove("root");
        } else {
            config_map.insert("root".to_string(), "/".to_string());
        }

        Ok(config_map)
    }

    /// Normalize OSS storage options, resolving aliases for well-known keys
    /// while passing through all other options (e.g. `role_arn`,
    /// `sts_endpoint`, `allow_anonymous`, etc.) so that OpenDAL can use them.
    fn normalize_oss_config(options: &HashMap<String, String>) -> Result<HashMap<String, String>> {
        let mut config_map = options.clone();

        let alias_groups: &[(&str, &[&str])] = &[
            ("endpoint", &["oss_endpoint"]),
            ("access_key_id", &["oss_access_key_id"]),
            ("access_key_secret", &["oss_secret_access_key"]),
            ("region", &["oss_region"]),
            ("security_token", &["oss_security_token"]),
        ];

        for (canonical, aliases) in alias_groups {
            for alias in *aliases {
                if let Some(value) = config_map.remove(*alias) {
                    config_map.insert(canonical.to_string(), value);
                    break;
                }
            }
        }

        if !config_map.contains_key("endpoint") {
            return Err(Error::invalid_input(
                "OSS endpoint is required. Please provide 'oss_endpoint' in storage options or set OSS_ENDPOINT environment variable",
            ));
        }

        Ok(config_map)
    }

    fn build_oss_store(config_map: HashMap<String, String>) -> Result<OpendalStore> {
        let storage_options = StorageOptions(config_map);
        let max_retries = storage_options.client_max_retries();
        let operator = Operator::from_iter::<Oss>(storage_options.0)
            .map_err(|e| Error::invalid_input(format!("Failed to create OSS operator: {:?}", e)))?;
        Ok(finish_opendal_store(operator, max_retries))
    }
}

#[lance_derive::async_trait]
impl ObjectStoreProvider for OssStoreProvider {
    fn builtin_physical_provider_token(&self) -> Option<super::BuiltinPhysicalProviderToken> {
        Some(super::BuiltinPhysicalProviderToken::new(
            super::BuiltinPhysicalStoreKind::Oss,
        ))
    }
    async fn new_store(&self, base_path: Url, params: &ObjectStoreParams) -> Result<ObjectStore> {
        let block_size = params.block_size.unwrap_or(DEFAULT_CLOUD_BLOCK_SIZE);
        let storage_options =
            StorageOptions::new(params.storage_options().cloned().unwrap_or_default());

        let base_options = Self::base_oss_options(&base_path, &storage_options)?;
        let accessor = params.get_accessor();

        let (inner, directory_store): (Arc<dyn RecursiveList>, Arc<dyn OSObjectStore>) =
            if let Some(accessor) = accessor.filter(|a| a.has_provider()) {
                let dynamic = DynamicOpenDalStore::new(
                    format!("oss:{}", base_path),
                    base_options,
                    accessor,
                    Self::normalize_oss_config,
                    Self::build_oss_store,
                )
                .with_protected_keys(["bucket", "root"]);
                (
                    Arc::new(dynamic.clone()),
                    Arc::new(dynamic.with_directory_view()),
                )
            } else {
                let store = Self::build_oss_store(Self::normalize_oss_config(&base_options)?)?;
                (Arc::new(store.clone()), Arc::new(store.directory_view()))
            };

        let first_page_listing = FirstPageListing::StartAfter(Arc::downgrade(&inner));
        let inner: Arc<dyn OSObjectStore> = inner;
        let mut url = base_path;
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }

        Ok(ObjectStore {
            scheme: "oss".to_string(),
            opendal_path_encoding: Some(Arc::downgrade(&inner)),
            directory_store: Some((directory_store, Arc::downgrade(&inner))),
            builtin_physical_store: Some((
                super::BuiltinPhysicalStoreKind::Oss,
                Arc::downgrade(&inner),
            )),
            inner,
            external_blob_inner: None,
            mutation_backend: None,
            _external_blob_origin: None,
            local_dir_operations: None,
            local_fsync: false,
            block_size,
            has_explicit_block_size: params.block_size.is_some(),
            max_iop_size: *DEFAULT_MAX_IOP_SIZE,
            use_constant_size_upload_parts: params.use_constant_size_upload_parts,
            list_is_lexically_ordered: params.list_is_lexically_ordered.unwrap_or(true),
            io_parallelism: params.resolved_io_parallelism(DEFAULT_CLOUD_IO_PARALLELISM)?,
            download_retry_count: storage_options.download_retry_count(),
            scheduler_error_mode: Default::default(),
            io_tracker: Default::default(),
            store_prefix: self.calculate_object_store_prefix(&url, params.storage_options())?,
            // Non-recursive directory pages still use a full listing.
            paginated_lister: None,
            first_page_listing: Some(first_page_listing),
            commit_handler_type: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::object_store::opendal_store::OpendalStore;
    use crate::object_store::providers::BuiltinPhysicalStoreKind;
    use crate::object_store::read_dir::{FirstPageListing, RecursiveList};
    use crate::object_store::{ObjectStore, ObjectStoreParams, ObjectStoreRegistry};
    use futures::TryStreamExt;
    use http::{Request, Response};
    use object_store::path::Path;
    use opendal::{
        Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, services::Oss,
    };
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use std::collections::HashMap;
    use std::sync::Arc;

    use super::OssStoreProvider;
    use crate::object_store::StorageOptionsAccessor;
    use crate::object_store::dynamic_opendal::DynamicOpenDalStore;
    use crate::object_store::test_utils::StaticMockStorageOptionsProvider;
    use url::Url;

    #[derive(Default)]
    struct OssPages(Arc<AtomicUsize>);

    impl HttpTransport for OssPages {
        async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            let url = Url::parse(&request.uri().to_string()).unwrap();
            let params: HashMap<_, _> = url.query_pairs().collect();
            assert_eq!(params["prefix"], "v/");
            let (key, more, token) = match self.0.fetch_add(1, Ordering::Relaxed) {
                0 => {
                    assert_eq!(params["max-keys"], "1");
                    assert!(!params.contains_key("start-after"));
                    ("v/#", true, "unused")
                }
                1 => {
                    assert!(!params.contains_key("max-keys"));
                    assert_eq!(params["start-after"], "v/#");
                    assert!(!params.contains_key("continuation-token"));
                    ("v/b", true, "next")
                }
                2 => {
                    assert!(!params.contains_key("max-keys"));
                    assert!(!params.contains_key("start-after"));
                    assert_eq!(params["continuation-token"], "next");
                    ("v/c", false, "")
                }
                _ => panic!("unexpected extra LIST"),
            };
            let body = Buffer::from(format!(
                "<ListBucketResult><IsTruncated>{more}</IsTruncated><NextContinuationToken>{token}</NextContinuationToken><Contents><Key>{key}</Key><Size>1</Size><ETag>e</ETag><LastModified>2026-10-09T00:00:00Z</LastModified></Contents></ListBucketResult>"
            ));
            let len = body.len() as u64;
            Ok(Response::builder()
                .status(200)
                .body(HttpBody::new(futures::stream::iter([Ok(body)]), Some(len)))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn oss_resumes_after_first_page_at_default_size() {
        let options = HashMap::from([
            ("bucket".to_owned(), "example".to_owned()),
            (
                "endpoint".to_owned(),
                "https://oss-cn-hangzhou.aliyuncs.com".to_owned(),
            ),
            ("region".to_owned(), "cn-hangzhou".to_owned()),
            ("access_key_id".to_owned(), "test".to_owned()),
            ("access_key_secret".to_owned(), "test".to_owned()),
        ]);
        let params = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                options.clone(),
            ))),
            ..Default::default()
        };
        let (store, dir) = ObjectStore::from_uri_and_params(
            Arc::new(ObjectStoreRegistry::default()),
            "oss://example/v",
            &params,
        )
        .await
        .unwrap();
        let mut store = (*store).clone();
        let limit = NonZeroUsize::MIN;
        assert!(
            store
                .try_list_with_first_page_limit(dir.clone(), limit)
                .is_some()
        );
        let mock = OssPages::default();
        let count = mock.0.clone();
        let op = Operator::from_iter::<Oss>(options)
            .unwrap()
            .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(mock)));
        let inner: Arc<dyn RecursiveList> = Arc::new(OpendalStore::new(op));
        store.first_page_listing = Some(FirstPageListing::StartAfter(Arc::downgrade(&inner)));
        store.inner = inner;
        store.set_builtin_physical_store(Some(BuiltinPhysicalStoreKind::Oss));
        let mut files = store
            .try_list_with_first_page_limit(dir, limit)
            .unwrap()
            .map_ok(|m| m.location);
        assert_eq!(files.try_next().await.unwrap(), Some(Path::from("v/#")));
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(
            files.try_collect::<Vec<_>>().await.unwrap(),
            [Path::from("v/b"), Path::from("v/c")]
        );
        assert_eq!(count.load(Ordering::Relaxed), 3);
    }
    #[test]
    fn test_oss_alias_options_override_canonical_env_options() {
        let config = OssStoreProvider::normalize_oss_config(&HashMap::from([
            (
                "endpoint".to_string(),
                "https://env.example.com".to_string(),
            ),
            (
                "oss_endpoint".to_string(),
                "https://user.example.com".to_string(),
            ),
            ("access_key_id".to_string(), "env-akid".to_string()),
            ("oss_access_key_id".to_string(), "user-akid".to_string()),
            ("access_key_secret".to_string(), "env-secret".to_string()),
            (
                "oss_secret_access_key".to_string(),
                "user-secret".to_string(),
            ),
            ("region".to_string(), "env-region".to_string()),
            ("oss_region".to_string(), "user-region".to_string()),
            ("security_token".to_string(), "env-token".to_string()),
            ("oss_security_token".to_string(), "user-token".to_string()),
            ("bucket".to_string(), "bucket".to_string()),
        ]))
        .unwrap();

        assert_eq!(config.get("endpoint").unwrap(), "https://user.example.com");
        assert_eq!(config.get("access_key_id").unwrap(), "user-akid");
        assert_eq!(config.get("access_key_secret").unwrap(), "user-secret");
        assert_eq!(config.get("region").unwrap(), "user-region");
        assert_eq!(config.get("security_token").unwrap(), "user-token");
        assert!(!config.contains_key("oss_endpoint"));
        assert!(!config.contains_key("oss_security_token"));
    }

    #[test]
    fn test_oss_url_bucket_and_root_are_authoritative() {
        let storage_options = crate::object_store::StorageOptions(HashMap::from([
            (
                "oss_endpoint".to_string(),
                "https://oss-cn-hangzhou.aliyuncs.com".to_string(),
            ),
            ("bucket".to_string(), "storage-options-bucket".to_string()),
            ("root".to_string(), "/storage-options-root".to_string()),
        ]));
        let base_options = OssStoreProvider::base_oss_options(
            &Url::parse("oss://url-bucket/path").unwrap(),
            &storage_options,
        )
        .unwrap();
        let config = OssStoreProvider::normalize_oss_config(&base_options).unwrap();

        assert_eq!(config.get("bucket").unwrap(), "url-bucket");
        assert_eq!(config.get("root").unwrap(), "/");
    }

    #[test]
    fn test_oss_empty_url_path_removes_storage_option_root() {
        let storage_options = crate::object_store::StorageOptions(HashMap::from([
            (
                "oss_endpoint".to_string(),
                "https://oss-cn-hangzhou.aliyuncs.com".to_string(),
            ),
            ("root".to_string(), "/storage-options-root".to_string()),
        ]));
        let base_options = OssStoreProvider::base_oss_options(
            &Url::parse("oss://url-bucket").unwrap(),
            &storage_options,
        )
        .unwrap();
        let config = OssStoreProvider::normalize_oss_config(&base_options).unwrap();

        assert_eq!(config.get("bucket").unwrap(), "url-bucket");
        assert!(!config.contains_key("root"));
    }

    #[tokio::test]
    async fn test_dynamic_opendal_oss_store_uses_provider_credentials() {
        let accessor = Arc::new(StorageOptionsAccessor::with_provider(Arc::new(
            StaticMockStorageOptionsProvider {
                options: HashMap::from([
                    (
                        "oss_endpoint".to_string(),
                        "https://oss-cn-hangzhou.aliyuncs.com".to_string(),
                    ),
                    ("oss_access_key_id".to_string(), "akid".to_string()),
                    ("oss_secret_access_key".to_string(), "secret".to_string()),
                    ("oss_security_token".to_string(), "token".to_string()),
                ]),
            },
        )));

        let base_options = OssStoreProvider::base_oss_options(
            &Url::parse("oss://bucket/path").unwrap(),
            &crate::object_store::StorageOptions(HashMap::new()),
        )
        .unwrap();

        let store = DynamicOpenDalStore::new(
            "oss",
            base_options,
            accessor,
            OssStoreProvider::normalize_oss_config,
            OssStoreProvider::build_oss_store,
        );

        let current_store = store
            .current_store()
            .await
            .expect("dynamic OpenDAL OSS store should build");

        assert!(current_store.to_string().contains("Opendal"));
    }
}

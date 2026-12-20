use std::time::Instant;

use serde_json::Value;
use tokio::time::{sleep, timeout_at};

use crate::{Client, Error, ErrorCode, Result, v1alpha1::rpc::*, v1alpha1::*};

// Keep token acquisition, deadlines and conversion from borrowed RPC responses
// identical for all unary helpers.
macro_rules! unary {
    ($client:expr, $service:ident, $method:ident, $request:expr) => {{
        let request = $request;
        $client
            .call(|http, config| async move {
                $service::new(http, config)
                    .$method(request)
                    .await
                    .map(|r| r.into_owned())
            })
            .await
    }};
}

mod inputs;

fn validate_numbers(value: &Value) -> Result<()> {
    match value {
        Value::Array(items) => items.iter().try_for_each(validate_numbers),
        Value::Object(fields) => fields.values().try_for_each(validate_numbers),
        Value::Number(n) if n.as_f64().is_none_or(|f| f.abs() > 9_007_199_254_740_991.0) => Err(
            Error::Invalid("spec number outside the exact Struct integer range"),
        ),
        _ => Ok(()),
    }
}

enum WaitFor {
    Succeeded,
    Ready,
    Connection,
}

impl WaitFor {
    fn reached(&self, resource: &Resource) -> Result<bool> {
        if !(1..=9_007_199_254_740_991).contains(&resource.generation) {
            return Ok(false);
        }
        let current = |object: &buffa_types::Struct| {
            object.get("observedGeneration").and_then(|v| v.as_number())
                == Some(resource.generation as f64)
        };
        if matches!(self, Self::Connection) {
            let Some(conditions) = resource.status.get("conditions").and_then(|v| v.as_list())
            else {
                return Ok(false);
            };
            return Ok(["RuntimeReady", "ArtifactAccessReady", "AcceptingNewScans"]
                .iter()
                .all(|key| {
                    conditions
                        .values
                        .iter()
                        .filter_map(|v| v.as_struct())
                        .any(|condition| {
                            condition.get("type").and_then(|v| v.as_str()) == Some(*key)
                                && condition.get("status").and_then(|v| v.as_str()) == Some("True")
                                && current(condition)
                        })
                }));
        }
        if !current(&resource.status) {
            return Ok(false);
        }
        match resource.status.get("phase").and_then(|v| v.as_str()) {
            Some("Succeeded") => Ok(matches!(self, Self::Succeeded)),
            Some("Ready") => Ok(matches!(self, Self::Ready)),
            Some("Failed") => Err(Error::Terminal("Failed")),
            Some("Cancelled") => Err(Error::Terminal("Cancelled")),
            Some("Invalid") => Err(Error::Terminal("Invalid")),
            Some("NeedsReview") => Err(Error::Terminal("NeedsReview")),
            Some("Deleting") => Err(Error::Deleting),
            _ => Ok(false),
        }
    }
}

fn page(result: Result<ListResourcesResponse>, token: &str) -> Result<ListResourcesResponse> {
    match result {
        Ok(p) if !token.is_empty() && p.next_page_token == token => Err(Error::StalledCursor),
        Err(Error::Rpc(e)) if e.code == ErrorCode::OutOfRange => Err(Error::RestartListing(e)),
        other => other,
    }
}

impl Client {
    fn get_request(&self, name: &str) -> Result<GetResourceRequest> {
        if name.trim().is_empty() {
            return Err(Error::Invalid("a resource name is required"));
        }
        Ok(GetResourceRequest {
            namespace: self.namespace.clone(),
            name: name.into(),
            ..Default::default()
        })
    }

    fn list_request(&self, size: i32, token: &str) -> Result<ListResourcesRequest> {
        if !(0..=500).contains(&size) {
            return Err(Error::Invalid("page size must be 0..=500"));
        }
        Ok(ListResourcesRequest {
            namespace: self.namespace.clone(),
            page_size: size,
            page_token: token.into(),
            ..Default::default()
        })
    }

    fn create_request(&self, name: &str, spec: Value) -> Result<CreateResourceRequest> {
        let identity = self.get_request(name)?;
        if !spec.is_object() {
            return Err(Error::Invalid("spec must be a JSON object"));
        }
        validate_numbers(&spec)?;
        let spec: buffa_types::Struct =
            serde_json::from_value(spec).map_err(|_| Error::Invalid("invalid protobuf Struct"))?;
        Ok(CreateResourceRequest {
            namespace: identity.namespace,
            name: identity.name,
            spec: spec.into(),
            ..Default::default()
        })
    }

    fn check_name(&self, resource: &Resource, name: &str) -> Result<()> {
        if resource.namespace != self.namespace || name.trim().is_empty() || resource.name != name {
            return Err(Error::Identity);
        }
        Ok(())
    }

    fn check_identity(&self, resource: &Resource, name: &str) -> Result<()> {
        self.check_name(resource, name)?;
        if resource.uid.trim().is_empty() {
            return Err(Error::Identity);
        }
        Ok(())
    }

    fn check_active(&self, resource: &Resource, name: &str) -> Result<()> {
        self.check_identity(resource, name)?;
        if !resource.deletion_timestamp.is_empty() {
            return Err(Error::Deleting);
        }
        Ok(())
    }

    /// Inspect setup permissions and policy defaults.
    pub async fn get_namespace_setup(&self) -> Result<GetNamespaceSetupResponse> {
        unary!(
            self,
            CatalogServiceClient,
            get_namespace_setup,
            GetNamespaceSetupRequest {
                namespace: self.namespace.clone(),
                ..Default::default()
            }
        )
    }

    /// Discover registered providers, capabilities and schemas for this workspace.
    pub async fn list_connector_providers(&self) -> Result<ListConnectorProvidersResponse> {
        unary!(
            self,
            ProviderCatalogServiceClient,
            list_connector_providers,
            ListConnectorProvidersRequest {
                namespace: self.namespace.clone(),
                ..Default::default()
            }
        )
    }

    /// Read a table by Kubernetes name.
    pub async fn get_table(&self, name: &str) -> Result<Resource> {
        unary!(
            self,
            CatalogServiceClient,
            get_table,
            self.get_request(name)?
        )
    }

    /// Read the existing prediction query.
    pub async fn get_prediction_query(&self, name: &str) -> Result<Resource> {
        unary!(
            self,
            CatalogServiceClient,
            get_prediction_query,
            self.get_request(name)?
        )
    }

    /// Read a snapshot preparation including its status.
    pub async fn get_snapshot_preparation(&self, name: &str) -> Result<Resource> {
        unary!(
            self,
            CatalogServiceClient,
            get_snapshot_preparation,
            self.get_request(name)?
        )
    }

    /// List a page of tables. Start with an empty token. Size zero chooses the server default.
    pub async fn list_tables(&self, size: i32, token: &str) -> Result<ListResourcesResponse> {
        page(
            unary!(
                self,
                CatalogServiceClient,
                list_tables,
                self.list_request(size, token)?
            ),
            token,
        )
    }

    /// List a page of training runs. Pass the previous next_page_token unchanged.
    pub async fn list_training_runs(
        &self,
        size: i32,
        token: &str,
    ) -> Result<ListResourcesResponse> {
        page(
            unary!(
                self,
                TrainingServiceClient,
                list_training_runs,
                self.list_request(size, token)?
            ),
            token,
        )
    }

    /// List a page of prediction runs. Pass the previous next_page_token unchanged.
    pub async fn list_prediction_runs(
        &self,
        size: i32,
        token: &str,
    ) -> Result<ListResourcesResponse> {
        page(
            unary!(
                self,
                PredictionServiceClient,
                list_prediction_runs,
                self.list_request(size, token)?
            ),
            token,
        )
    }

    /// Submit a training spec once. Reconcile uncertain outcomes by name.
    pub async fn create_training_run(&self, name: &str, spec: Value) -> Result<Resource> {
        let run = unary!(
            self,
            TrainingServiceClient,
            create_training_run,
            self.create_request(name, spec)?
        )?;
        self.check_active(&run, name)?;
        Ok(run)
    }

    /// Submit a prediction spec once. Reconcile uncertain outcomes by name.
    pub async fn create_prediction_run(&self, name: &str, spec: Value) -> Result<Resource> {
        let run = unary!(
            self,
            PredictionServiceClient,
            create_prediction_run,
            self.create_request(name, spec)?
        )?;
        self.check_active(&run, name)?;
        Ok(run)
    }

    /// Read the current training run for this name.
    pub async fn get_training_run(&self, name: &str) -> Result<Resource> {
        unary!(
            self,
            TrainingServiceClient,
            get_training_run,
            self.get_request(name)?
        )
    }

    /// Read the current prediction run for this name.
    pub async fn get_prediction_run(&self, name: &str) -> Result<Resource> {
        unary!(
            self,
            PredictionServiceClient,
            get_prediction_run,
            self.get_request(name)?
        )
    }

    /// Wait for the same training run to succeed. Dropping the future stops local polling.
    pub async fn wait_training_run(&self, run: &Resource, deadline: Instant) -> Result<Resource> {
        self.wait(run, deadline, WaitFor::Succeeded, || {
            self.get_training_run(&run.name)
        })
        .await
    }

    /// Wait for the same prediction run to succeed. Timeout does not cancel remote work.
    pub async fn wait_prediction_run(&self, run: &Resource, deadline: Instant) -> Result<Resource> {
        self.wait(run, deadline, WaitFor::Succeeded, || {
            self.get_prediction_run(&run.name)
        })
        .await
    }

    async fn wait<Fut: Future<Output = Result<Resource>>>(
        &self,
        original: &Resource,
        deadline: Instant,
        until: WaitFor,
        get: impl Fn() -> Fut,
    ) -> Result<Resource> {
        self.check_active(original, &original.name)?;
        timeout_at(deadline.into(), async {
            loop {
                if Instant::now() >= deadline {
                    return Err(Error::Deadline);
                }
                let current = get().await?;
                self.check_active(&current, &original.name)?;
                if current.uid != original.uid {
                    return Err(Error::Identity);
                }
                if until.reached(&current)? {
                    return Ok(current);
                }
                sleep(self.poll_interval).await;
            }
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    /// Retrieve the report and verify its training UID. The original report_json is preserved.
    pub async fn get_training_run_report(&self, run: &Resource) -> Result<TrainingReportResponse> {
        self.check_active(run, &run.name)?;
        let report = unary!(
            self,
            TrainingServiceClient,
            get_training_run_report,
            GetArtifactRequest {
                namespace: run.namespace.clone(),
                name: run.name.clone(),
                uid: run.uid.clone(),
                ..Default::default()
            }
        )?;
        if report.training_run_uid != run.uid {
            return Err(Error::ArtifactMismatch);
        }
        Ok(report)
    }

    /// List a page of prediction files. Use next_offset while has_more is true.
    pub async fn list_prediction_run_files(
        &self,
        run: &Resource,
        offset: u32,
        size: u32,
    ) -> Result<ListArtifactFilesResponse> {
        self.check_active(run, &run.name)?;
        if size > 100 {
            return Err(Error::Invalid("file page size exceeds 100"));
        }
        let files = unary!(
            self,
            PredictionServiceClient,
            list_prediction_run_files,
            ListArtifactFilesRequest {
                namespace: run.namespace.clone(),
                name: run.name.clone(),
                uid: run.uid.clone(),
                offset,
                page_size: size,
                ..Default::default()
            }
        )?;
        if files.manifest_digest.is_empty() {
            return Err(Error::ArtifactMismatch);
        }
        if files.has_more && files.next_offset <= offset {
            return Err(Error::StalledCursor);
        }
        Ok(files)
    }

    /// Preview up to 100 rows using the exact manifest digest and file index from a listing.
    pub async fn preview_prediction_run(
        &self,
        run: &Resource,
        digest: &str,
        index: u32,
        offset: u64,
        limit: u32,
    ) -> Result<PreviewArtifactResponse> {
        self.check_active(run, &run.name)?;
        if digest.is_empty() || limit > 100 {
            return Err(Error::Invalid(
                "a manifest digest and row limit 0..=100 are required",
            ));
        }
        let preview = unary!(
            self,
            PredictionServiceClient,
            preview_prediction_run,
            PreviewArtifactRequest {
                namespace: run.namespace.clone(),
                name: run.name.clone(),
                uid: run.uid.clone(),
                manifest_digest: digest.into(),
                file_index: index,
                row_offset: offset,
                row_limit: limit,
                ..Default::default()
            }
        )?;
        if preview.manifest_digest != digest
            || !preview.file.is_set()
            || preview.file.index != index
        {
            return Err(Error::ArtifactMismatch);
        }
        if preview.has_more && preview.next_row_offset <= offset {
            return Err(Error::StalledCursor);
        }
        Ok(preview)
    }
}

impl TrainingReportResponse {
    /// Parse a report into a caller-selected type without changing the verified JSON text.
    pub fn parse_report<'a, T: serde::Deserialize<'a>>(&'a self) -> serde_json::Result<T> {
        serde_json::from_str(&self.report_json)
    }
}

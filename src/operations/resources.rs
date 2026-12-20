//! Core resources, snapshot history and artifact reads.

use crate::models;

use super::{page, streams::sha256_digest};
use crate::{Client, Error, ResourceKind, Result, v1alpha1::rpc::*, v1alpha1::*};

/// Exactly one parent or the set of snapshots whose parents no longer exist.
pub enum SnapshotHistory<'a> {
    Parent(&'a str),
    Orphaned,
}

macro_rules! preview {
    ($service:ident, $method:ident) => {
        /// Preview up to 100 rows using the exact manifest digest and file index from a listing.
        pub async fn $method(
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
                $service,
                $method,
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
    };
}

macro_rules! create {
    ($service:ident, $method:ident, $spec:ident) => {
        /// Submit the full spec once and verify the new resource's name, namespace and UID.
        pub async fn $method(&self, name: &str, spec: models::$spec) -> Result<Resource> {
            let resource = unary!(self, $service, $method, self.create_request(name, spec)?)?;
            self.check_active(&resource, name)?;
            Ok(resource)
        }
    };
}

macro_rules! get {
    ($service:ident, $method:ident) => {
        /// Read the named resource with its current UID and opaque version.
        pub async fn $method(&self, name: &str) -> Result<Resource> {
            let resource = unary!(self, $service, $method, self.get_request(name)?)?;
            self.check_identity(&resource, name)?;
            Ok(resource)
        }
    };
}

macro_rules! setup {
    ($create:ident, $get:ident, $spec:ident) => {
        /// Create the workspace singleton named default with the full spec.
        pub async fn $create(&self, spec: models::$spec) -> Result<Resource> {
            let resource = unary!(
                self,
                CatalogServiceClient,
                $create,
                self.create_request("default", spec)?
            )?;
            self.check_active(&resource, "default")?;
            Ok(resource)
        }
        /// Read the workspace singleton named default.
        pub async fn $get(&self) -> Result<Resource> {
            let resource = unary!(
                self,
                CatalogServiceClient,
                $get,
                self.get_request("default")?
            )?;
            self.check_identity(&resource, "default")?;
            Ok(resource)
        }
    };
}

macro_rules! list {
    ($service:ident,$method:ident) => {
        /// Read one page. Use zero for the server default and pass the next token unchanged.
        pub async fn $method(&self, size: i32, token: &str) -> Result<ListResourcesResponse> {
            let response = page(
                unary!(self, $service, $method, self.list_request(size, token)?),
                token,
                |p| &p.next_page_token,
            )?;
            for resource in &response.resources {
                self.check_identity(resource, &resource.name)?;
            }
            Ok(response)
        }
    };
}

pub(super) fn model_run_uid(model: &Resource) -> Result<&str> {
    model
        .spec
        .get("trainingRunRef")
        .and_then(|v| v.as_struct())
        .and_then(|v| v.get("uid"))
        .and_then(|v| v.as_str())
        .filter(|uid| !uid.trim().is_empty())
        .ok_or(Error::Invalid("model spec must identify its training run"))
}

impl Client {
    setup!(create_artifact_store, get_artifact_store, ArtifactStoreSpec);
    setup!(
        create_ballista_cluster,
        get_ballista_cluster,
        BallistaClusterSpec
    );
    setup!(
        create_prokrust_policy,
        get_prokrust_policy,
        ProkrustPolicySpec
    );

    create!(CatalogServiceClient, create_table, TableSpec);
    create!(CatalogServiceClient, create_graph, GraphSpec);
    create!(
        CatalogServiceClient,
        create_prediction_query,
        PredictionQuerySpec
    );
    create!(
        CatalogServiceClient,
        create_snapshot_preparation,
        SnapshotPreparationSpec
    );
    create!(
        CatalogServiceClient,
        create_graph_snapshot,
        GraphSnapshotSpec
    );
    create!(
        CatalogServiceClient,
        create_snapshot_build,
        SnapshotBuildSpec
    );
    create!(
        CatalogServiceClient,
        create_table_snapshot,
        TableSnapshotSpec
    );
    create!(
        PredictionServiceClient,
        create_prediction_run,
        PredictionRunSpec
    );
    create!(
        PredictionServiceClient,
        create_inference_endpoint,
        InferenceEndpointSpec
    );
    create!(TrainingServiceClient, create_training_run, TrainingRunSpec);
    create!(
        TrainingServiceClient,
        create_training_study,
        TrainingStudySpec
    );

    get!(CatalogServiceClient, get_table);
    get!(CatalogServiceClient, get_graph);
    get!(CatalogServiceClient, get_prediction_query);
    get!(CatalogServiceClient, get_snapshot_preparation);
    get!(CatalogServiceClient, get_graph_snapshot);
    get!(CatalogServiceClient, get_snapshot_build);
    get!(CatalogServiceClient, get_table_snapshot);
    get!(PredictionServiceClient, get_prediction_run);
    get!(PredictionServiceClient, get_inference_endpoint);
    get!(TrainingServiceClient, get_training_run);
    get!(TrainingServiceClient, get_model);
    get!(TrainingServiceClient, get_training_study);

    list!(CatalogServiceClient, list_tables);
    list!(CatalogServiceClient, list_graph_snapshots);
    list!(CatalogServiceClient, list_graphs);
    list!(CatalogServiceClient, list_prediction_queries);
    list!(CatalogServiceClient, list_snapshot_builds);
    list!(CatalogServiceClient, list_snapshot_preparations);
    list!(CatalogServiceClient, list_table_snapshots);
    list!(PredictionServiceClient, list_prediction_runs);
    list!(PredictionServiceClient, list_inference_endpoints);
    list!(TrainingServiceClient, list_training_runs);
    list!(TrainingServiceClient, list_models);
    list!(TrainingServiceClient, list_training_studies);

    preview!(PredictionServiceClient, preview_prediction_run);
    preview!(CatalogServiceClient, preview_table_snapshot);

    /// List TableSnapshot or GraphSnapshot history. Size zero returns counts only.
    pub async fn list_snapshot_history(
        &self,
        kind: ResourceKind,
        filter: SnapshotHistory<'_>,
        size: i32,
        token: &str,
    ) -> Result<ListSnapshotHistoryResponse> {
        if !matches!(
            kind,
            ResourceKind::GraphSnapshot | ResourceKind::TableSnapshot
        ) || !(0..=100).contains(&size)
            || token.len() > 2048
        {
            return Err(Error::Invalid(
                "expected a snapshot kind and history page size 0..=100 with a bounded token",
            ));
        }
        let (parent_name, orphaned_only) = match filter {
            SnapshotHistory::Orphaned => (String::new(), true),
            SnapshotHistory::Parent(name) => (self.get_request(name)?.name, false),
        };
        let result = page(
            unary!(
                self,
                CatalogServiceClient,
                list_snapshot_history,
                ListSnapshotHistoryRequest {
                    namespace: self.namespace.clone(),
                    snapshot_kind: kind.as_str().into(),
                    parent_name,
                    orphaned_only,
                    page_size: size,
                    page_token: token.into(),
                    ..Default::default()
                }
            ),
            token,
            |p| &p.next_page_token,
        )?;
        for item in &result.resources {
            self.check_identity(item, &item.name)?;
        }
        Ok(result)
    }

    /// Read statistics for the exact table snapshot, retaining optional counters and timestamps.
    pub async fn get_table_snapshot_profile(
        &self,
        snapshot: &Resource,
    ) -> Result<GetTableSnapshotProfileResponse> {
        self.check_active(snapshot, &snapshot.name)?;
        let profile = unary!(
            self,
            CatalogServiceClient,
            get_table_snapshot_profile,
            GetTableSnapshotProfileRequest {
                namespace: self.namespace.clone(),
                name: snapshot.name.clone(),
                uid: snapshot.uid.clone(),
                ..Default::default()
            }
        )?;
        let published = snapshot
            .status
            .get("publication")
            .and_then(|v| v.as_struct())
            .and_then(|v| v.get("artifactDigest"))
            .and_then(|v| v.as_str());
        let reference = &profile.snapshot_ref;
        if reference.kind != "TableSnapshot"
            || reference.namespace != self.namespace
            || reference.name != snapshot.name
            || reference.uid != snapshot.uid
            || profile.manifest_digest.is_empty()
            || profile.published_artifact_digest.is_empty()
            || published.is_some_and(|digest| digest != profile.published_artifact_digest)
        {
            return Err(Error::ArtifactMismatch);
        }
        Ok(profile)
    }

    /// Select a published conversion report by manifest, or use None for the
    /// current failed build's owner-bound reports. The server may truncate samples.
    pub async fn get_table_snapshot_conversion_report(
        &self,
        snapshot: &Resource,
        manifest: Option<&str>,
        index: u32,
    ) -> Result<ConversionReportResponse> {
        self.check_active(snapshot, &snapshot.name)?;
        if manifest.is_some_and(|s| !sha256_digest(s)) {
            return Err(Error::Invalid(
                "use a SHA-256 manifest digest or omit it for a failed conversion report",
            ));
        }
        let digest = manifest.unwrap_or_default();
        let report = unary!(
            self,
            CatalogServiceClient,
            get_table_snapshot_conversion_report,
            GetConversionReportRequest {
                namespace: self.namespace.clone(),
                name: snapshot.name.clone(),
                uid: snapshot.uid.clone(),
                manifest_digest: digest.into(),
                report_index: index,
                ..Default::default()
            }
        )?;
        if report.manifest_digest != digest
            || report.report_digest.is_empty()
            || report.report_json.is_empty()
            || index >= report.total_reports
        {
            return Err(Error::ArtifactMismatch);
        }
        Ok(report)
    }

    /// Read a model's retained report, checking the originating training UID
    /// and any artifact digests recorded in the model spec.
    pub async fn get_model_report(&self, model: &Resource) -> Result<TrainingReportResponse> {
        self.check_active(model, &model.name)?;
        let run_uid = model_run_uid(model)?;
        let report = unary!(
            self,
            TrainingServiceClient,
            get_model_report,
            GetArtifactRequest {
                namespace: self.namespace.clone(),
                name: model.name.clone(),
                uid: model.uid.clone(),
                ..Default::default()
            }
        )?;
        let manifest = model
            .spec
            .get("artifact")
            .and_then(|v| v.as_struct())
            .and_then(|v| v.get("digest"))
            .and_then(|v| v.as_str());
        let digest = model
            .spec
            .get("trainingResultDigest")
            .and_then(|v| v.as_str());
        if report.training_run_uid != run_uid
            || report.report_json.is_empty()
            || report.manifest_digest.is_empty()
            || report.report_digest.is_empty()
            || manifest.is_some_and(|v| v != report.manifest_digest)
            || digest.is_some_and(|v| v != report.report_digest)
        {
            return Err(Error::ArtifactMismatch);
        }
        Ok(report)
    }
}

use std::collections::HashSet;

use serde_json::{Value, json};

use super::ResourceKind;
use crate::{
    Client, Error, Result, operations::inputs::connection_type, v1alpha1::rpc::*, v1alpha1::*,
};

const QUERY_INTENT: &str = "ml.prokrust.ai/query-cascade";

/// A server review tied to its issuing client, resource kind and immutable response.
/// Inspect the full response before deciding whether to remove any children.
pub struct DeletionReview {
    client: Client,
    kind: ResourceKind,
    response: ReviewDeletionResponse,
}

/// Exact reviewed child set, parent version and stable request ID for one deletion intent.
pub struct CascadeDeletion {
    client: Client,
    request: DeleteResourceRequest,
}

fn study_intent(resource: &Resource) -> Option<&buffa_types::Value> {
    resource
        .spec
        .get("control")?
        .as_struct()?
        .get("deleteChildren")
}

fn validate_children(children: &[ResourceReference], study: bool) -> Result<()> {
    let limit = if study { 16 } else { 512 };
    if !(1..=limit).contains(&children.len()) {
        return Err(Error::Invalid("invalid number of reviewed children"));
    }
    let mut names = HashSet::new();
    let mut uids = HashSet::new();
    for child in children {
        let valid = match child.kind.as_str() {
            "TrainingRun" => true,
            "Model" | "TrainingStudy" | "PredictionRun" => !study,
            _ => false,
        };
        if !valid
            || child.name.trim().is_empty()
            || child.uid.trim().is_empty()
            || !names.insert((&child.kind, &child.name))
            || !uids.insert(&child.uid)
        {
            return Err(Error::Invalid("invalid or duplicate reviewed child"));
        }
    }
    Ok(())
}

// A persisted intent can only be resumed with its original ID, owner and inventory.
// Study children are always TrainingRuns and omit the kind in the persisted spec.
fn check_saved_intent(
    saved: Value,
    uid: &str,
    request_id: &str,
    children: &[ResourceReference],
    study: bool,
) -> Result<()> {
    let owner = if study { "studyUid" } else { "queryUid" };
    let expected: Vec<_> = children
        .iter()
        .map(|child| {
            if study {
                json!({"name":child.name,"uid":child.uid})
            } else {
                json!({"kind":child.kind,"name":child.name,"uid":child.uid})
            }
        })
        .collect();
    if saved[owner] != uid
        || saved["requestId"] != request_id
        || saved["reviewedResourceVersion"]
            .as_str()
            .is_none_or(|v| v.trim().is_empty())
        || saved["children"] != Value::Array(expected)
    {
        return Err(Error::Invalid(
            "saved deletion intent differs from the requested cascade",
        ));
    }
    Ok(())
}

impl DeletionReview {
    /// Full review including permissions, dependants, retention and nested child decisions.
    pub fn details(&self) -> &ReviewDeletionResponse {
        &self.response
    }

    /// The exact resource and version observed by the server during this review.
    pub fn resource(&self) -> &Resource {
        &self.response.resource
    }

    /// Explicitly authorize all reviewed children for a PredictionQuery or TrainingStudy.
    /// Consumes the review and freezes the request. This method performs no I/O.
    pub fn into_cascade(self, request_id: &str) -> Result<CascadeDeletion> {
        if request_id.trim().is_empty() || !(8..=64).contains(&request_id.chars().count()) {
            return Err(Error::Invalid(
                "use a deletion request ID of 8 to 64 characters",
            ));
        }
        let review = &self.response;
        if review.managed || !review.permissions_known {
            return Err(Error::Invalid(
                "review requires an unmanaged resource and known permissions",
            ));
        }
        let resource = self.resource();
        let mut request = self.client.delete_request(resource)?;
        match self.kind {
            ResourceKind::PredictionQuery => {
                // The ordinary decision is typically false when the query has children.
                let cascade = &review.query_cascade;
                if !cascade.allowed || !cascade.permissions_known || !cascade.blockers.is_empty() {
                    return Err(Error::Invalid("query cascade was not authorized"));
                }
                validate_children(&cascade.children, false)?;
                if let Some(raw) = resource.annotations.get(QUERY_INTENT) {
                    let saved = serde_json::from_str(raw)
                        .map_err(|_| Error::Invalid("invalid saved query cascade"))?;
                    check_saved_intent(saved, &resource.uid, request_id, &cascade.children, false)?;
                }
                request.query_cascade = QueryCascadeRequest {
                    request_id: request_id.into(),
                    children: cascade.children.clone(),
                    ..Default::default()
                }
                .into();
            }
            ResourceKind::TrainingStudy => {
                let child_review = &review.study_children;
                if !review.allowed || !child_review.allowed || !child_review.permissions_known {
                    return Err(Error::Invalid("study child deletion was not authorized"));
                }
                validate_children(&child_review.children, true)?;
                if let Some(saved) = study_intent(resource) {
                    let saved = serde_json::to_value(saved)
                        .map_err(|_| Error::Invalid("invalid saved child deletion"))?;
                    check_saved_intent(
                        saved,
                        &resource.uid,
                        request_id,
                        &child_review.children,
                        true,
                    )?;
                }
                request.study_children = StudyChildDeletionRequest {
                    request_id: request_id.into(),
                    children: child_review.children.clone(),
                    ..Default::default()
                }
                .into();
            }
            _ => {
                return Err(Error::Invalid(
                    "only studies and queries support cascade deletion",
                ));
            }
        }
        Ok(CascadeDeletion {
            client: self.client,
            request,
        })
    }
}

impl CascadeDeletion {
    /// Inspect the frozen request without changing it.
    pub fn request(&self) -> &DeleteResourceRequest {
        &self.request
    }

    /// Submit once. If the outcome is uncertain, reuse this same intent to replay it.
    pub async fn submit(&self) -> Result<DeleteResourceResponse> {
        let result = if self.request.query_cascade.is_set() {
            unary!(
                self.client,
                CatalogServiceClient,
                delete_prediction_query,
                self.request.clone()
            )?
        } else {
            unary!(
                self.client,
                TrainingServiceClient,
                delete_training_study,
                self.request.clone()
            )?
        };
        self.client.check_delete_result(&self.request, &result)?;
        Ok(result)
    }
}

macro_rules! remove {
    ($service:ident, $method:ident, $kind:ident) => {
        /// Submit an ordinary UID- and version-bound deletion. Never requests child deletion.
        pub async fn $method(&self, resource: &Resource) -> Result<DeleteResourceResponse> {
            let request = self.ordinary_delete(ResourceKind::$kind, resource)?;
            let result = unary!(self, $service, $method, request.clone())?;
            self.check_delete_result(&request, &result)?;
            Ok(result)
        }
    };
}

impl Client {
    /// Review dependencies using the current name and UID. The server supplies a fresh version.
    pub async fn review_deletion(
        &self,
        kind: ResourceKind,
        resource: &Resource,
    ) -> Result<DeletionReview> {
        self.check_identity(resource, &resource.name)?;
        let response = unary!(
            self,
            CatalogServiceClient,
            review_deletion,
            ReviewDeletionRequest {
                namespace: self.namespace.clone(),
                kind: kind.as_str().into(),
                name: resource.name.clone(),
                uid: resource.uid.clone(),
                ..Default::default()
            }
        )?;
        self.check_result(resource, &response.resource)?;
        if (response.query_cascade.is_set() && kind != ResourceKind::PredictionQuery)
            || (response.study_children.is_set() && kind != ResourceKind::TrainingStudy)
        {
            return Err(Error::InvalidResponse(
                "deletion review contains an unrelated child decision",
            ));
        }
        Ok(DeletionReview {
            client: self.clone(),
            kind,
            response,
        })
    }

    fn delete_request(&self, resource: &Resource) -> Result<DeleteResourceRequest> {
        self.check_write(resource)?;
        Ok(DeleteResourceRequest {
            namespace: self.namespace.clone(),
            name: resource.name.clone(),
            uid: resource.uid.clone(),
            resource_version: resource.resource_version.clone(),
            ..Default::default()
        })
    }

    fn ordinary_delete(
        &self,
        kind: ResourceKind,
        resource: &Resource,
    ) -> Result<DeleteResourceRequest> {
        if (kind == ResourceKind::PredictionQuery
            && resource.annotations.contains_key(QUERY_INTENT))
            || (kind == ResourceKind::TrainingStudy && study_intent(resource).is_some())
        {
            return Err(Error::Invalid(
                "an existing cascade requires its original reviewed intent",
            ));
        }
        self.delete_request(resource)
    }

    fn check_delete_result(
        &self,
        request: &DeleteResourceRequest,
        response: &DeleteResourceResponse,
    ) -> Result<()> {
        if !response.deletion_requested {
            return Err(Error::InvalidResponse("deletion was not acknowledged"));
        }
        self.check_identity(&response.resource, &request.name)?;
        if response.resource.uid != request.uid
            || response.resource.resource_version.trim().is_empty()
            || (!request.query_cascade.is_set()
                && !request.study_children.is_set()
                && request.resource_version != response.resource.resource_version)
        {
            return Err(Error::Identity);
        }
        Ok(())
    }

    remove!(CatalogServiceClient, delete_artifact_store, ArtifactStore);
    remove!(
        CatalogServiceClient,
        delete_ballista_cluster,
        BallistaCluster
    );
    remove!(CatalogServiceClient, delete_graph, Graph);
    remove!(CatalogServiceClient, delete_graph_snapshot, GraphSnapshot);
    remove!(
        CatalogServiceClient,
        delete_prediction_query,
        PredictionQuery
    );
    remove!(CatalogServiceClient, delete_prokrust_policy, ProkrustPolicy);
    remove!(CatalogServiceClient, delete_snapshot_build, SnapshotBuild);
    remove!(
        CatalogServiceClient,
        delete_snapshot_preparation,
        SnapshotPreparation
    );
    remove!(CatalogServiceClient, delete_table, Table);
    remove!(CatalogServiceClient, delete_table_snapshot, TableSnapshot);
    remove!(
        PredictionServiceClient,
        delete_inference_endpoint,
        InferenceEndpoint
    );
    remove!(
        PredictionServiceClient,
        delete_prediction_run,
        PredictionRun
    );
    remove!(TrainingServiceClient, delete_model, Model);
    remove!(TrainingServiceClient, delete_training_run, TrainingRun);
    remove!(TrainingServiceClient, delete_training_study, TrainingStudy);

    /// Delete a registered connection using its exact type, UID and version.
    /// The provider service normally returns only deletion_requested.
    pub async fn delete_source_connection(
        &self,
        kind: &ConnectionType,
        resource: &Resource,
    ) -> Result<DeleteResourceResponse> {
        self.check_write(resource)?;
        let response = unary!(
            self,
            ProviderCatalogServiceClient,
            delete_source_connection,
            DeleteSourceConnectionRequest {
                namespace: self.namespace.clone(),
                r#type: connection_type(kind)?.into(),
                name: resource.name.clone(),
                uid: resource.uid.clone(),
                resource_version: resource.resource_version.clone(),
                ..Default::default()
            }
        )?;
        if !response.deletion_requested {
            return Err(Error::InvalidResponse(
                "connection deletion was not acknowledged",
            ));
        }
        if response.resource.is_set() {
            self.check_result(resource, &response.resource)?;
        }
        Ok(response)
    }
}

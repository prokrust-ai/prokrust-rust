//! Mutations are submitted once with the identity supplied by the caller.

use crate::models;

use super::json_struct;
use crate::{Client, Error, Result, v1alpha1::rpc::*, v1alpha1::*};

mod deletion;
mod retry;
pub use deletion::{CascadeDeletion, DeletionReview};
pub use retry::PreparationRetry;

macro_rules! kinds {
    ($($kind:ident),+ $(,)?) => {
        /// Core kinds accepted by deletion review. Connection types come from provider discovery.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum ResourceKind { $($kind),+ }

        impl ResourceKind {
            /// Case-sensitive Kubernetes kind.
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$kind => stringify!($kind)),+ }
            }
        }
    };
}

kinds!(
    ArtifactStore,
    BallistaCluster,
    Graph,
    GraphSnapshot,
    InferenceEndpoint,
    Model,
    PredictionQuery,
    PredictionRun,
    ProkrustPolicy,
    SnapshotBuild,
    SnapshotPreparation,
    Table,
    TableSnapshot,
    TrainingRun,
    TrainingStudy,
);

macro_rules! update {
    ($service:ident, $method:ident, $spec:ident) => {
        /// Replace the entire spec using the current UID and opaque resource version.
        /// On conflict, refresh the resource and reconsider the change.
        pub async fn $method(&self, resource: &Resource, spec: models::$spec) -> Result<Resource> {
            self.check_write(resource)?;
            let updated = unary!(
                self,
                $service,
                $method,
                UpdateResourceRequest {
                    namespace: self.namespace.clone(),
                    name: resource.name.clone(),
                    uid: resource.uid.clone(),
                    resource_version: resource.resource_version.clone(),
                    spec: json_struct(spec)?.into(),
                    ..Default::default()
                }
            )?;
            self.check_result(resource, &updated)?;
            Ok(updated)
        }
    };
}

macro_rules! cancel {
    ($service:ident, $method:ident) => {
        /// Request cancellation of the observed version once. The resource can still be running.
        pub async fn $method(&self, resource: &Resource) -> Result<Resource> {
            let updated = unary!(self, $service, $method, self.cancel_request(resource)?)?;
            self.check_result(resource, &updated)?;
            Ok(updated)
        }
    };
}

impl Client {
    fn check_write(&self, resource: &Resource) -> Result<()> {
        self.check_active(resource, &resource.name)?;
        if resource.resource_version.trim().is_empty() {
            return Err(Error::Invalid("a current resource version is required"));
        }
        Ok(())
    }

    fn check_result(&self, original: &Resource, updated: &Resource) -> Result<()> {
        self.check_identity(updated, &original.name)?;
        if original.uid != updated.uid || updated.resource_version.trim().is_empty() {
            return Err(Error::Identity);
        }
        Ok(())
    }

    fn cancel_request(&self, resource: &Resource) -> Result<CancelResourceRequest> {
        self.check_write(resource)?;
        Ok(CancelResourceRequest {
            namespace: self.namespace.clone(),
            name: resource.name.clone(),
            uid: resource.uid.clone(),
            resource_version: resource.resource_version.clone(),
            ..Default::default()
        })
    }

    cancel!(CatalogServiceClient, cancel_graph_snapshot);
    cancel!(CatalogServiceClient, cancel_table_snapshot);
    cancel!(CatalogServiceClient, cancel_snapshot_preparation);
    cancel!(PredictionServiceClient, cancel_prediction_run);
    cancel!(TrainingServiceClient, cancel_training_run);
    cancel!(TrainingServiceClient, cancel_training_study);

    /// Return the server's disposition, including an already terminal or too-late attempt.
    pub async fn cancel_snapshot_build(&self, resource: &Resource) -> Result<CancelBuildResponse> {
        let reply = unary!(
            self,
            CatalogServiceClient,
            cancel_snapshot_build,
            self.cancel_request(resource)?
        )?;
        self.check_result(resource, &reply.resource)?;
        Ok(reply)
    }

    update!(
        CatalogServiceClient,
        update_ballista_cluster,
        BallistaClusterSpec
    );
    update!(CatalogServiceClient, update_graph, GraphSpec);
    update!(
        CatalogServiceClient,
        update_prediction_query,
        PredictionQuerySpec
    );
    update!(
        CatalogServiceClient,
        update_prokrust_policy,
        ProkrustPolicySpec
    );
    update!(CatalogServiceClient, update_table, TableSpec);
    update!(
        PredictionServiceClient,
        update_inference_endpoint,
        InferenceEndpointSpec
    );

    /// Set a single-line title or pass an explicit empty string to remove it.
    /// The required argument preserves the distinction between clearing and omitting a title.
    pub async fn set_resource_title(
        &self,
        kind: ResourceKind,
        resource: &Resource,
        title: &str,
    ) -> Result<Resource> {
        self.check_write(resource)?;
        if matches!(
            kind,
            ResourceKind::ArtifactStore
                | ResourceKind::BallistaCluster
                | ResourceKind::ProkrustPolicy
                | ResourceKind::SnapshotBuild
                | ResourceKind::SnapshotPreparation
        ) {
            return Err(Error::Invalid("this kind does not support titles"));
        }
        let title = title.trim();
        if title.chars().count() > 120
            || title.contains(char::is_control)
            || title.contains(['\u{2028}', '\u{2029}'])
        {
            return Err(Error::Invalid(
                "use a single-line title of at most 120 characters",
            ));
        }
        let updated = unary!(
            self,
            CatalogServiceClient,
            set_resource_title,
            SetResourceTitleRequest {
                namespace: self.namespace.clone(),
                kind: kind.as_str().into(),
                name: resource.name.clone(),
                uid: resource.uid.clone(),
                resource_version: resource.resource_version.clone(),
                title: Some(title.into()),
                ..Default::default()
            }
        )?;
        self.check_result(resource, &updated)?;
        Ok(updated)
    }
}

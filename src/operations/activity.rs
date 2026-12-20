//! Activity inventories, paged dependency graphs and workflow execution.

use super::page;
use crate::{
    Client, Error, ResourceKind, Result, v1alpha1::rpc::CatalogServiceClient, v1alpha1::*,
};

fn validate_page(size: i32, token: &str) -> Result<()> {
    if !(0..=200).contains(&size) || token.len() > 2048 {
        return Err(Error::Invalid(
            "activity page size must be 0..=200 and cursor at most 2048 bytes",
        ));
    }
    Ok(())
}

fn supported(kind: &str) -> bool {
    matches!(
        kind,
        "SnapshotPreparation"
            | "TableSnapshot"
            | "GraphSnapshot"
            | "SnapshotBuild"
            | "TrainingStudy"
            | "TrainingRun"
            | "PredictionRun"
            | "InferenceEndpoint"
            | "Model"
            | "Graph"
            | "Table"
            | "PredictionQuery"
    )
}

impl Client {
    fn check_activity_ref(&self, reference: &ActivityReference, workflow: bool) -> Result<()> {
        if reference.namespace != self.namespace
            || reference.name.trim().is_empty()
            || reference.uid.trim().is_empty()
        {
            return Err(Error::Identity);
        }
        if (workflow && reference.kind != "Workflow") || (!workflow && !supported(&reference.kind))
        {
            return Err(Error::Invalid("unsupported activity reference kind"));
        }
        Ok(())
    }

    fn check_nodes(&self, nodes: &[ActivityNode], root: Option<&ActivityReference>) -> Result<()> {
        for node in nodes {
            // A planned dependency or unavailable resource can be missing an identity.
            if let Some(r) = node.resource_ref.as_option()
                && (r.namespace != self.namespace
                    || r.name.trim().is_empty()
                    || r.kind.trim().is_empty()
                    || (r.uid.trim().is_empty() && node.unavailable_reason.is_empty())
                    || root.is_some_and(|expected| {
                        r.kind == expected.kind && r.name == expected.name && r.uid != expected.uid
                    }))
            {
                return Err(Error::Identity);
            }
            if node
                .blocking_refs
                .iter()
                .any(|r| r.namespace != self.namespace)
            {
                return Err(Error::Identity);
            }
        }
        Ok(())
    }

    /// List activity roots and their inventory revision. Empty filters include all
    /// kinds and display states. Keep the filters unchanged across pages.
    pub async fn list_activities(
        &self,
        kinds: &[ResourceKind],
        states: &[&str],
        size: i32,
        token: &str,
    ) -> Result<ListActivitiesResponse> {
        validate_page(size, token)?;
        if kinds.iter().any(|kind| !supported(kind.as_str())) {
            return Err(Error::Invalid("unsupported activity kind"));
        }
        let result = page(
            unary!(
                self,
                CatalogServiceClient,
                list_activities,
                ListActivitiesRequest {
                    namespace: self.namespace.clone(),
                    kinds: kinds.iter().map(|k| k.as_str().to_owned()).collect(),
                    states: states.iter().map(|s| s.to_string()).collect(),
                    page_size: size,
                    page_token: token.into(),
                    ..Default::default()
                }
            ),
            token,
            |p| &p.next_page_token,
        )?;
        self.check_nodes(&result.roots, None)?;
        Ok(result)
    }

    /// Read the graph for a listed root. A page may contain only dependencies.
    pub async fn get_activity(
        &self,
        root: &ActivityReference,
        size: i32,
        token: &str,
    ) -> Result<GetActivityResponse> {
        self.check_activity_ref(root, false)?;
        validate_page(size, token)?;
        let result = page(
            unary!(
                self,
                CatalogServiceClient,
                get_activity,
                GetActivityRequest {
                    root_ref: root.clone().into(),
                    page_size: size,
                    page_token: token.into(),
                    ..Default::default()
                }
            ),
            token,
            |p| &p.next_page_token,
        )?;
        self.check_nodes(&result.nodes, Some(root))?;
        Ok(result)
    }

    /// Read execution for a build, training run or prediction run. Use the
    /// workflow reference returned on the first page for subsequent pages.
    pub async fn get_activity_execution(
        &self,
        owner: &ActivityReference,
        workflow: Option<&ActivityReference>,
        size: i32,
        token: &str,
    ) -> Result<GetActivityExecutionResponse> {
        self.check_activity_ref(owner, false)?;
        validate_page(size, token)?;
        if !matches!(
            owner.kind.as_str(),
            "SnapshotBuild" | "TrainingRun" | "PredictionRun"
        ) {
            return Err(Error::Invalid("execution requires a snapshot build or run"));
        }
        if let Some(reference) = workflow {
            self.check_activity_ref(reference, true)?;
        } else if !token.is_empty() {
            return Err(Error::Invalid(
                "use the previous workflow reference for continuation",
            ));
        }
        let result = page(
            unary!(
                self,
                CatalogServiceClient,
                get_activity_execution,
                GetActivityExecutionRequest {
                    owner_ref: owner.clone().into(),
                    workflow_ref: workflow.cloned().into(),
                    page_size: size,
                    page_token: token.into(),
                    ..Default::default()
                }
            ),
            token,
            |p| &p.next_page_token,
        )?;
        if let Some(actual) = result.workflow_ref.as_option() {
            self.check_activity_ref(actual, true)?;
            if workflow.is_some_and(|expected| expected != actual) {
                return Err(Error::Identity);
            }
        } else if result.unavailable_reason.is_empty()
            || !result.nodes.is_empty()
            || !result.next_page_token.is_empty()
        {
            return Err(Error::Identity);
        }
        self.check_nodes(&result.nodes, None)?;
        Ok(result)
    }
}

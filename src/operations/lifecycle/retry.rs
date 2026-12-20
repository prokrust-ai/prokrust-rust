use std::collections::{BTreeMap, HashSet};

use crate::models::RetryResources;
use buffa_types::Struct;

use super::{ResourceKind, json_struct};
use crate::{Client, Error, Result, v1alpha1::rpc::*, v1alpha1::*};

/// A preparation command built from one observed preparation. Reuse the same
/// command, including its sequence and selected builds, on an explicit replay.
pub struct PreparationRetry {
    request: RetrySnapshotPreparationRequest,
}

impl PreparationRetry {
    /// The request, including the exact build references selected for retry.
    pub fn request(&self) -> &RetrySnapshotPreparationRequest {
        &self.request
    }
}

fn text<'a>(object: &'a Struct, key: &str) -> Option<&'a str> {
    object.get(key)?.as_str().filter(|s| !s.trim().is_empty())
}

fn number(value: &buffa_types::Value) -> Result<u64> {
    value
        .as_number()
        .filter(|n| (0.0..=9_007_199_254_740_991.0).contains(n) && n.fract() == 0.0)
        .map(|n| n as u64)
        .ok_or(Error::Invalid(
            "expected a nonnegative exact integer in preparation status",
        ))
}

fn failed_build(status: &Struct, alias: &str) -> Result<BuildAttemptReference> {
    let step = if alias == "$graph" {
        status.get("graphSnapshot")
    } else {
        status
            .get("tables")
            .and_then(|v| v.as_struct())
            .and_then(|tables| tables.get(alias))
    }
    .and_then(|v| v.as_struct())
    .ok_or(Error::Invalid("unknown preparation step"))?;
    if text(step, "phase") != Some("Failed")
        || step
            .get("reused")
            .is_some_and(|v| v.as_bool() != Some(false))
    {
        return Err(Error::Invalid("retry requires a failed, non-reused step"));
    }
    let build = step
        .get("lastBuildRef")
        .and_then(|v| v.as_struct())
        .ok_or(Error::Invalid("missing failed build identity"))?;
    let ordinal = number(
        build
            .get("ordinal")
            .ok_or(Error::Invalid("missing build ordinal"))?,
    )?;
    if !(1..=u32::MAX as u64).contains(&ordinal) {
        return Err(Error::Invalid("invalid build ordinal"));
    }
    Ok(BuildAttemptReference {
        name: text(build, "name").ok_or(Error::Identity)?.into(),
        uid: text(build, "uid").ok_or(Error::Identity)?.into(),
        ordinal: ordinal as u32,
        ..Default::default()
    })
}

impl Client {
    /// Retry a TableSnapshot or GraphSnapshot. The RPC identifies the snapshot
    /// by UID and request ID and returns a separate SnapshotBuild.
    pub async fn retry_snapshot(
        &self,
        kind: ResourceKind,
        snapshot: &Resource,
        request_id: &str,
        resources: Option<RetryResources>,
        placement_template: Option<&str>,
    ) -> Result<Resource> {
        self.check_active(snapshot, &snapshot.name)?;
        if !matches!(
            kind,
            ResourceKind::TableSnapshot | ResourceKind::GraphSnapshot
        ) {
            return Err(Error::Invalid("retry a table or graph snapshot"));
        }
        if !(8..=64).contains(&request_id.len())
            || !request_id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(Error::Invalid(
                "use 8 to 64 lowercase letters, digits or hyphens for the request ID",
            ));
        }
        if placement_template.is_some_and(|s| s.trim().is_empty()) {
            return Err(Error::Invalid("empty placement template name"));
        }
        let build = unary!(
            self,
            CatalogServiceClient,
            retry_snapshot,
            RetrySnapshotRequest {
                namespace: self.namespace.clone(),
                kind: kind.as_str().into(),
                name: snapshot.name.clone(),
                uid: snapshot.uid.clone(),
                request_id: request_id.into(),
                resources: resources.map(json_struct).transpose()?.into(),
                placement_template_ref: placement_template
                    .map(|name| PlacementTemplateReference {
                        name: name.into(),
                        ..Default::default()
                    })
                    .into(),
                ..Default::default()
            }
        )?;
        self.check_active(&build, &build.name)?;
        let request = build
            .spec
            .get("request")
            .and_then(|v| v.as_struct())
            .ok_or(Error::Identity)?;
        let reference = request
            .get("snapshotRef")
            .and_then(|v| v.as_struct())
            .ok_or(Error::Identity)?;
        if text(request, "requestId") != Some(request_id)
            || text(reference, "kind") != Some(kind.as_str())
            || text(reference, "name") != Some(&snapshot.name)
            || text(reference, "uid") != Some(&snapshot.uid)
            || build.uid == snapshot.uid
        {
            return Err(Error::Identity);
        }
        Ok(build)
    }

    /// Freeze one retry intent from observed failed steps. Select table aliases
    /// or "$graph". Each optional resource override must address a selected step.
    /// Preparation is local and submits no work.
    pub fn preparation_retry(
        &self,
        preparation: &Resource,
        command_id: &str,
        steps: &[&str],
        overrides: BTreeMap<String, RetryResources>,
    ) -> Result<PreparationRetry> {
        self.check_write(preparation)?;
        if !(8..=64).contains(&command_id.len())
            || command_id.trim().is_empty()
            || !(1..=65).contains(&steps.len())
        {
            return Err(Error::Invalid(
                "use an 8 to 64 byte command ID and 1 to 65 failed steps",
            ));
        }
        let status = &preparation.status;
        let observed = status
            .get("observedCommandSequence")
            .map(number)
            .transpose()?
            .unwrap_or_default();
        if observed >= 9_007_199_254_740_991
            || matches!(text(status, "phase"), Some("Ready" | "Cancelled"))
        {
            return Err(Error::Invalid("preparation cannot accept another retry"));
        }
        let mut seen = HashSet::new();
        let mut request = RetrySnapshotPreparationRequest {
            namespace: self.namespace.clone(),
            name: preparation.name.clone(),
            uid: preparation.uid.clone(),
            resource_version: preparation.resource_version.clone(),
            command_id: command_id.into(),
            sequence: observed + 1,
            ..Default::default()
        };
        for alias in steps {
            let build = failed_build(status, alias)?;
            if !seen.insert(build.uid.clone()) {
                return Err(Error::Invalid("duplicate failed build"));
            }
            request.failed_build_refs.push(build);
        }
        for (alias, resources) in overrides {
            if !steps.contains(&alias.as_str()) {
                return Err(Error::Invalid(
                    "resource override targets an unselected step",
                ));
            }
            request
                .resource_overrides
                .insert(alias, json_struct(resources)?);
        }
        Ok(PreparationRetry { request })
    }

    /// Submit a previously prepared command once. The server checks cleanup
    /// and whether the selected build identities are still eligible.
    pub async fn retry_snapshot_preparation(&self, command: &PreparationRetry) -> Result<Resource> {
        let request = command.request();
        if self.namespace != request.namespace {
            return Err(Error::Identity);
        }
        let updated = unary!(
            self,
            CatalogServiceClient,
            retry_snapshot_preparation,
            request.clone()
        )?;
        self.check_identity(&updated, &request.name)?;
        if updated.uid != request.uid || updated.resource_version.trim().is_empty() {
            return Err(Error::Identity);
        }
        Ok(updated)
    }
}

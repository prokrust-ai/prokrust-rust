//! Read training history with the caller's current credentials. Diagnostic
//! cursors can remain unchanged when a poll has no new data.

use super::resources::model_run_uid;
use crate::{Client, Error, Result, v1alpha1::rpc::TrainingServiceClient, v1alpha1::*};

/// Scope a diagnostic request to an exact TrainingRun or Model resource.
#[derive(Clone, Copy)]
pub struct DiagnosticScope<'a> {
    resource: &'a Resource,
    kind: &'static str,
    attempt: Option<&'a str>,
}

impl<'a> DiagnosticScope<'a> {
    /// Start with a run summary and let the server select the current attempt.
    pub fn training_run(resource: &'a Resource) -> Self {
        Self {
            resource,
            kind: "TrainingRun",
            attempt: None,
        }
    }
    /// Read diagnostics retained by this model.
    pub fn model(resource: &'a Resource) -> Self {
        Self {
            resource,
            kind: "Model",
            attempt: None,
        }
    }
    /// Pin an attempt from the summary before reading series, events or exports.
    pub fn attempt(mut self, uid: &'a str) -> Self {
        self.attempt = Some(uid);
        self
    }

    fn check_response(self, uid: &str, attempt: &str) -> Result<()> {
        if self.resource.uid != uid || self.attempt.is_some_and(|expected| expected != attempt) {
            return Err(Error::Identity);
        }
        Ok(())
    }
}

/// A metric selection for one attempt. Use an epoch, step or elapsed axis.
/// Omit limits with Default::default(). An explicit zero bound is preserved.
#[derive(Default)]
pub struct MetricQuery<'a> {
    pub keys: &'a [&'a str],
    pub axis: &'a str,
    pub from: Option<u64>,
    pub to: Option<u64>,
    pub max_points: u32,
}

fn check_cursor(resync: bool, more: bool, previous: &str, next: &str) -> Result<()> {
    if !resync && more && (next.is_empty() || previous == next) {
        return Err(Error::StalledCursor);
    }
    Ok(())
}

fn valid_uid(uid: &str) -> bool {
    (1..=128).contains(&uid.len()) && uid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl Client {
    fn diagnostic_request(
        &self,
        scope: DiagnosticScope<'_>,
        require_attempt: bool,
    ) -> Result<TrainingDiagnosticScope> {
        self.check_active(scope.resource, &scope.resource.name)?;
        if !valid_uid(&scope.resource.uid)
            || scope.attempt.is_some_and(|v| !valid_uid(v))
            || (require_attempt && scope.attempt.is_none())
        {
            return Err(Error::Invalid(
                "use an exact resource UID and a selected diagnostic attempt",
            ));
        }
        Ok(TrainingDiagnosticScope {
            namespace: self.namespace.clone(),
            resource_kind: scope.kind.into(),
            name: scope.resource.name.clone(),
            uid: scope.resource.uid.clone(),
            attempt_uid: scope.attempt.unwrap_or_default().into(),
            ..Default::default()
        })
    }

    /// Read the selected attempt's state. A conditional read needs a summary
    /// for that same explicit attempt, including revision zero and its state token.
    pub async fn get_training_diagnostics_summary(
        &self,
        scope: DiagnosticScope<'_>,
        previous: Option<&TrainingDiagnosticsSummaryResponse>,
    ) -> Result<TrainingDiagnosticsSummaryResponse> {
        let request = self.diagnostic_request(scope, previous.is_some())?;
        let run_uid = if scope.kind == "Model" {
            model_run_uid(scope.resource)?
        } else {
            &scope.resource.uid
        };
        if let Some(saved) = previous {
            scope.check_response(&saved.resource_uid, &saved.attempt_uid)?;
            if saved.state_token.trim().is_empty() || saved.training_run_uid != run_uid {
                return Err(Error::Invalid("use the previous summary for this attempt"));
            }
        }
        let summary = unary!(
            self,
            TrainingServiceClient,
            get_training_diagnostics_summary,
            GetTrainingDiagnosticsSummaryRequest {
                scope: request.into(),
                if_revision: previous.map(|v| v.revision),
                if_state_token: previous.map(|v| v.state_token.clone()).unwrap_or_default(),
                ..Default::default()
            }
        )?;
        scope.check_response(&summary.resource_uid, &summary.attempt_uid)?;
        if summary.training_run_uid != run_uid
            || (!summary.attempt_uid.is_empty() && !valid_uid(&summary.attempt_uid))
        {
            return Err(Error::Identity);
        }
        if summary.not_modified
            && previous.is_none_or(|saved| {
                saved.revision != summary.revision || saved.state_token != summary.state_token
            })
        {
            return Err(Error::InvalidResponse("unexpected conditional summary"));
        }
        Ok(summary)
    }

    /// Read up to eight series. Use an empty cursor for the first page.
    /// Restart the same query from scratch when resync is true.
    pub async fn get_training_metric_series(
        &self,
        scope: DiagnosticScope<'_>,
        query: &MetricQuery<'_>,
        cursor: &str,
    ) -> Result<TrainingMetricSeriesResponse> {
        if !matches!(query.axis, "epoch" | "step" | "elapsed")
            || !(1..=8).contains(&query.keys.len())
            || query
                .keys
                .iter()
                .any(|key| key.trim().is_empty() || key.len() > 128)
            || matches!((query.from,query.to),(Some(a),Some(b)) if a>b)
            || (query.max_points != 0 && !(4..=2000).contains(&query.max_points))
        {
            return Err(Error::Invalid(
                "select 1 to 8 metrics, an axis, ordered bounds and 0 or 4 to 2000 points",
            ));
        }
        let page = unary!(
            self,
            TrainingServiceClient,
            get_training_metric_series,
            GetTrainingMetricSeriesRequest {
                scope: self.diagnostic_request(scope, true)?.into(),
                metric_keys: query.keys.iter().map(|key| key.to_string()).collect(),
                axis: query.axis.into(),
                from: query.from,
                to: query.to,
                max_points: query.max_points,
                cursor: cursor.into(),
                ..Default::default()
            }
        )?;
        scope.check_response(&page.resource_uid, &page.attempt_uid)?;
        check_cursor(page.resync, page.has_more, cursor, &page.cursor)?;
        Ok(page)
    }

    /// Read diagnostic events for a pinned attempt, preserving resync and the opaque cursor.
    /// An empty cursor selects the latest events. Limit zero uses the server default.
    pub async fn get_training_diagnostic_events(
        &self,
        scope: DiagnosticScope<'_>,
        limit: u32,
        cursor: &str,
    ) -> Result<TrainingDiagnosticEventsResponse> {
        if limit > 200 {
            return Err(Error::Invalid("event limit must be 0..=200"));
        }
        let page = unary!(
            self,
            TrainingServiceClient,
            get_training_diagnostic_events,
            GetTrainingDiagnosticEventsRequest {
                scope: self.diagnostic_request(scope, true)?.into(),
                limit,
                cursor: cursor.into(),
                ..Default::default()
            }
        )?;
        scope.check_response(&page.resource_uid, &page.attempt_uid)?;
        check_cursor(page.resync, page.has_more, cursor, &page.cursor)?;
        Ok(page)
    }

    /// Read one page of JSON Lines. Keep pages private until has_more is false,
    /// and discard the partial export if the service requests resynchronization.
    pub async fn export_training_diagnostics(
        &self,
        scope: DiagnosticScope<'_>,
        cursor: &str,
    ) -> Result<TrainingDiagnosticsExportResponse> {
        let page = unary!(
            self,
            TrainingServiceClient,
            export_training_diagnostics,
            ExportTrainingDiagnosticsRequest {
                scope: self.diagnostic_request(scope, true)?.into(),
                cursor: cursor.into(),
                ..Default::default()
            }
        )?;
        scope.check_response(&page.resource_uid, &page.attempt_uid)?;
        check_cursor(page.resync, page.has_more, cursor, &page.cursor)?;
        Ok(page)
    }
}

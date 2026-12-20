//! Read-only license projections. Scope is always explicit.

use super::page;
use crate::{Client, Error, ErrorCode, Result, v1alpha1::rpc::LicensingServiceClient, v1alpha1::*};

impl Client {
    fn license_namespace(&self, scope: LicenseReportScope) -> Result<&str> {
        match scope {
            LicenseReportScope::Namespace => Ok(&self.namespace),
            LicenseReportScope::Installation => Ok(""),
            _ => Err(Error::Invalid("select namespace or installation scope")),
        }
    }

    /// Read license status in this namespace or explicitly across the installation.
    pub async fn get_license_status(
        &self,
        scope: LicenseReportScope,
    ) -> Result<GetLicenseStatusResponse> {
        let namespace = self.license_namespace(scope)?;
        let response = unary!(
            self,
            LicensingServiceClient,
            get_license_status,
            GetLicenseStatusRequest {
                scope: scope.into(),
                namespace: namespace.into(),
                ..Default::default()
            }
        )?;
        if response.status.scope.as_known() != Some(scope)
            || response.status.namespace != namespace
            || response.status.snapshot_id.trim().is_empty()
        {
            return Err(Error::Identity);
        }
        Ok(response)
    }

    /// List workloads for a license report. Pass the status snapshot ID to
    /// pin that report, or an empty string to start from the current report.
    pub async fn list_license_workloads(
        &self,
        scope: LicenseReportScope,
        size: u32,
        token: &str,
        expected_snapshot_id: &str,
    ) -> Result<ListLicenseWorkloadsResponse> {
        let namespace = self.license_namespace(scope)?;
        if size > 500 || token.len() > 2048 || expected_snapshot_id.len() > 128 {
            return Err(Error::Invalid(
                "license workload size or cursor exceeds server bounds",
            ));
        }
        let result = unary!(
            self,
            LicensingServiceClient,
            list_license_workloads,
            ListLicenseWorkloadsRequest {
                scope: scope.into(),
                namespace: namespace.into(),
                page_size: size,
                page_token: token.into(),
                expected_snapshot_id: expected_snapshot_id.into(),
                ..Default::default()
            }
        )
        .map_err(|error| match error {
            Error::Rpc(e) if e.code == ErrorCode::Aborted => Error::RestartListing(e),
            other => other,
        });
        let response = page(result, token, |p| &p.next_page_token)?;
        if response.scope.as_known() != Some(scope)
            || response.namespace != namespace
            || response.snapshot_id.trim().is_empty()
            || (!expected_snapshot_id.is_empty() && response.snapshot_id != expected_snapshot_id)
            || response.workloads.iter().any(|w| {
                w.namespace.trim().is_empty()
                    || (!namespace.is_empty() && w.namespace != namespace)
                    || w.uid.trim().is_empty()
                    || w.name.trim().is_empty()
                    || w.kind.trim().is_empty()
            })
        {
            return Err(Error::Identity);
        }
        Ok(response)
    }

    /// Read the fixed installation activation object. Requires explicit
    /// Installation scope and separate administrator read permission.
    pub async fn get_license_activation(
        &self,
        scope: LicenseReportScope,
    ) -> Result<GetLicenseActivationResponse> {
        if scope != LicenseReportScope::Installation {
            return Err(Error::Invalid("activation requires installation scope"));
        }
        let result = unary!(
            self,
            LicensingServiceClient,
            get_license_activation,
            GetLicenseActivationRequest::default()
        )?;
        if result.uid.trim().is_empty() || result.resource_version.trim().is_empty() {
            return Err(Error::Identity);
        }
        Ok(result)
    }
}

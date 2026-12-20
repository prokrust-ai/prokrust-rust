//! Workspace-scoped connections, discovery and input definitions.

use std::time::Instant;

use serde_json::Value;

use super::WaitFor;
use crate::{Client, Error, ErrorCode, Result, v1alpha1::rpc::*, v1alpha1::*};

const SELECTOR_LIMIT: usize = 64 * 1024;

pub(super) fn connection_type(kind: &ConnectionType) -> Result<ConnectionType> {
    if kind.api_version.trim().is_empty() || kind.kind.trim().is_empty() {
        return Err(Error::Invalid(
            "connection API version and kind are required",
        ));
    }
    Ok(kind.clone())
}

// Keep the original bytes, including integers outside the Struct range.
// Validation against a particular provider's schema belongs to the server.
fn json_object(bytes: &[u8], limit: usize) -> Result<()> {
    if bytes.len() > limit
        || !matches!(serde_json::from_slice::<Value>(bytes), Ok(Value::Object(_)))
    {
        return Err(Error::Invalid(
            "expected a JSON object within the provider size limit",
        ));
    }
    Ok(())
}

fn selector(input: &SourceSelector) -> Result<SourceSelector> {
    if input.schema_version.trim().is_empty() {
        return Err(Error::Invalid("selector schema version is required"));
    }
    json_object(&input.config_json, SELECTOR_LIMIT)?;
    Ok(input.clone())
}

impl Client {
    /// Create one connection using an advertised type and a complete UTF-8 JSON spec.
    pub async fn create_source_connection(
        &self,
        kind: &ConnectionType,
        name: &str,
        spec_json: &[u8],
    ) -> Result<Resource> {
        let identity = self.get_request(name)?;
        json_object(spec_json, 256 * 1024)?;
        let resource = unary!(
            self,
            ProviderCatalogServiceClient,
            create_source_connection,
            CreateSourceConnectionRequest {
                namespace: identity.namespace,
                r#type: connection_type(kind)?.into(),
                name: identity.name,
                spec_json: spec_json.to_vec(),
                ..Default::default()
            }
        )?;
        self.check_active(&resource, name)?;
        Ok(resource)
    }

    /// Read the current connection of this exact registered type.
    pub async fn get_source_connection(
        &self,
        kind: &ConnectionType,
        name: &str,
    ) -> Result<Resource> {
        let identity = self.get_request(name)?;
        let resource = unary!(
            self,
            ProviderCatalogServiceClient,
            get_source_connection,
            GetSourceConnectionRequest {
                namespace: identity.namespace,
                r#type: connection_type(kind)?.into(),
                name: identity.name,
                ..Default::default()
            }
        )?;
        self.check_identity(&resource, name)?;
        Ok(resource)
    }

    /// List connections of one registered type. Pass the opaque continue_token unchanged.
    /// Zero requests the server default of 12 entries.
    pub async fn list_source_connections(
        &self,
        kind: &ConnectionType,
        size: u32,
        token: &str,
    ) -> Result<ListSourceConnectionsResponse> {
        if size > 12 || token.len() > 4096 {
            return Err(Error::Invalid(
                "connection list accepts up to 12 entries and a 4096-byte continuation",
            ));
        }
        let result = unary!(
            self,
            ProviderCatalogServiceClient,
            list_source_connections,
            ListSourceConnectionsRequest {
                namespace: self.namespace.clone(),
                r#type: connection_type(kind)?.into(),
                page_size: size,
                continue_token: token.into(),
                ..Default::default()
            }
        );
        let page = result.map_err(|error| match error {
            Error::Rpc(e) if e.code == ErrorCode::OutOfRange => Error::RestartListing(e),
            other => other,
        })?;
        if !token.is_empty() && page.continue_token == token {
            return Err(Error::StalledCursor);
        }
        for resource in &page.connections {
            self.check_identity(resource, &resource.name)?;
        }
        Ok(page)
    }

    /// Wait for the same connection to report RuntimeReady, ArtifactAccessReady and
    /// AcceptingNewScans at its current generation.
    pub async fn wait_source_connection(
        &self,
        kind: &ConnectionType,
        connection: &Resource,
        deadline: Instant,
    ) -> Result<Resource> {
        self.wait(connection, deadline, WaitFor::Connection, || {
            self.get_source_connection(kind, &connection.name)
        })
        .await
    }

    fn connection_ref(
        &self,
        kind: &ConnectionType,
        connection: &Resource,
    ) -> Result<SourceConnectionRef> {
        self.check_active(connection, &connection.name)?;
        Ok(SourceConnectionRef {
            r#type: connection_type(kind)?.into(),
            name: connection.name.clone(),
            uid: connection.uid.clone(),
            ..Default::default()
        })
    }

    /// Probe a connection by UID. The response_json bytes contain connector ProtoJSON.
    pub async fn probe_source_connection(
        &self,
        kind: &ConnectionType,
        connection: &Resource,
    ) -> Result<ConnectorDiscoveryResponse> {
        unary!(
            self,
            ProviderCatalogServiceClient,
            probe_source_connection,
            ProbeSourceConnectionRequest {
                namespace: self.namespace.clone(),
                connection: self.connection_ref(kind, connection)?.into(),
                ..Default::default()
            }
        )
    }

    /// Browse the root (None) or a parent selector on a pinned connection.
    /// Start with an empty byte slice. Zero requests 100 entries.
    pub async fn browse_connector_sources(
        &self,
        kind: &ConnectionType,
        connection: &Resource,
        parent: Option<&SourceSelector>,
        size: u32,
        token: &[u8],
    ) -> Result<ConnectorDiscoveryResponse> {
        if size > 1000 || token.len() > SELECTOR_LIMIT {
            return Err(Error::Invalid(
                "browse accepts up to 1000 entries and a 64 KiB cursor",
            ));
        }
        unary!(
            self,
            ProviderCatalogServiceClient,
            browse_connector_sources,
            BrowseConnectorSourcesRequest {
                namespace: self.namespace.clone(),
                connection: self.connection_ref(kind, connection)?.into(),
                parent: parent.map(selector).transpose()?.into(),
                page_size: size,
                page_token: token.to_vec(),
                ..Default::default()
            }
        )
    }

    /// Inspect one provider-specific selector on the exact connection instance.
    pub async fn inspect_connector_source(
        &self,
        kind: &ConnectionType,
        connection: &Resource,
        source: &SourceSelector,
    ) -> Result<ConnectorDiscoveryResponse> {
        unary!(
            self,
            ProviderCatalogServiceClient,
            inspect_connector_source,
            InspectConnectorSourceRequest {
                namespace: self.namespace.clone(),
                connection: self.connection_ref(kind, connection)?.into(),
                selector: selector(source)?.into(),
                ..Default::default()
            }
        )
    }

    /// Create a table with a registered connection reference and versioned selector in its spec.
    pub async fn create_table(&self, name: &str, spec: Value) -> Result<Resource> {
        let resource = unary!(
            self,
            CatalogServiceClient,
            create_table,
            self.create_request(name, spec)?
        )?;
        self.check_active(&resource, name)?;
        Ok(resource)
    }

    /// Wait for this table to become Ready at its current generation.
    pub async fn wait_table(&self, table: &Resource, deadline: Instant) -> Result<Resource> {
        self.wait(table, deadline, WaitFor::Ready, || {
            self.get_table(&table.name)
        })
        .await
    }

    /// Create a graph from table references and relations.
    pub async fn create_graph(&self, name: &str, spec: Value) -> Result<Resource> {
        let resource = unary!(
            self,
            CatalogServiceClient,
            create_graph,
            self.create_request(name, spec)?
        )?;
        self.check_active(&resource, name)?;
        Ok(resource)
    }

    /// Read the current graph by name.
    pub async fn get_graph(&self, name: &str) -> Result<Resource> {
        let resource = unary!(
            self,
            CatalogServiceClient,
            get_graph,
            self.get_request(name)?
        )?;
        self.check_identity(&resource, name)?;
        Ok(resource)
    }

    /// Wait for this graph to become Ready at its current generation.
    pub async fn wait_graph(&self, graph: &Resource, deadline: Instant) -> Result<Resource> {
        self.wait(graph, deadline, WaitFor::Ready, || {
            self.get_graph(&graph.name)
        })
        .await
    }

    /// Create a prediction query against a graph.
    pub async fn create_prediction_query(&self, name: &str, spec: Value) -> Result<Resource> {
        let resource = unary!(
            self,
            CatalogServiceClient,
            create_prediction_query,
            self.create_request(name, spec)?
        )?;
        self.check_active(&resource, name)?;
        Ok(resource)
    }

    /// Wait for this prediction query to become Ready at its current generation.
    pub async fn wait_prediction_query(
        &self,
        query: &Resource,
        deadline: Instant,
    ) -> Result<Resource> {
        self.wait(query, deadline, WaitFor::Ready, || {
            self.get_prediction_query(&query.name)
        })
        .await
    }

    /// Preview dependencies and placement without submitting work. This advisory
    /// result has no persisted UID and cannot be passed to a wait.
    pub async fn preview_snapshot_preparation(&self, name: &str, spec: Value) -> Result<Resource> {
        let preview = unary!(
            self,
            CatalogServiceClient,
            preview_snapshot_preparation,
            self.create_request(name, spec)?
        )?;
        self.check_name(&preview, name)?;
        Ok(preview)
    }

    /// Submit a snapshot preparation once. Pass its returned identity to the wait.
    pub async fn create_snapshot_preparation(&self, name: &str, spec: Value) -> Result<Resource> {
        let resource = unary!(
            self,
            CatalogServiceClient,
            create_snapshot_preparation,
            self.create_request(name, spec)?
        )?;
        self.check_active(&resource, name)?;
        Ok(resource)
    }

    /// Wait for this preparation to become Ready at its current generation.
    pub async fn wait_snapshot_preparation(
        &self,
        preparation: &Resource,
        deadline: Instant,
    ) -> Result<Resource> {
        self.wait(preparation, deadline, WaitFor::Ready, || {
            self.get_snapshot_preparation(&preparation.name)
        })
        .await
    }
}

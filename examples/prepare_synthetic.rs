//! Prepare the inputs for the Synthetic training example in a fresh workspace.
use std::{collections::BTreeMap, error::Error, time::Instant};

use prokrust::{Client, Resource, models::*};
use serde_json::Value;

fn quantities(cpu: &str, memory: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("cpu".into(), cpu.into()),
        ("memory".into(), memory.into()),
        ("ephemeral-storage".into(), memory.into()),
    ])
}

fn record(resource: &Resource) {
    println!("Created {} UID {}", resource.name, resource.uid);
}

pub async fn prepare(client: &Client, deadline: Instant) -> Result<(), Box<dyn Error>> {
    let spec = SyntheticConnectionSpec::new(42, 2, 64);
    let selector = Selector::from(SyntheticSelector::new(SyntheticDataset::Events));
    let catalog = client.list_connector_providers().await?;
    let provider = catalog
        .providers
        .iter()
        .find(|p| p.id == "prokrust.ai/synthetic" && p.enabled)
        .ok_or("enable the Synthetic provider in this workspace")?;
    let kind = provider
        .connections
        .iter()
        .filter_map(|form| form.r#type.as_option())
        .find(|kind| **kind == selector.connection_type())
        .ok_or("missing SyntheticConnection form")?;
    let version = &provider
        .selectors
        .iter()
        .find(|s| s.default_for_new && !s.schema_version.is_empty())
        .ok_or("missing default Synthetic selector")?
        .schema_version;

    if version != selector.schema_version() {
        return Err("the advertised Synthetic selector needs a different SDK version".into());
    }
    let connection = client
        .create_source_connection(kind, "fixture", spec)
        .await?;
    record(&connection);
    let connection = client
        .wait_source_connection(kind, &connection, deadline)
        .await?;

    // Only invoke discovery operations advertised by this installation.
    let supports = |capability: &str| provider.capabilities.iter().any(|c| c == capability);
    if supports("probe") {
        let probe = client.probe_source_connection(kind, &connection).await?;
        if serde_json::from_slice::<Value>(&probe.response_json)?["usable"] != true {
            return Err("Synthetic connection is unusable".into());
        }
    }
    if supports("browse") {
        let page = client
            .browse_connector_sources(kind, &connection, None, 0, &[])
            .await?;
        let entries: Value = serde_json::from_slice(&page.response_json)?;
        println!(
            "Root entries: {}",
            entries["entries"].as_array().map_or(0, Vec::len)
        );
    }
    if supports("inspect") {
        let source = client
            .inspect_connector_source(kind, &connection, &selector)
            .await?;
        let info: Value = serde_json::from_slice(&source.response_json)?;
        println!("Estimated rows: {}", info["metadata"]["estimatedRows"]);
    }

    let source = TableSource::new(&connection.name, selector);
    let value = TableColumn::new(
        "reading",
        PhysicalType::Float64,
        SemanticType::Numerical,
        false,
    );
    let day = TableColumn::new("day", PhysicalType::Utf8, SemanticType::Categorical, true);
    for (name, column, input) in [("events", value, "value"), ("reference", day, "event_time")] {
        let id = TableColumn::new("event_id", PhysicalType::Utf8, SemanticType::Id, false);
        let mapping = IngestionColumn::new(
            &column.name,
            IngestionSource {
                name: Some(input.into()),
                ..Default::default()
            },
        );
        let mut spec = TableSpec::new(
            source.clone(),
            vec![id, column],
            "event_id",
            FeatureTimePolicy::Static,
        );
        spec.ingestion = Some(TableIngestion {
            columns: Some(vec![mapping]),
            ..Default::default()
        });
        let table = client.create_table(name, spec).await?;
        record(&table);
        client.wait_table(&table, deadline).await?;
    }

    let aliases = ["events", "reference"];
    let tables = aliases
        .into_iter()
        .map(|name| (name.into(), GraphTable::new(NameRef::new(name))))
        .collect();
    let relation = GraphRelation::new(
        "events-reference",
        RelationEnd::new("events", "event_id"),
        RelationEnd::new("reference", "event_id"),
        MissingDestination::Error,
    );
    let graph = client
        .create_graph("event-graph", GraphSpec::new(tables, vec![relation]))
        .await?;
    record(&graph);
    client.wait_graph(&graph, deadline).await?;
    let query = PredictionQuerySpec::new(
        NameRef::new(&graph.name),
        "PREDICT events.reading FOR EACH events.event_id",
    );
    let query = client
        .create_prediction_query("predict-reading", query)
        .await?;
    record(&query);
    client.wait_prediction_query(&query, deadline).await?;

    let resources = ResourceRequirements {
        requests: quantities("250m", "512Mi"),
        limits: Some(quantities("1", "2Gi")),
    };
    let table = PreparationTable {
        snapshot_template: Some(SnapshotTemplate::default()),
        ..Default::default()
    };
    let mut intent = SnapshotPreparationSpec::new(
        SnapshotCoverage::new("2026-02-01T00:00:00Z"),
        SnapshotPreparationGraphRef::new(&graph.name),
        aliases
            .into_iter()
            .map(|name| (name.into(), table.clone()))
            .collect(),
    );
    intent.execution = Some(PreparationExecution {
        max_concurrent_table_builds: Some(1),
        table_resources: Some(resources.clone()),
        graph_resources: Some(resources),
        ..Default::default()
    });
    let preview = client
        .preview_snapshot_preparation("event-data", intent.clone())
        .await?;
    if let Some(advice) = preview
        .status
        .get("aliasValidation")
        .and_then(|v| v.as_str())
    {
        println!("Preview: {advice}");
    }
    let preparation = client
        .create_snapshot_preparation("event-data", intent)
        .await?;
    record(&preparation);
    client
        .wait_snapshot_preparation(&preparation, deadline)
        .await?;
    println!("event-data is ready for training.");
    Ok(())
}

#[cfg(not(test))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    use prokrust::TokenSource;
    use std::{env, time::Duration};

    let client = Client::new(
        &env::var("PROKRUST_URL")?,
        &env::var("PROKRUST_NAMESPACE")?,
        TokenSource::file(env::var("PROKRUST_TOKEN_FILE")?),
    )?;
    prepare(&client, Instant::now() + Duration::from_secs(1800)).await
}

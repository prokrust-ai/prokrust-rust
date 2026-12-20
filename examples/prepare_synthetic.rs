//! Prepare the inputs for the Synthetic training example in a fresh workspace.
use std::{error::Error, time::Instant};

use prokrust::{Client, Resource, SourceSelector};
use serde_json::{Value, json};

fn record(resource: &Resource) {
    println!("Created {} UID {}", resource.name, resource.uid);
}

pub async fn prepare(client: &Client, deadline: Instant) -> Result<(), Box<dyn Error>> {
    let specs: Value = serde_json::from_str(include_str!("synthetic.json"))?;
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
        .find(|kind| kind.kind == "SyntheticConnection")
        .ok_or("missing SyntheticConnection form")?;
    let version = &provider
        .selectors
        .iter()
        .find(|s| s.default_for_new && !s.schema_version.is_empty())
        .ok_or("missing default Synthetic selector")?
        .schema_version;

    let connection = client
        .create_source_connection(kind, "fixture", &serde_json::to_vec(&specs["fixture"])?)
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
        let selector = SourceSelector {
            schema_version: version.clone(),
            config_json: serde_json::to_vec(&specs["events"]["source"]["selector"]["config"])?,
            ..Default::default()
        };
        let source = client
            .inspect_connector_source(kind, &connection, &selector)
            .await?;
        let info: Value = serde_json::from_slice(&source.response_json)?;
        println!("Estimated rows: {}", info["metadata"]["estimatedRows"]);
    }

    for name in ["events", "reference"] {
        let mut spec = specs[name].clone();
        // Table specs refer to a connection by type and name. Discovery uses its UID too.
        spec["source"]["connectionRef"] = json!({
            "apiVersion": kind.api_version, "kind": kind.kind, "name": connection.name
        });
        spec["source"]["selector"]["schemaVersion"] = json!(version);
        let table = client.create_table(name, spec).await?;
        record(&table);
        client.wait_table(&table, deadline).await?;
    }

    let graph = client
        .create_graph("event-graph", specs["event-graph"].clone())
        .await?;
    record(&graph);
    client.wait_graph(&graph, deadline).await?;
    let query = client
        .create_prediction_query("predict-reading", specs["predict-reading"].clone())
        .await?;
    record(&query);
    client.wait_prediction_query(&query, deadline).await?;

    let intent = &specs["event-data"];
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
        .create_snapshot_preparation("event-data", intent.clone())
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

//! Run against a disposable workspace with the Synthetic fixture prepared.
use std::{
    env,
    error::Error,
    time::{Duration, Instant},
};

use prokrust::{Client, TokenSource};
use serde_json::{Value, json};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = Client::new(
        &env::var("PROKRUST_URL")?,
        &env::var("PROKRUST_NAMESPACE")?,
        TokenSource::file(env::var("PROKRUST_TOKEN_FILE")?),
    )?;
    client.get_prediction_query("predict-reading").await?;
    let preparation = client.get_snapshot_preparation("event-data").await?;
    if preparation.status.get("phase").and_then(|v| v.as_str()) != Some("Ready")
        || preparation
            .status
            .get("observedGeneration")
            .and_then(|v| v.as_number())
            != Some(preparation.generation as f64)
    {
        return Err("event-data is not ready at its current generation".into());
    }

    let graph = json!({"kind":"SnapshotPreparation", "name":"event-data"});
    let resources = json!({
        "requests":{"cpu":"250m","memory":"512Mi","ephemeral-storage":"512Mi"},
        "limits":{"cpu":"500m","memory":"2Gi","ephemeral-storage":"2Gi"}
    });
    let training_spec = json!({
        "queryRef":{"name":"predict-reading"},
        "graphSnapshotSource":graph,
        "split":{"type":"HashRatio","train":0.7,"validation":0.15,"test":0.15},
        "model":{
            "family":"HeteroCountTimeV2","hiddenDimension":4,"layers":1,"fanout":[2],
            "temporalStrategy":"Last","validationMetric":"Mae","dropout":0,
            "learningRate":0.01,"batchSize":16,"maxEpochs":2,"earlyStoppingPatience":1
        },
        "seed":"42","evaluationMode":"Full","cpuWorkers":1,"resources":resources
    });
    let deadline = || Instant::now() + Duration::from_secs(1800);
    let run = client
        .create_training_run("event-model", training_spec)
        .await?;
    println!("TrainingRun {} UID {}", run.name, run.uid);
    let trained = client.wait_training_run(&run, deadline()).await?;
    let report = client.get_training_run_report(&trained).await?;
    let _: Value = report.parse_report()?;
    println!("Verified report {}", report.report_digest);

    let prediction_spec = json!({
        "modelSource":{"kind":"TrainingRun","name":trained.name},
        "graphSnapshotSource":graph,
        "population":"AllEligible",
        "output":{"format":"Parquet","partitionCount":1},
        "resources":resources
    });
    let run = client
        .create_prediction_run("event-scores", prediction_spec)
        .await?;
    println!("PredictionRun {} UID {}", run.name, run.uid);
    let scored = client.wait_prediction_run(&run, deadline()).await?;
    let files = client.list_prediction_run_files(&scored, 0, 100).await?;
    let first = files.files.first().ok_or("no prediction files")?;
    let preview = client
        .preview_prediction_run(&scored, &files.manifest_digest, first.index, 0, 5)
        .await?;
    let columns: Vec<_> = preview
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    if preview.total_rows != 128
        || preview.rows.len() != 5
        || !columns.contains(&"entity_key")
        || !columns.contains(&"prediction")
    {
        return Err("unexpected Synthetic preview".into());
    }
    println!(
        "Previewed {} of {} rows in {columns:?}",
        preview.rows.len(),
        preview.total_rows
    );
    Ok(())
}

//! Run against a disposable workspace with the Synthetic fixture prepared.
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    time::{Duration, Instant},
};

use prokrust::{Client, TokenSource, models::*};
use serde_json::Value;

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

    let graph = GraphSnapshotSource::new(GraphSnapshotKind::SnapshotPreparation, &preparation.name);
    let resources = ResourceRequirements {
        requests: BTreeMap::from([
            ("cpu".into(), "250m".into()),
            ("memory".into(), "512Mi".into()),
            ("ephemeral-storage".into(), "512Mi".into()),
        ]),
        limits: Some(BTreeMap::from([
            ("cpu".into(), "500m".into()),
            ("memory".into(), "2Gi".into()),
            ("ephemeral-storage".into(), "2Gi".into()),
        ])),
    };
    let model = TrainingModel {
        batch_size: 16,
        dropout: 0.0,
        early_stopping_patience: 1,
        family: Some(ModelFamily::HeteroCountTimeV2),
        fanout: vec![2],
        hidden_dimension: 4,
        layers: 1,
        learning_rate: 0.01,
        max_epochs: 2,
        temporal_strategy: TemporalStrategy::Last,
        validation_metric: Some(ValidationMetric::Mae),
        early_stopping_min_delta: None,
        fanout_by_edge: None,
        link_training: None,
        relation_visibility: None,
        report_ranking_metrics: None,
        validation_interval_steps: None,
    };
    let mut training_spec = TrainingRunSpec::new(
        NameRef::new("predict-reading"),
        graph.clone(),
        model,
        TrainingSplit::new(SplitType::HashRatio, 0.7, 0.15, 0.15),
        "42",
        resources.clone(),
    );
    training_spec.evaluation_mode = Some(EvaluationMode::Full);
    training_spec.cpu_workers = Some(1);
    let deadline = || Instant::now() + Duration::from_secs(1800);
    let run = client
        .create_training_run("event-model", training_spec)
        .await?;
    println!("TrainingRun {} UID {}", run.name, run.uid);
    let trained = client.wait_training_run(&run, deadline()).await?;
    let report = client.get_training_run_report(&trained).await?;
    let _: Value = report.parse_report()?;
    println!("Verified report {}", report.report_digest);

    let mut prediction_spec = PredictionRunSpec::new(
        ModelSource::new(ModelSourceKind::TrainingRun, &trained.name),
        graph,
        PredictionOutput::new(PredictionFormat::Parquet, 1),
        resources,
    );
    prediction_spec.population = Some(PredictionPopulation::AllEligible);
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

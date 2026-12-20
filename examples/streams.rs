//! Observe an existing PredictionRun by the name and UID recorded at creation.
use std::{
    env,
    error::Error,
    time::{Duration, Instant},
};

use futures_util::TryStreamExt;
use prokrust::{Client, Resource, TokenSource};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [operation, name, uid] = args.as_slice() else {
        return Err("expected watch|logs|download NAME UID".into());
    };
    let run = Resource {
        namespace: env::var("PROKRUST_NAMESPACE")?,
        name: name.clone(),
        uid: uid.clone(),
        ..Default::default()
    };
    let client = Client::new(
        &env::var("PROKRUST_URL")?,
        &run.namespace,
        TokenSource::file(env::var("PROKRUST_TOKEN_FILE")?),
    )?;
    let deadline = Instant::now() + Duration::from_secs(16 * 60);
    match operation.as_str() {
        "watch" => {
            let mut events = client.watch_prediction_run(&run, deadline);
            while let Some(event) = events.try_next().await? {
                let phase = event.resource.status.get("phase").and_then(|v| v.as_str());
                println!(
                    "{:?} {} {:?}",
                    event.r#type, event.resource.resource_version, phase
                );
            }
        }
        "logs" => {
            let page = client.list_prediction_run_log_targets(&run).await?;
            let target = page.targets.first().ok_or("no remaining log targets")?;
            let mut lines = client.stream_prediction_run_logs(&run, target, 20, false, deadline);
            while let Some(line) = lines.try_next().await? {
                println!("{}/{} {}", line.pod_name, line.container, line.line);
            }
        }
        "download" => {
            let page = client.list_prediction_run_files(&run, 0, 1).await?;
            let file = page.files.first().ok_or("no published files")?;
            let bytes = client
                .download_prediction_run_file(&run, &page.manifest_digest, file, deadline)
                .await?;
            println!(
                "Verified {} bytes for file {} ({})",
                bytes.len(),
                file.index,
                file.digest
            );
        }
        _ => return Err("expected watch, logs or download".into()),
    }
    Ok(())
}

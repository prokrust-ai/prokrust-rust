//! Read one run's diagnostic summary and count recent events without printing their contents.
use std::{env, error::Error};

use prokrust::{Client, DiagnosticScope, TokenSource};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [name, uid] = args.as_slice() else {
        return Err("expected TRAINING_RUN_NAME TRAINING_RUN_UID".into());
    };
    let client = Client::new(
        &env::var("PROKRUST_URL")?,
        &env::var("PROKRUST_NAMESPACE")?,
        TokenSource::file(env::var("PROKRUST_TOKEN_FILE")?),
    )?;
    let run = client.get_training_run(name).await?;
    if run.uid != *uid {
        return Err("the training run no longer has the expected UID".into());
    }
    let scope = DiagnosticScope::training_run(&run);
    let summary = client.get_training_diagnostics_summary(scope, None).await?;
    println!(
        "Availability = {}, revision = {}",
        summary.availability, summary.revision
    );
    if summary.attempt_uid.is_empty()
        || !matches!(summary.availability.as_str(), "Live" | "Sealed" | "Partial")
    {
        return Ok(());
    }
    let attempt = scope.attempt(&summary.attempt_uid);
    let page = client
        .get_training_diagnostic_events(attempt, 10, "")
        .await?;
    if page.resync {
        return Err("diagnostics changed, start again with a fresh summary".into());
    }
    println!("Recent events = {}", page.events.len());
    Ok(())
}

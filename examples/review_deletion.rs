//! Read-only deletion review. No operation in this example submits a deletion.
use std::{env, error::Error};

use prokrust::{Client, Resource, ResourceKind, TokenSource, v1alpha1::ResourceReference};

fn print_refs(label: &str, references: &[ResourceReference]) {
    for item in references {
        println!("{label} {}/{} UID {}", item.kind, item.name, item.uid);
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [kind, name, uid] = args.as_slice() else {
        return Err("expected query|study NAME UID".into());
    };
    let kind = match kind.as_str() {
        "query" => ResourceKind::PredictionQuery,
        "study" => ResourceKind::TrainingStudy,
        _ => return Err("expected query or study".into()),
    };
    // A prior read supplies the UID. Review fetches the current resource version.
    let target = Resource {
        namespace: env::var("PROKRUST_NAMESPACE")?,
        name: name.clone(),
        uid: uid.clone(),
        ..Default::default()
    };
    let client = Client::new(
        &env::var("PROKRUST_URL")?,
        &target.namespace,
        TokenSource::file(env::var("PROKRUST_TOKEN_FILE")?),
    )?;
    let review = client.review_deletion(kind, &target).await?;
    let details = review.details();
    println!(
        "{} {} UID {} version {}",
        kind.as_str(),
        name,
        uid,
        review.resource().resource_version
    );
    println!(
        "Ordinary delete allowed = {}, permissions known = {}, managed = {}",
        details.allowed, details.permissions_known, details.managed
    );
    println!("{}\n{}", details.reason, details.retention_notice);
    print_refs("Dependant", &details.dependants);
    if let Some(query) = details.query_cascade.as_option() {
        println!(
            "Query cascade allowed = {}, permissions known = {}, active = {}",
            query.allowed, query.permissions_known, query.active_count
        );
        println!("{}", query.reason);
        print_refs("Blocker", &query.blockers);
        print_refs("Reviewed target", &query.children);
    }
    if let Some(study) = details.study_children.as_option() {
        println!(
            "Child deletion allowed = {}, permissions known = {}, active = {}",
            study.allowed, study.permissions_known, study.active_count
        );
        println!("{}", study.reason);
        print_refs("Reviewed target", &study.children);
    }
    Ok(())
}

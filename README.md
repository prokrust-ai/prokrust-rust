# Prokrust for Rust

Use this asynchronous client to prepare training inputs in a Prokrust workspace,
submit training and prediction runs, wait for results and preview predictions. The SDK uses
Connect JSON over HTTPS and requires a Kubernetes ServiceAccount (KSA) token.

## Read a workspace

With Rust 1.97 or later, add [prokrust from crates.io](https://crates.io/crates/prokrust)
and enable the Tokio runtime. Version `0.4.0` supports all 121 control
operations and includes typed resource specs and connector selectors.

```toml
[dependencies]
prokrust = "=0.4.0"
tokio = { version = "1", features = ["macros", "rt"] }
```

Configure `PROKRUST_URL` with an HTTPS origin such as
`https://prokrust.example.org`, `PROKRUST_NAMESPACE` with the workspace name
and `PROKRUST_TOKEN_FILE` with a projected KSA token file path.

```rust
use prokrust::{Client, TokenSource};
use std::env;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new(
        &env::var("PROKRUST_URL")?,
        &env::var("PROKRUST_NAMESPACE")?,
        TokenSource::file(env::var("PROKRUST_TOKEN_FILE")?),
    )?;
    let mut token = String::new();
    loop {
        let page = client.list_tables(25, &token).await?;
        for table in page.resources {
            println!("{} {}", table.name, table.uid);
        }
        token = page.next_page_token;
        if token.is_empty() { break; }
    }
    Ok(())
}
```

The token must work for the target Kubernetes API server. Grant the
ServiceAccount only the workspace permissions it needs. The client checks
the file before every request, including pages and polls. An application
can instead supply `TokenSource::callback` with an async function returning
`Some(token)` or `None` if unavailable. Use KSA tokens only.
Missing or invalid input fails locally. The client never follows redirects,
stores cookies, reads kubeconfig or opens a login flow. Use
`Client::with_roots` and a `rustls::RootCertStore` for a private root CA.

## Author typed resources

**Upgrading from 0.3.0** requires updating exhaustive matches on
`ConnectionSpec` and `Selector`. Both enums add `Adls`, `Databricks`,
`GitHub`, `Postgres`, `Redshift` and `Snowflake`. Handle each new variant
or add a fallback for unsupported providers. When decoding connector JSON,
omit optional non-nullable fields instead of setting them to `null`.

**Upgrading from 0.2.0** requires changing authoring calls. Replace raw
JSON specs and connector bytes with types from `prokrust::models`. Use
`RetryResources` for resource overrides and `Selector` for discovery.

Each create, preview and full replacement accepts its matching
`prokrust::models` spec. Constructors take required fields. Set optional
fields to `Some(value)` to send them, including explicit zero or false.
`None` omits a field so the service can apply defaults.

```rust
use prokrust::models::{NameRef, PredictionQuerySpec};

let spec = PredictionQuerySpec::new(
    NameRef::new("event-graph"),
    "PREDICT events.reading FOR EACH events.event_id",
);
spec.validate()?;
let query = client.create_prediction_query("predict-reading", spec).await?;
let saved = PredictionQuerySpec::from_resource(&query)?;
assert_eq!(saved.graph_ref.name, "event-graph");
```

Models support Serde and use the Kubernetes field names and enum spellings
on the wire. Each call validates the model locally before sending a request.
The SDK checks required shapes, field bounds, patterns and connector schema
conditions. Kubernetes CEL rules, workspace policy, permissions and
cross-resource constraints are enforced by the service.

Use `TrainingRunSpec::from_resource(&run)`, `ModelSpec::from_resource(&model)`
or the matching spec type to read back the full definition. The SDK rejects
unknown fields during typed decoding to prevent losing settings during an
update. If the server returns a newer schema, keep the original resource and
upgrade the client before editing. Status remains available on the original
`Resource`. The server creates Model resources.

## Prepare training inputs

Run the `cargo run --example` commands below from a checkout of
[the v0.4.0 source](https://github.com/prokrust-ai/prokrust-rust/tree/v0.4.0).
For the [Synthetic quickstart](examples/prepare_synthetic.rs), use an enrolled,
disposable workspace with Synthetic enabled, compute, artifact storage and
KSA permission to discover providers, create inputs and read their status.
The connector runtime also needs access to the workspace artifact store.
Use fresh names and set the three environment variables above.

```sh
cargo run --locked --example prepare_synthetic
```

The example discovers the registered connection type and default selector,
creates `fixture`, waits for runtime and artifact access, then calls the
advertised probe, browse and inspect operations. It uses the Synthetic
`events` dataset for both tables, using a typed selector and column mappings.
It waits for `events`, `reference`, `event-graph` and `predict-reading`, then
previews and submits `event-data`. Preview is advisory and returns no UID.
Only the submitted preparation can become Ready. The example shares a
30-minute deadline across its waits and prints each created UID for recovery.
If interrupted, check those names and UIDs before resuming. Resources remain
in the workspace.

For other providers, check `list_connector_providers` for the connection
type and selector version. This example reads the public
[UCI Retail customers file](https://github.com/prokrust-ai/datasets/tree/e78434217f72860a6c3c2ba698de0693d5b42c9a/uci-retail/v1)
with GitHub v1.1.1. Enable the provider and grant the workspace permission
to use it before creating a connection.

```rust
use prokrust::models::{ConnectionSpec, GitHubConnectionSpec, GitHubFile, GitHubSelector, TableSource};

let path = "uci-retail/v1/customers.parquet";
let file = GitHubFile::new(
    path,
    "67b73d2605c5737b04d4c9a78683004bfecd404265f89ac00ad5f82392a45201",
    68_691,
);
let spec = ConnectionSpec::GitHub(GitHubConnectionSpec::new(
    "prokrust-ai/datasets",
    "e78434217f72860a6c3c2ba698de0693d5b42c9a",
    vec![file],
));
let kind = spec.connection_type();
let connection = client.create_source_connection(&kind, "retail-customers", spec).await?;
let source = TableSource::new(&connection.name, GitHubSelector::new(path));
```

For private GitHub repositories, set `credentials_secret_ref` on the
`GitHubConnectionSpec` to a workspace Secret reference. An Enterprise
`host` also requires this reference. Follow the
[GitHub connector guide](https://github.com/prokrust-ai/connector-github/tree/v1.1.1)
for personal token or App credentials. Keep secret values out of specs.

| Provider | Connection input | Selector configuration |
| --- | --- | --- |
| GitHub | `GitHubConnectionSpec` | `GitHubSelector` |
| Databricks | `DatabricksConnectionSpec` | `DatabricksSelector` |
| Snowflake | `SnowflakeConnectionSpec` | `SnowflakeSelector` |
| PostgreSQL | `PostgresConnectionSpec` | `PostgresSelector` |
| Azure Data Lake Storage | `AdlsConnectionSpec` | `AdlsSelector` |
| Amazon Redshift | `RedshiftConnectionSpec` | `RedshiftSelector` |
| Synthetic | `SyntheticConnectionSpec` | `SyntheticSelector` |
| S3 | `S3ConnectionSpec` | `S3Selector` |
| GCS | `GCSConnectionSpec` | `GCSSelector` |
| BigQuery | `BigQueryConnectionSpec` | `BigQuerySelector` |
| Iceberg | `IcebergConnectionSpec` | `IcebergSelector` |
| Paimon | `PaimonConnectionSpec` | `PaimonSelector` |

`TableSource` derives the API group, kind and selector version from the
typed configuration. The client rejects mismatches with the registered
connection type during creation and discovery. All twelve selectors
use `v1`. Probe, browse and inspect send the connection name and UID in this
workspace. Pass `None` to browse at the root or `Some(&selector)` for a
parent. Connector inputs are encoded internally.

Databricks, PostgreSQL, Redshift and Snowflake use `SqlSelectorKind::Schema`
for browsing. To select a table, use `SqlSelectorKind::Table` and set
`table` to `Some(name)`. Validation checks each provider's identifier rules.
GitHub and Azure Data Lake Storage use separate path selectors, each tied
to its own connection kind.

Parse `response_json` as connector ProtoJSON. The generated client handles
the outer base64 encoding. Use an empty byte slice for the first browse
page, then decode the connector's `nextPageToken` to bytes for subsequent
requests. Connection lists use a separate string `continue_token`.

## Train and preview predictions

[The Synthetic example](examples/synthetic.rs) creates two resources in a
disposable workspace. It assumes an existing `predict-reading` query and a
ready `event-data` snapshot preparation for the Synthetic dataset. The
workspace needs compute and artifact storage. With the three environment
variables set, run the example.

```sh
cargo run --locked --example synthetic
```

The example creates `event-model` with full evaluation, verifies the
training UID on its report, then creates `event-scores` with one Parquet
partition. It checks five preview rows, the total of 128 rows, and the
`entity_key` and `prediction` columns. It leaves the runs in place for
inspection. Clean up only the resources created by your test.

| Operation | Client methods |
| --- | --- |
| Check workspace access and providers | `get_namespace_setup`, `list_connector_providers` |
| Manage source connections | `create_source_connection`, `get_source_connection`, `list_source_connections`, `wait_source_connection` |
| Discover sources | `probe_source_connection`, `browse_connector_sources`, `inspect_connector_source` |
| Define tables and graph | `create_table`, `get_table`, `list_tables`, `wait_table`, `create_graph`, `get_graph`, `wait_graph` |
| Define a query | `create_prediction_query`, `get_prediction_query`, `wait_prediction_query` |
| Prepare a snapshot | `preview_snapshot_preparation`, `create_snapshot_preparation`, `get_snapshot_preparation`, `wait_snapshot_preparation` |
| Train | `create_training_run`, `get_training_run`, `list_training_runs`, `wait_training_run`, `get_training_run_report` |
| Score | `create_prediction_run`, `get_prediction_run`, `list_prediction_runs`, `wait_prediction_run`, `list_prediction_run_files`, `preview_prediction_run` |

- Pass the complete typed spec. Training seeds and resource quantities
  are strings. Protobuf Struct integers must
  be within ±9,007,199,254,740,991. Reports retain their exact
  `report_json` text and support opt-in `parse_report()`.
- Unary calls and stream setup time out after 30 seconds by default.
  Use `with_timeout` to change this limit. Creates are never automatically
  resubmitted. On an uncertain result, read the original name and verify
  the identity and spec before proceeding.
- Waits take a `std::time::Instant` deadline. They poll every two seconds
  by default, check the resource UID and require current-generation success.
  Dropping the wait future or reaching the deadline stops local polling only.
- Pass opaque page tokens unchanged. On `Error::RestartListing`, discard
  the partial listing and start again. For files and preview rows, continue
  with `next_offset` or `next_row_offset` while `has_more` is true. Keep
  the same UID, manifest digest and file index across preview pages.
- Match `Error::Rpc(error)` to inspect the Connect code, message and
  details. Authentication failures and RBAC denials have distinct codes.

## Explore a workspace

Read the current resource before using its UID to request reports or
diagnostics. Pass a complete typed spec to each create method. Workspace setup
calls use the name `default` automatically.

| Resource | Client methods |
| --- | --- |
| Workspace defaults | `create_artifact_store`, `get_artifact_store`, `create_ballista_cluster`, `get_ballista_cluster`, `create_prokrust_policy`, `get_prokrust_policy` |
| Definitions and preparations | `list_graphs`, `list_prediction_queries`, `list_snapshot_preparations` |
| Graph snapshots | `create_graph_snapshot`, `get_graph_snapshot`, `list_graph_snapshots` |
| Table snapshots | `create_table_snapshot`, `get_table_snapshot`, `list_table_snapshots` |
| Snapshot builds | `create_snapshot_build`, `get_snapshot_build`, `list_snapshot_builds` |
| Studies | `create_training_study`, `get_training_study`, `list_training_studies` |
| Retained models | `get_model`, `list_models`, `get_model_report` |
| Serving | `create_inference_endpoint`, `get_inference_endpoint`, `list_inference_endpoints` |

For `list_snapshot_history`, choose `ResourceKind::TableSnapshot` or
`ResourceKind::GraphSnapshot` and either `SnapshotHistory::Parent(name)` or
`SnapshotHistory::Orphaned`. Page size zero requests counts only. Use 1–100
to read snapshots. For table snapshots, `get_table_snapshot_profile` returns
statistics. Use the manifest digest and file index from
`list_table_snapshot_files` to call `preview_table_snapshot`. For
`get_table_snapshot_conversion_report`, pass a report index and
`Some(manifest_digest)` for published data or `None` for the current failed
build. Inspect `truncated` before using the samples.

`list_activities` accepts kind and state filters. Pass a listed root's
`resource_ref` to `get_activity` for its dependency graph. Some nodes may be
planned or unavailable. Check `incomplete` and `unavailable_reason` before
drawing conclusions. For a SnapshotBuild, TrainingRun or PredictionRun,
call `get_activity_execution` with the owner's reference and `None` for the
first page. Keep the same owner and returned `workflow_ref` for later pages.

### Inspect training diagnostics

The [read-only example](examples/diagnostics.rs) checks the original training
UID, reads a summary and counts up to ten recent events without displaying
their contents.

```sh
cargo run --locked --example diagnostics -- event-model "$TRAINING_RUN_UID"
```

Start with `DiagnosticScope::training_run(&run)` or
`DiagnosticScope::model(&model)`. For a model the SDK checks the originating
training UID in `spec.trainingRunRef`. Call
`get_training_diagnostics_summary(scope, None)` and check availability.
When an attempt exists, pin it with `scope.attempt(&summary.attempt_uid)`.
Pass that scope and `Some(&summary)` for a conditional read. Reuse the full
saved summary when `not_modified` is true.

With that same attempt, use `get_training_metric_series` with `MetricQuery`
for 1–8 recorded metrics along the `epoch`, `step` or `elapsed` axis.
`get_training_diagnostic_events` starts at the latest events.
`export_training_diagnostics` returns pages of JSON Lines. Start each
operation with an empty cursor. Keep each returned cursor with its caller,
attempt and query. Follow `has_more` for additional pages. If `resync` is
true, discard the partial result and restart from a fresh summary.
A poll with no new events can return the same cursor.

### Read license usage

Use `get_license_status(LicenseReportScope::Namespace)` for workspace usage.
Pass the same scope and `status.snapshot_id` to `list_license_workloads`
on every page. Check the collection and staleness flags. If the snapshot
changes, discard partial results and fetch status again.
Installation-wide reads require explicit `LicenseReportScope::Installation`
and separate authorization. `get_license_activation` accepts only that
scope and reads the existing activation. The SDK never escalates scope
after a denial.

## Watch resources, read logs and verify downloads

The [streaming example](examples/streams.rs) uses the PredictionRun name
and UID recorded at creation. Set `RUN_UID` to that UID and run each command
independently. The logs command prints up to 20 lines from the first
available target. Use it where that output is safe to display.

```sh
cargo run --locked --example streams -- watch event-scores "$RUN_UID"
cargo run --locked --example streams -- logs event-scores "$RUN_UID"
cargo run --locked --example streams -- download event-scores "$RUN_UID"
```

Pass a `Resource` with the original namespace, name and UID, plus an absolute
`std::time::Instant` deadline. Watches and logs return a lazy `ResponseStream`.
Add `futures-util = "0.3"` and import `futures_util::TryStreamExt` to consume it.

```rust
let mut events = client.watch_training_run(&run, deadline);
while let Some(event) = events.try_next().await? {
    println!("{:?} {}", event.r#type, event.resource.resource_version);
}
```

The first poll reads the current KSA token and opens the request. Each poll
for another item can return an error, including after the final data message.
Read through `None` to confirm a clean end. Drop the stream to cancel locally.
The service limits watches and logs to about 15 minutes per request.

| Resource | Watch | Logs |
| --- | --- | --- |
| Graph snapshot | `watch_graph_snapshot` | `list_graph_snapshot_log_targets`, `stream_graph_snapshot_logs` |
| Snapshot build | `watch_snapshot_build` | `list_snapshot_build_log_targets`, `stream_snapshot_build_logs` |
| Table snapshot | `watch_table_snapshot` | `list_table_snapshot_log_targets`, `stream_table_snapshot_logs` |
| Training run | `watch_training_run` | `list_training_run_log_targets`, `stream_training_run_logs` |
| Prediction run | `watch_prediction_run` | `list_prediction_run_log_targets`, `stream_prediction_run_logs` |
| Training study | `watch_training_study` | — |
| Inference endpoint | `watch_inference_endpoint` | — |

Each watch starts with a snapshot, followed by modifications and possibly a
deletion. If you only know a resource name, use a call such as
`client.watch_table_snapshot("my-snapshot", deadline)`. The first snapshot
must supply a UID. The client pins it for all following events. Save the
snapshot resource for reconnects. To continue after a server timeout, pass
that resource within your original deadline to require the same UID.
A new snapshot can repeat the last observation. Stop after deletion or a
change of identity.

For logs, pass a listed `LogTarget`, a tail length from 0 through 10,000
and a follow flag. Zero reads from the beginning. Reopening may repeat or
skip lines, so the client never resumes logs automatically.

Use `list_table_snapshot_files` or `list_prediction_run_files` to select a
file. Keep the resource, manifest digest and `ArtifactFile` from that listing
together. Pass them to `download_table_snapshot_file` or
`download_prediction_run_file`. Each call buffers up to 16 MiB and checks
each chunk against the manifest, file index, filename, media type, size,
digest, byte offset and 64 KiB chunk limit. The result is a `Vec<u8>` only
after a clean stream end and a successful length and SHA-256 check. The
server allows five minutes for sending a file. Dropping the future discards
the partial download.

## Change or retire a resource

Use the resource from a current read or watch. Most writes require its
namespace, name, UID and opaque `resource_version`. Keep all four from
the same read. You can also construct a `prokrust::Resource` from
Kubernetes metadata.

```rust
let current = client.get_table("events").await?;
let mut spec = prokrust::models::TableSpec::from_resource(&current)?;
spec.primary_key = "event_id".into();
let updated = client.update_table(&current, spec).await?;
let titled = client.set_resource_title(prokrust::ResourceKind::Table, &updated, "Events").await?;
```

Supply the full replacement spec, including fields you intend to preserve.
`set_resource_title` takes a required string. The server trims it and an
explicit `""` clears the title. Refresh after any version conflict and
reconsider the operation. The client never retries a write automatically.

| Action | Methods |
| --- | --- |
| Replace a spec | `update_table`, `update_graph`, `update_prediction_query`, `update_prokrust_policy`, `update_ballista_cluster`, `update_inference_endpoint` |
| Request cancellation | `cancel_training_run`, `cancel_training_study`, `cancel_prediction_run`, `cancel_snapshot_build`, `cancel_snapshot_preparation`, `cancel_table_snapshot`, `cancel_graph_snapshot` |
| Delete a definition or snapshot | `delete_table`, `delete_graph`, `delete_prediction_query`, `delete_table_snapshot`, `delete_graph_snapshot`, `delete_snapshot_build`, `delete_snapshot_preparation` |
| Delete a run, study or model | `delete_training_run`, `delete_training_study`, `delete_prediction_run`, `delete_model` |
| Delete a connection or workspace resource | `delete_source_connection`, `delete_artifact_store`, `delete_prokrust_policy`, `delete_ballista_cluster`, `delete_inference_endpoint` |

Cancellation can race with completion. Inspect `cancel_snapshot_build`'s
`disposition` for a request that arrived too late. Web API v0.41.0 blocks
BallistaCluster and InferenceEndpoint deletion pending drain support.
Setup resources use the name `default`. For a provider connection, pass the
registered `ConnectionType` and current resource to `delete_source_connection`.

### Retry a failed build

For a TableSnapshot or GraphSnapshot, call `retry_snapshot` with its kind,
resource, request ID, optional `RetryResources` and optional placement
template name. `RetryResources` allows requests only, limits only or both.
Use string maps of Kubernetes quantities. The same type supplies per-step
overrides to `preparation_retry`. This RPC uses the snapshot UID and
returns a separate SnapshotBuild.
The client verifies the build's request ID and snapshot reference. Use 8–64
lowercase ASCII letters, digits or hyphens for a new request ID. Reuse it
only for the same snapshot and settings after an uncertain outcome.

For a SnapshotPreparation, choose failed table aliases or `"$graph"`.
`preparation_retry` freezes their observed build names, UIDs and ordinals,
the next command sequence and any selected-step resource overrides.

```rust
let preparation = client.get_snapshot_preparation("event-data").await?;
let command = client.preparation_retry(
    &preparation, &command_id, &["events"], Default::default(),
)?;
let updated = client.retry_snapshot_preparation(&command).await?;
```

Use a unique 8–64 byte command ID. Keep the same `command` for an explicit
replay. The service verifies failed build cleanup and rejects stale commands.

### Review deletion and opt into a cascade

The [read-only example](examples/review_deletion.rs) takes the name and UID
recorded for a query or study. It prints permissions, blockers, reviewed
children and retention information. It never submits a delete.

```sh
cargo run --locked --example review_deletion -- query predict-reading "$QUERY_UID"
cargo run --locked --example review_deletion -- study "$STUDY_NAME" "$STUDY_UID"
```

`review_deletion` requires the parent's UID and returns its current version.
Inspect `review.details()`. Ordinary `delete_*` calls never request a cascade.
To delete a study while retaining child runs, check the ordinary decision
and pass `review.resource()` to `delete_training_study`. A successful response
means deletion was requested. Finalizers can delay removal.

For child removal, inspect the complete nested decision. A query with
dependants can have `allowed == false` and an authorized `query_cascade`.
A study requires both ordinary and child deletion permission. An authorized
cascade can cancel active runs. After explicit approval of every child,
call `review.into_cascade(&request_id)?` with a unique 8–64 character ID.
This local step freezes the reviewed parent version, all child identities
and that ID. Inspect `intent.request()` and call `intent.submit().await?`
only when ready to delete. Reuse the same intent on an uncertain outcome.
A changed inventory requires a new review and decision.

## Schema and development

[control-proto v0.6.0](https://github.com/prokrust-ai/control-proto/tree/v0.6.0)
defines 139 signatures in five services. `v1alpha1` contains generated
messages and `v1alpha1::rpc` exposes the low-level clients. Raw clients
require their own KSA and HTTPS configuration. The supported helpers above
cover 107 unary and 14 server-streaming RPCs. Seven waits use existing reads.
The schema's 16 legacy connection operations, `InspectSource` and
`PreviewTable` are unimplemented. Use provider discovery for registered connections.

Consumers build from ordinary crates.io dependencies without Buf or protoc.
Maintainers use Rust 1.97.1 with rustfmt and Clippy, a native C toolchain,
CMake and Python 3.11 or later. Run `scripts/check.sh` to check generation,
formatting, lints, local HTTPS tests, documentation and packaging. The
check also compiles the examples against the extracted crate.

[The model schemas](scripts/models.json) pin prokrust-crds 0.43.0 and the
twelve published connector descriptors. Run `python3 scripts/generate_models.py`
with rustfmt 1.97.1 to regenerate `src/generated/models.rs` offline. Use
`--check` to verify the generated file. The crate includes the validation
schemas. Consumers need no generator or schema download.

For a schema upgrade, review and update the chart and descriptor checksum
pins in [extract_models.py](scripts/extract_models.py). Run
`python3 scripts/extract_models.py` with Helm and PyYAML 6, then regenerate
the Rust models. Review the new types and their wire fixtures.

To refresh the generated modules, update [sdk.lock.json](sdk.lock.json)
and the corresponding [generator pins](scripts/generate.py), then run
`python3 scripts/generate.py`. The script downloads the two public Buf
Schema Registry archives, verifies their SHA-256 checksums and redirects
the generated service references to the included message module. Review
the generated API diff before committing. Both modules ship in one crate.

[Apache License 2.0](LICENSE) · [Notices](NOTICE)

## Release channels

Open a pull request from this repository’s `main` to `pre-release` for a
candidate or to `release` for a stable version. Choose **Create a merge commit**.
The shared workflow checks the merge and tags its second parent, the reviewed
main commit. Promotions follow the [shared version rules](https://github.com/prokrust-ai/github-workflows).

[Shared workflows v1.2.0](https://github.com/prokrust-ai/github-workflows/tree/v1.2.0)
verify the protected App tag and create the GitHub Release. The local
[publication workflow](.github/workflows/publish.yml) checks the release
channel and prepares the package from that exact commit. Its read-only
build and consumer jobs have no registry credentials.

### crates.io publication

The `crates-io` environment uses [Trusted Publishing](https://crates.io/docs/trusted-publishing)
for `prokrust-ai/prokrust-rust` and `publish.yml`. The publisher reproduces
the tested archive from the same tag and compares its SHA-256 before the
[official action](https://github.com/rust-lang/crates-io-auth-action)
exchanges GitHub OIDC for a short-lived publishing token. A separate job
checks the registry checksum and compiles all five examples against
the exact published version.

If publication is interrupted, rerun **all jobs** for the original tag.
A matching unyanked version skips upload. Stop on a checksum mismatch or
a yanked release. Review the discrepancy and promote a new version if a
correction is needed. Never move a tag.

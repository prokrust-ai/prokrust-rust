# Prokrust for Rust

Use this asynchronous client to prepare training inputs in a Prokrust workspace,
submit training and prediction runs, wait for results and preview predictions. The SDK uses
Connect JSON over HTTPS and requires a Kubernetes ServiceAccount (KSA) token.

## Read a workspace

With Rust 1.97 or later, add [prokrust from crates.io](https://crates.io/crates/prokrust)
and enable the Tokio runtime. The exact version pins this release candidate.

```toml
[dependencies]
prokrust = "=0.1.0-rc.2"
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

## Prepare training inputs

Input authoring is available from this checkout. The published `0.1.0-rc.2`
supports the workspace and run operations below. For the full
[Synthetic quickstart](examples/prepare_synthetic.rs), use an enrolled,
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
`events` dataset for both tables in [synthetic.json](examples/synthetic.json).
It waits for `events`, `reference`, `event-graph` and `predict-reading`, then
previews and submits `event-data`. Preview is advisory and returns no UID.
Only the submitted preparation can become Ready. The example shares a
30-minute deadline across its waits and prints each created UID for recovery.
If interrupted, check those names and UIDs before resuming. Resources remain
in the workspace.

For other providers, choose an enabled descriptor from
`list_connector_providers`. Use the exact `ConnectionType` from a connection
form and a supported selector schema version. Follow each form's
`schema_json` when constructing the provider-specific JSON object.
Pass UTF-8 bytes for the connection spec and `SourceSelector::config_json`.
The client validates object shape and size, then sends the original bytes.
The service validates the provider schema. Probe, browse and inspect require
a connection resource from this namespace and send its name and UID.
Parse `response_json` as connector ProtoJSON. The generated client handles
the outer base64 encoding. Use an empty byte slice for the first browse
page, then decode the connector's `nextPageToken` to bytes for subsequent
requests. Connection lists use a separate string `continue_token`.

## Train and preview predictions

[The Synthetic example](examples/synthetic.rs) creates two resources in a
disposable workspace. It assumes an existing `predict-reading` query and a
ready `event-data` snapshot preparation for the Synthetic dataset. The
workspace needs compute and artifact storage. With the three environment
variables set, run this command from a checkout.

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

- For table, graph, query, preparation and run creates, pass the complete
  CRD spec as a `serde_json::Value` object. Use strings
  for string fields such as training seeds. Protobuf Struct integers must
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

## Watch resources, read logs and verify downloads

These methods are available from this checkout. The
[streaming example](examples/streams.rs) uses the PredictionRun name and
UID recorded at creation. Set `RUN_UID` to that UID and run each command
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

## Schema and development

[control-proto v0.6.0](https://github.com/prokrust-ai/control-proto/tree/v0.6.0)
defines 139 signatures in five services. `v1alpha1` contains generated
messages and `v1alpha1::rpc` exposes the low-level clients. Raw clients
require their own KSA and HTTPS configuration. The supported helpers above
cover 33 unary and 14 server-streaming RPCs. Seven waits use existing reads.
The schema's 16 legacy connection operations, `InspectSource` and
`PreviewTable` are unimplemented. Use provider discovery for registered connections.

Consumers build from ordinary crates.io dependencies without Buf or protoc.
Maintainers use Rust 1.97.1 with rustfmt and Clippy, a native C toolchain,
CMake and Python 3.11 or later. Run `scripts/check.sh` to check generation,
formatting, lints, local HTTPS tests, documentation and packaging.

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
checks the registry checksum and compiles all three examples against
the exact published version.

If publication is interrupted, rerun **all jobs** for the original tag.
A matching unyanked version skips upload. Stop on a checksum mismatch or
a yanked release. Review the discrepancy and promote a new version if a
correction is needed. Never move a tag.

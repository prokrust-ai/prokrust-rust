# Prokrust for Rust

Use this asynchronous client to inspect a Prokrust workspace, submit training
and prediction runs, wait for results and preview predictions. The SDK uses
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
| Inspect inputs | `list_tables`, `get_table`, `get_prediction_query`, `get_snapshot_preparation` |
| Train | `create_training_run`, `get_training_run`, `list_training_runs`, `wait_training_run`, `get_training_run_report` |
| Score | `create_prediction_run`, `get_prediction_run`, `list_prediction_runs`, `wait_prediction_run`, `list_prediction_run_files`, `preview_prediction_run` |

- Pass the complete CRD spec as a `serde_json::Value` object. Use strings
  for string fields such as training seeds. Protobuf Struct integers must
  be within ±9,007,199,254,740,991. Reports retain their exact
  `report_json` text and support opt-in `parse_report()`.
- A call times out after 30 seconds by default. Set `with_timeout` to change
  it. Creates are never automatically resubmitted. On an uncertain result,
  read the original name and verify the identity and spec before proceeding.
- Waits take a `std::time::Instant` deadline. They poll every two seconds
  by default, check the run UID and require current-generation success.
  Dropping the wait future or reaching the deadline stops local polling only.
- Pass opaque page tokens unchanged. On `Error::RestartListing`, discard
  the partial listing and start again. For files and preview rows, continue
  with `next_offset` or `next_row_offset` while `has_more` is true. Keep
  the same UID, manifest digest and file index across preview pages.
- Match `Error::Rpc(error)` to inspect the Connect code, message and
  details. Authentication failures and RBAC denials have distinct codes.

## Schema and development

[control-proto v0.6.0-rc.5](https://github.com/prokrust-ai/control-proto/tree/v0.6.0-rc.5)
defines 139 signatures in five services. `v1alpha1` contains generated
messages and `v1alpha1::rpc` exposes the low-level clients. Raw clients
require their own KSA and HTTPS configuration. The supported helpers above
cover 15 unary RPCs. The two wait methods use existing reads. The schema's
16 legacy connection operations, `InspectSource` and `PreviewTable` are
unimplemented. Use provider discovery for registered connections.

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
checks the registry checksum and compiles the Synthetic example against
the exact published version.

If publication is interrupted, rerun **all jobs** for the original tag.
A matching unyanked version skips upload. Stop on a checksum mismatch or
a yanked release. Review the discrepancy and promote a new version if a
correction is needed. Never move a tag.

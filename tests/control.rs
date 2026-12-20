//! End-to-end Connect JSON requests to an ephemeral HTTPS server.
use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use prokrust::{Client, Error, ErrorCode, Resource, TokenSource, models::TrainingRunSpec};
use rustls::{RootCertStore, ServerConfig, crypto::aws_lc_rs, pki_types::PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle, time::sleep};
use tokio_rustls::TlsAcceptor;

struct Call {
    path: String,
    auth: String,
    body: Value,
}

struct Reply {
    streaming: bool,
    status: u16,
    body: UnsyncBoxBody<Bytes, Infallible>,
}

impl Reply {
    fn unary(status: u16, body: Value) -> Self {
        Self {
            streaming: false,
            status,
            body: Full::new(Bytes::from(body.to_string())).boxed_unsync(),
        }
    }
}

async fn receive(
    request: Request<Incoming>,
    calls: mpsc::UnboundedSender<Call>,
    reply: Reply,
) -> Result<Response<UnsyncBoxBody<Bytes, Infallible>>, Infallible> {
    let (parts, data) = request.into_parts();
    let content_type = if reply.streaming {
        "application/connect+json"
    } else {
        "application/json"
    };
    assert_eq!(parts.method, "POST");
    assert_eq!(parts.headers["content-type"], content_type);
    assert_eq!(parts.headers["connect-protocol-version"], "1");
    assert!(!parts.headers.contains_key("cookie"));
    let data = data.collect().await.unwrap().to_bytes();
    let json = if reply.streaming {
        assert_eq!(data[0], 0);
        assert_eq!(
            u32::from_be_bytes(data[1..5].try_into().unwrap()) as usize,
            data.len() - 5
        );
        &data[5..]
    } else {
        &data[..]
    };
    let input: Value = serde_json::from_slice(json).unwrap();
    // Check scope on the wire, including nested activity/diagnostic requests
    // and the installation-only license operations.
    if parts.uri.path().ends_with("/GetLicenseActivation") {
        assert_eq!(input, json!({}));
    } else if input["scope"] == "LICENSE_REPORT_SCOPE_INSTALLATION" {
        assert!(parts.uri.path().contains(".LicensingService/"));
        assert!(input.get("namespace").is_none());
    } else {
        let namespace = [
            "/namespace",
            "/rootRef/namespace",
            "/ownerRef/namespace",
            "/scope/namespace",
        ]
        .into_iter()
        .find_map(|key| input.pointer(key))
        .expect("workspace namespace");
        assert_eq!(namespace, "lab");
    }
    calls
        .send(Call {
            path: parts.uri.path().into(),
            auth: parts.headers["authorization"].to_str().unwrap().into(),
            body: input,
        })
        .unwrap();
    if reply.status == 0 {
        return std::future::pending().await;
    }
    Ok(Response::builder()
        .status(reply.status)
        .header("content-type", content_type)
        .header("set-cookie", "session=unused")
        .header("location", "/auth/login")
        .body(reply.body)
        .unwrap())
}

struct Mock {
    client: Client,
    calls: mpsc::UnboundedReceiver<Call>,
    task: JoinHandle<()>,
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Mock {
    async fn new(tokens: TokenSource, replies: Vec<(u16, Value)>) -> Self {
        Self::script(
            tokens,
            replies
                .into_iter()
                .map(|(status, body)| Reply::unary(status, body))
                .collect(),
        )
        .await
    }

    async fn script(tokens: TokenSource, replies: Vec<Reply>) -> Self {
        let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert = identity.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
        let mut roots = RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let tls = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())
            .unwrap();
        let accept = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        let client = Client::with_roots(&endpoint, "lab", tokens, roots)
            .unwrap()
            .with_timeout(Duration::from_secs(3))
            .unwrap()
            .with_poll_interval(Duration::from_millis(2))
            .unwrap();
        let (send, calls) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let script = Arc::new(Mutex::new(replies.into_iter()));
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let tls = accept.accept(socket).await.unwrap();
                let script = script.clone();
                let send = send.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        let reply = script.lock().unwrap().next().expect("unexpected request");
                        receive(request, send.clone(), reply)
                    });
                    // A caller may cancel a stalled request before a response.
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(tls), service)
                        .await;
                });
            }
        });
        Self {
            client,
            calls,
            task,
        }
    }

    fn request(&mut self, method: &str, token: &str) -> Value {
        let call = self.calls.try_recv().expect("request");
        assert_eq!(call.path, format!("/prokrust.api.v1alpha1.{method}"));
        assert_eq!(call.auth, format!("Bearer {token}"));
        call.body
    }
}

fn tokens() -> TokenSource {
    TokenSource::callback(|| async { Some("synthetic-ksa".into()) })
}

fn resource(uid: &str, phase: &str, observed: i64) -> Value {
    json!({"namespace":"lab","name":"run","uid":uid,"resourceVersion":"007","generation":"2",
           "status":{"phase":phase,"observedGeneration":observed}})
}

// Public control API request examples, decoded to the exact input type of
// each operation. Struct values travel as doubles on the Connect wire.
fn specimen<T: serde::de::DeserializeOwned>(name: &str) -> T {
    let docs: Value = serde_json::from_str(include_str!("specs.json")).unwrap();
    serde_json::from_value(docs[name].clone()).unwrap()
}

fn wire_spec(name: &str) -> Value {
    json!(specimen::<buffa_types::Struct>(name))
}

fn original() -> Resource {
    serde_json::from_value(resource("u", "Pending", 1)).unwrap()
}

#[tokio::test]
async fn catalog_and_paging_read_a_rotated_token_file() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("token");
    let mut mock = Mock::new(
        TokenSource::file(&file),
        vec![
            (200, json!({"nextPageToken":"continue/+="})),
            (
                200,
                json!({"resources":[{"namespace":"lab","uid":"u","name":"events","resourceVersion":"001"}]}),
            ),
            (200, json!({"guidance":"ready"})),
            (200, json!({"providers":[{"id":"example","enabled":true}]})),
            (200, json!({"namespace":"lab","uid":"u","name":"events"})),
            (200, json!({"namespace":"lab","uid":"u","name":"predict-reading"})),
            (200, json!({"namespace":"lab","uid":"u","name":"event-data"})),
            (200, json!({})),
            (200, json!({})),
        ],
    )
    .await;
    for token in [None, Some("  "), Some("bad\nheader")] {
        if let Some(value) = token {
            std::fs::write(&file, value).unwrap();
        }
        assert!(matches!(
            mock.client.list_tables(20, "").await,
            Err(Error::TokenUnavailable)
        ));
    }
    assert!(mock.calls.try_recv().is_err());
    std::fs::write(&file, "first\n").unwrap();
    let page = mock.client.list_tables(20, "").await.unwrap();
    assert_eq!(
        mock.request("CatalogService/ListTables", "first")["pageSize"],
        20
    );
    std::fs::write(&file, "second").unwrap();
    let last = mock
        .client
        .list_tables(20, &page.next_page_token)
        .await
        .unwrap();
    assert!(last.next_page_token.is_empty());
    assert_eq!(last.resources[0].resource_version, "001");
    assert_eq!(
        mock.request("CatalogService/ListTables", "second")["pageToken"],
        "continue/+="
    );
    assert_eq!(
        mock.client.get_namespace_setup().await.unwrap().guidance,
        "ready"
    );
    mock.request("CatalogService/GetNamespaceSetup", "second");
    assert!(
        mock.client
            .list_connector_providers()
            .await
            .unwrap()
            .providers[0]
            .enabled
    );
    mock.request("ProviderCatalogService/ListConnectorProviders", "second");
    assert_eq!(
        mock.client.get_table("events").await.unwrap().name,
        "events"
    );
    mock.request("CatalogService/GetTable", "second");
    mock.client
        .get_prediction_query("predict-reading")
        .await
        .unwrap();
    mock.request("CatalogService/GetPredictionQuery", "second");
    mock.client
        .get_snapshot_preparation("event-data")
        .await
        .unwrap();
    mock.request("CatalogService/GetSnapshotPreparation", "second");
    mock.client.list_training_runs(0, "").await.unwrap();
    mock.request("TrainingService/ListTrainingRuns", "second");
    mock.client.list_prediction_runs(0, "").await.unwrap();
    mock.request("PredictionService/ListPredictionRuns", "second");
}

#[tokio::test]
async fn training_and_prediction_keep_uid_and_manifest_identity() {
    let count = AtomicUsize::new(0);
    let source = TokenSource::callback(move || {
        let id = count.fetch_add(1, Ordering::Relaxed);
        async move { Some(format!("token-{id}")) }
    });
    let mut mock = Mock::new(source, vec![
        (200,resource("u","Pending",1)),
        (200,resource("u","Succeeded",1)),
        (200,resource("u","Succeeded",2)),
        (200,json!({"trainingRunUid":"u","reportJson":"{\"seed\":18446744073709551615}"})),
        (200,resource("p","Running",2)),
        (200,resource("p","Succeeded",2)),
        (200,json!({"manifestDigest":"sha256:test","files":[{"sizeBytes":"18446744073709551615"}]})),
        (200,json!({"manifestDigest":"sha256:test","file":{},"totalRows":"128",
                    "columns":[{"name":"entity_key"},{"name":"prediction"}],
                    "rows":[{},{},{},{},{}],"hasMore":true,"nextRowOffset":"5"})),
    ]).await;
    let mut spec: TrainingRunSpec = specimen("TrainingRunSpec");
    spec.model.report_ranking_metrics = Some(false);
    let run = mock.client.create_training_run("run", spec).await.unwrap();
    let request = mock.request("TrainingService/CreateTrainingRun", "token-0");
    assert_eq!(request["spec"]["seed"], "42");
    assert_eq!(request["spec"]["model"]["reportRankingMetrics"], false);
    assert_eq!(
        request["spec"]["model"]["earlyStoppingPatience"].as_f64(),
        Some(0.0)
    );
    assert!(
        request["spec"]["model"]
            .get("validationIntervalSteps")
            .is_none()
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let done = mock.client.wait_training_run(&run, deadline).await.unwrap();
    mock.request("TrainingService/GetTrainingRun", "token-1");
    mock.request("TrainingService/GetTrainingRun", "token-2");
    let report = mock.client.get_training_run_report(&done).await.unwrap();
    assert_eq!(report.parse_report::<Value>().unwrap()["seed"], u64::MAX);
    assert_eq!(
        mock.request("TrainingService/GetTrainingRunReport", "token-3")["uid"],
        "u"
    );
    let job = mock
        .client
        .create_prediction_run("run", specimen("PredictionRunSpec"))
        .await
        .unwrap();
    mock.request("PredictionService/CreatePredictionRun", "token-4");
    let job = mock
        .client
        .wait_prediction_run(&job, deadline)
        .await
        .unwrap();
    mock.request("PredictionService/GetPredictionRun", "token-5");
    let files = mock
        .client
        .list_prediction_run_files(&job, 0, 100)
        .await
        .unwrap();
    assert_eq!(
        mock.request("PredictionService/ListPredictionRunFiles", "token-6")["uid"],
        "p"
    );
    assert_eq!(files.files[0].size_bytes, u64::MAX);
    let preview = mock
        .client
        .preview_prediction_run(&job, &files.manifest_digest, files.files[0].index, 0, 5)
        .await
        .unwrap();
    let request = mock.request("PredictionService/PreviewPredictionRun", "token-7");
    assert_eq!(request["uid"], "p");
    assert_eq!(request["manifestDigest"], "sha256:test");
    assert_eq!(request["rowLimit"], 5);
    assert_eq!(request["fileIndex"].as_u64().unwrap_or_default(), 0);
    assert_eq!(preview.total_rows, 128);
    assert_eq!(preview.rows.len(), 5);
    assert_eq!(preview.columns[1].name, "prediction");
}

#[tokio::test]
async fn failures_preserve_codes_and_do_not_redirect_or_replay() {
    let mut mock = Mock::new(tokens(), vec![
        (401,json!({"code":"unauthenticated","message":"expired synthetic-ksa"})),
        (403,json!({"code":"permission_denied","message":"denied","details":[{"type":"example.Error","value":"AQ"}]})),
        (302,json!({})),
        (400,json!({"code":"out_of_range","message":"expired token"})),
        (200,json!({"nextPageToken":"stuck"})),
        (200,json!({"trainingRunUid":"other"})),
        (200,json!({"manifestDigest":"other","file":{"index":2}})),
        (200,json!({"manifestDigest":"same","hasMore":true,"nextOffset":1})),
        (200,json!({"manifestDigest":"same","file":{},"hasMore":true,"nextRowOffset":"3"})),
        (0,json!({})),
    ]).await;
    let c = &mock.client;
    let error = c.get_table("t").await.unwrap_err();
    assert!(!format!("{error:?}").contains("synthetic-ksa"));
    assert!(matches!(error,Error::Rpc(e) if e.code==ErrorCode::Unauthenticated));
    assert!(
        matches!(c.get_table("t").await,Err(Error::Rpc(e)) if e.code==ErrorCode::PermissionDenied && e.details.len()==1)
    );
    assert!(c.get_table("t").await.is_err());
    assert!(matches!(
        c.list_tables(1, "old").await,
        Err(Error::RestartListing(_))
    ));
    assert!(matches!(
        c.list_tables(1, "stuck").await,
        Err(Error::StalledCursor)
    ));
    let run = original();
    assert!(matches!(
        c.get_training_run_report(&run).await,
        Err(Error::ArtifactMismatch)
    ));
    assert!(matches!(
        c.preview_prediction_run(&run, "same", 2, 0, 1).await,
        Err(Error::ArtifactMismatch)
    ));
    assert!(matches!(
        c.list_prediction_run_files(&run, 1, 1).await,
        Err(Error::StalledCursor)
    ));
    assert!(matches!(
        c.preview_prediction_run(&run, "same", 0, 3, 1).await,
        Err(Error::StalledCursor)
    ));
    let short = c.clone().with_timeout(Duration::from_millis(100)).unwrap();
    assert!(matches!(
        short
            .create_training_run("run", specimen("TrainingRunSpec"))
            .await,
        Err(Error::Deadline) | Err(Error::Rpc(_))
    ));
    assert_eq!(mock.calls.len(), 10);
    while let Ok(call) = mock.calls.try_recv() {
        assert!(!call.path.contains("/auth/"));
    }
}

#[tokio::test]
async fn waits_stop_on_replacement_terminal_state_deletion_and_cancellation() {
    let mut deleted = resource("u", "Succeeded", 2);
    deleted["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    let mock = Mock::new(
        tokens(),
        vec![
            (200, resource("new", "Succeeded", 2)),
            (200, resource("u", "Failed", 2)),
            (200, resource("u", "Cancelled", 2)),
            (200, deleted),
            (0, json!({})),
        ],
    )
    .await;
    let run = original();
    let c = &mock.client;
    let deadline = Instant::now() + Duration::from_secs(5);
    assert!(matches!(
        c.wait_training_run(&run, deadline).await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.wait_training_run(&run, deadline).await,
        Err(Error::Terminal("Failed"))
    ));
    assert!(matches!(
        c.wait_training_run(&run, deadline).await,
        Err(Error::Terminal("Cancelled"))
    ));
    assert!(matches!(
        c.wait_training_run(&run, deadline).await,
        Err(Error::Deleting)
    ));
    assert!(matches!(
        c.wait_training_run(&run, Instant::now()).await,
        Err(Error::Deadline)
    ));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            c.wait_prediction_run(&run, deadline)
        )
        .await
        .is_err()
    );
    sleep(Duration::from_millis(10)).await;
    assert_eq!(mock.calls.len(), 5);
}

#[tokio::test]
async fn invalid_input_is_rejected_locally() {
    for origin in [
        "http://example.org",
        "https://a:b@host",
        "https://host/path",
        "https://host/?foo",
        "https://host#login",
    ] {
        assert!(Client::new(origin, "lab", tokens()).is_err());
    }
    let mock = Mock::new(TokenSource::callback(|| async { None }), vec![]).await;
    let c = &mock.client;
    let mut invalid: TrainingRunSpec = specimen("TrainingRunSpec");
    invalid.model.dropout = f64::NAN;
    assert!(matches!(
        c.create_training_run("run", invalid).await,
        Err(Error::Model { .. })
    ));
    let mut invalid: TrainingRunSpec = specimen("TrainingRunSpec");
    invalid.model.validation_interval_steps = Some(9_007_199_254_740_992);
    assert!(matches!(invalid.validate(), Err(Error::Invalid(_))));
    assert!(matches!(
        c.create_training_run("run", invalid).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.get_table("events").await,
        Err(Error::TokenUnavailable)
    ));
    assert!(mock.calls.is_empty());
}

mod inputs;

mod streams;

mod lifecycle;

mod coverage;

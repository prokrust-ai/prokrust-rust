//! End-to-end Connect framing, including terminal frames after successful data.
use std::time::{Duration, Instant};

use futures_util::TryStreamExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Bytes, Frame};
use prokrust::{ArtifactFile, Error, ErrorCode, LogTarget, TokenSource, WatchEventType};
use serde_json::{Value, json};
use tokio::{sync::oneshot, time::timeout};

use super::{Mock, Reply, original, resource, tokens};

enum End {
    Clean,
    Error,
    Truncated,
    Stall(oneshot::Sender<()>),
}

fn stream(mut messages: Vec<Value>, end: End) -> Reply {
    let body = async_stream::stream! {
        let data_frames = messages.len();
        match end {
            End::Clean => messages.push(json!({})),
            End::Error => messages.push(json!({"error":{"code":"permission_denied","message":"rejected synthetic-ksa"}})),
            End::Truncated | End::Stall(_) => {}
        }
        for (i, message) in messages.into_iter().enumerate() {
            let data = serde_json::to_vec(&message).unwrap();
            let mut envelope = vec![if i < data_frames {0} else {2}];
            envelope.extend_from_slice(&(data.len() as u32).to_be_bytes());
            envelope.extend_from_slice(&data);
            let mut bytes = Bytes::from(envelope);
            yield Ok(Frame::data(bytes.split_to(2)));
            yield Ok(Frame::data(bytes));
        }
        if let End::Stall(guard) = end {
            std::future::pending::<()>().await;
            drop(guard);
        }
    };
    Reply {
        streaming: true,
        status: 200,
        body: StreamBody::new(body).boxed_unsync(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn event(kind: &str, uid: &str) -> Value {
    json!({"type":format!("WATCH_EVENT_TYPE_{kind}"), "resource":resource(uid,"Running",2)})
}

fn snapshot() -> Value {
    event("SNAPSHOT", "u")
}

#[tokio::test]
async fn watches_are_lazy_and_reopen_with_a_fresh_ksa() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    let mut mock = Mock::script(
        TokenSource::file(&path),
        vec![
            stream(
                vec![snapshot(), event("MODIFIED", "u"), event("DELETED", "u")],
                End::Clean,
            ),
            stream(vec![snapshot()], End::Clean),
        ],
    )
    .await;
    let mut watch = mock.client.watch_training_run(&original(), deadline());
    assert!(mock.calls.is_empty());
    std::fs::write(&path, "first").unwrap();
    for kind in [
        WatchEventType::Snapshot,
        WatchEventType::Modified,
        WatchEventType::Deleted,
    ] {
        let event = watch.try_next().await.unwrap().unwrap();
        assert_eq!(event.r#type.as_known(), Some(kind));
        assert_eq!(event.resource.uid, "u");
    }
    assert!(watch.try_next().await.unwrap().is_none());
    let request = mock.request("TrainingService/WatchTrainingRun", "first");
    assert_eq!(request, json!({"name":"run","namespace":"lab","uid":"u"}));
    std::fs::write(&path, "rotated").unwrap();
    let mut reopened = mock.client.watch_training_run(&original(), deadline());
    assert!(reopened.try_next().await.unwrap().is_some());
    assert!(reopened.try_next().await.unwrap().is_none());
    assert_eq!(
        mock.request("TrainingService/WatchTrainingRun", "rotated"),
        request
    );
}

fn denied(error: Error) {
    assert!(!format!("{error:?}").contains("synthetic-ksa"));
    assert!(matches!(error, Error::Rpc(e) if e.code == ErrorCode::PermissionDenied));
}

#[tokio::test]
async fn watches_validate_the_snapshot_identity_sequence_and_final_error() {
    let mut foreign = snapshot();
    foreign["resource"]["namespace"] = json!("other");
    let mut mock = Mock::script(
        tokens(),
        vec![
            stream(
                vec![snapshot(), event("MODIFIED", "replacement")],
                End::Clean,
            ),
            stream(vec![event("MODIFIED", "u")], End::Clean),
            stream(vec![], End::Clean),
            stream(vec![foreign], End::Clean),
            stream(
                vec![snapshot(), event("DELETED", "u"), event("MODIFIED", "u")],
                End::Clean,
            ),
            stream(vec![snapshot()], End::Error),
        ],
    )
    .await;
    let run = original();
    let mut table = mock.client.watch_table_snapshot(&run, deadline());
    assert!(table.try_next().await.unwrap().is_some());
    assert!(matches!(table.try_next().await, Err(Error::Identity)));
    let mut graph = mock.client.watch_graph_snapshot(&run, deadline());
    assert!(matches!(
        graph.try_next().await,
        Err(Error::InvalidStream(_))
    ));
    let mut build = mock.client.watch_snapshot_build(&run, deadline());
    assert!(matches!(
        build.try_next().await,
        Err(Error::InvalidStream(_))
    ));
    let mut endpoint = mock.client.watch_inference_endpoint(&run, deadline());
    assert!(matches!(endpoint.try_next().await, Err(Error::Identity)));
    let mut prediction = mock.client.watch_prediction_run(&run, deadline());
    assert!(prediction.try_next().await.unwrap().is_some());
    assert_eq!(
        prediction
            .try_next()
            .await
            .unwrap()
            .unwrap()
            .r#type
            .as_known(),
        Some(WatchEventType::Deleted)
    );
    assert!(matches!(
        prediction.try_next().await,
        Err(Error::InvalidStream(_))
    ));
    let mut study = mock.client.watch_training_study(&run, deadline());
    assert!(study.try_next().await.unwrap().is_some());
    denied(study.try_next().await.unwrap_err());
    for method in [
        "CatalogService/WatchTableSnapshot",
        "CatalogService/WatchGraphSnapshot",
        "CatalogService/WatchSnapshotBuild",
        "PredictionService/WatchInferenceEndpoint",
        "PredictionService/WatchPredictionRun",
        "TrainingService/WatchTrainingStudy",
    ] {
        assert_eq!(mock.request(method, "synthetic-ksa")["uid"], "u");
    }
}

fn target() -> LogTarget {
    LogTarget {
        pod_name: "job-1".into(),
        container: "main".into(),
        ..Default::default()
    }
}

fn line(text: &str) -> Value {
    json!({"podName":"job-1","container":"main","line":text})
}

#[tokio::test]
async fn listed_targets_are_pinned_for_each_log_stream() {
    let mut replies = Vec::new();
    for _ in 0..5 {
        replies.push(Reply::unary(200, json!({"targets":[target()]})));
        replies.push(stream(
            vec![line("first"), line(""), line("last")],
            End::Clean,
        ));
    }
    let mut mock = Mock::script(tokens(), replies).await;
    macro_rules! pair {
        ($service:literal,$kind:literal,$list:ident,$stream:ident) => {{
            let owner = original();
            let targets = mock.client.$list(&owner).await.unwrap();
            let target = &targets.targets[0];
            let mut logs = mock.client.$stream(&owner,target,10000,true,deadline());
            for expected in ["first","","last"] {
                let line = logs.try_next().await.unwrap().unwrap();
                assert_eq!(line.line,expected);
            }
            assert!(logs.try_next().await.unwrap().is_none());
            let listing = mock.request(concat!($service,"/List",$kind,"LogTargets"),"synthetic-ksa");
            assert_eq!(listing,json!({"namespace":"lab","name":"run","uid":"u"}));
            let request = mock.request(concat!($service,"/Stream",$kind,"Logs"),"synthetic-ksa");
            assert_eq!(request,json!({"namespace":"lab","name":"run","uid":"u","podName":"job-1",
                                      "container":"main","tailLines":"10000","follow":true}));
        }};
    }
    pair!(
        "CatalogService",
        "GraphSnapshot",
        list_graph_snapshot_log_targets,
        stream_graph_snapshot_logs
    );
    pair!(
        "CatalogService",
        "SnapshotBuild",
        list_snapshot_build_log_targets,
        stream_snapshot_build_logs
    );
    pair!(
        "CatalogService",
        "TableSnapshot",
        list_table_snapshot_log_targets,
        stream_table_snapshot_logs
    );
    pair!(
        "PredictionService",
        "PredictionRun",
        list_prediction_run_log_targets,
        stream_prediction_run_logs
    );
    pair!(
        "TrainingService",
        "TrainingRun",
        list_training_run_log_targets,
        stream_training_run_logs
    );
}

#[tokio::test]
async fn logs_stop_on_target_change_or_late_error_without_replay() {
    let mut wrong = line("never expose");
    wrong["container"] = json!("other");
    let mock = Mock::script(
        tokens(),
        vec![
            stream(vec![line("one"), wrong], End::Clean),
            stream(vec![line("two")], End::Error),
            stream(vec![line("three")], End::Truncated),
        ],
    )
    .await;
    let open = || {
        mock.client
            .stream_training_run_logs(&original(), &target(), 0, false, deadline())
    };
    let mut logs = open();
    assert_eq!(logs.try_next().await.unwrap().unwrap().line, "one");
    assert!(matches!(
        logs.try_next().await,
        Err(Error::InvalidStream(_))
    ));
    let mut logs = open();
    assert_eq!(logs.try_next().await.unwrap().unwrap().line, "two");
    denied(logs.try_next().await.unwrap_err());
    assert!(logs.try_next().await.unwrap().is_none());
    let mut logs = open();
    assert_eq!(logs.try_next().await.unwrap().unwrap().line, "three");
    assert!(matches!(logs.try_next().await, Err(Error::Rpc(_))));
    assert_eq!(mock.calls.len(), 3);
}

#[tokio::test]
async fn streaming_reads_before_eof_and_honors_drop_and_deadline() {
    let (guard, closed) = oneshot::channel();
    let (guard2, _closed2) = oneshot::channel();
    let mock = Mock::script(
        tokens(),
        vec![
            stream(vec![line("available")], End::Stall(guard)),
            stream(vec![snapshot()], End::Stall(guard2)),
        ],
    )
    .await;
    let mut logs =
        mock.client
            .stream_training_run_logs(&original(), &target(), 10, true, deadline());
    assert_eq!(logs.try_next().await.unwrap().unwrap().line, "available");
    drop(logs);
    assert!(
        timeout(Duration::from_secs(3), closed)
            .await
            .expect("server saw client drop")
            .is_err()
    );
    let mut watch = mock
        .client
        .watch_training_run(&original(), Instant::now() + Duration::from_secs(1));
    assert!(watch.try_next().await.unwrap().is_some());
    let error = watch.try_next().await.unwrap_err();
    assert!(
        matches!(error, Error::Deadline)
            || matches!(error, Error::Rpc(e) if e.code == ErrorCode::DeadlineExceeded)
    );
    assert_eq!(mock.calls.len(), 2);
}

const MANIFEST: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const ABC: &str = "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const EMPTY: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn file() -> ArtifactFile {
    ArtifactFile {
        index: 0,
        filename: "part-0.parquet".into(),
        media_type: "application/vnd.apache.parquet".into(),
        size_bytes: 3,
        digest: ABC.into(),
        ..Default::default()
    }
}

fn chunk(file: &ArtifactFile, offset: u64, data: &str) -> Value {
    json!({"manifestDigest":MANIFEST,"file":file,"offset":offset.to_string(),"data":data})
}

#[tokio::test]
async fn table_and_prediction_downloads_verify_the_entire_file() {
    let empty = ArtifactFile {
        index: 7,
        size_bytes: 0,
        digest: EMPTY.into(),
        ..Default::default()
    };
    let mut mock = Mock::script(
        tokens(),
        vec![
            Reply::unary(
                200,
                json!({"manifestDigest":MANIFEST,"files":[file()],"nextOffset":1,"hasMore":true}),
            ),
            stream(
                vec![chunk(&file(), 0, "YQ=="), chunk(&file(), 1, "YmM=")],
                End::Clean,
            ),
            stream(vec![chunk(&empty, 0, "")], End::Clean),
        ],
    )
    .await;
    let run = original();
    let page = mock
        .client
        .list_table_snapshot_files(&run, 0, 1)
        .await
        .unwrap();
    assert!(page.has_more);
    assert_eq!(page.next_offset, 1);
    let bytes = mock
        .client
        .download_table_snapshot_file(&run, &page.manifest_digest, &page.files[0], deadline())
        .await
        .unwrap();
    assert_eq!(bytes, b"abc");
    let empty_bytes = mock
        .client
        .download_prediction_run_file(&run, MANIFEST, &empty, deadline())
        .await
        .unwrap();
    assert!(empty_bytes.is_empty());
    assert_eq!(
        mock.request("CatalogService/ListTableSnapshotFiles", "synthetic-ksa"),
        json!({"name":"run","namespace":"lab","uid":"u","pageSize":1})
    );
    for (method, index) in [
        ("CatalogService/DownloadTableSnapshotFile", 0),
        ("PredictionService/DownloadPredictionRunFile", 7),
    ] {
        let request = mock.request(method, "synthetic-ksa");
        assert_eq!(request["manifestDigest"], MANIFEST);
        assert_eq!(request["fileIndex"].as_u64().unwrap_or_default(), index);
        assert_eq!(request["uid"], "u");
        assert_eq!(request["name"], "run");
    }
}

#[tokio::test]
async fn downloads_withhold_bytes_on_mismatch_truncation_or_late_failure() {
    let file = file();
    let good = chunk(&file, 0, "YWJj");
    let mut replies = Vec::new();
    for (pointer, value) in [
        ("/manifestDigest", json!(ABC)),
        ("/file", Value::Null),
        ("/file/digest", json!(EMPTY)),
        ("/file/filename", json!("part-1.parquet")),
        ("/file/mediaType", json!("text/csv")),
        ("/file/sizeBytes", json!("4")),
        ("/offset", json!("1")),
        ("/data", json!("YWJk")),
        ("/data", json!("YWJjZA==")),
        ("/data", json!("YQ==")),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(pointer).unwrap() = value;
        replies.push(stream(vec![bad], End::Clean));
    }
    let mut wrong_index = good.clone();
    wrong_index["file"]["index"] = json!(1);
    replies.push(stream(vec![wrong_index], End::Clean));
    replies.push(stream(vec![good.clone(), chunk(&file, 3, "")], End::Clean));
    replies.push(stream(vec![], End::Clean));
    let mismatches = replies.len();
    replies.push(stream(vec![good.clone()], End::Truncated));
    replies.push(stream(vec![good], End::Error));
    let mock = Mock::script(tokens(), replies).await;
    let run = original();
    let download = || {
        mock.client
            .download_prediction_run_file(&run, MANIFEST, &file, deadline())
    };
    for case in 0..mismatches {
        assert!(
            matches!(download().await, Err(Error::ArtifactMismatch)),
            "case {case}"
        );
    }
    assert!(matches!(download().await, Err(Error::Rpc(_))));
    denied(download().await.unwrap_err());
}

#[tokio::test]
async fn invalid_stream_requests_do_not_contact_the_server() {
    let mock = Mock::script(tokens(), vec![]).await;
    let c = &mock.client;
    let run = original();
    let mut missing = original();
    missing.uid.clear();
    assert!(matches!(
        c.watch_training_run(&missing, deadline()).try_next().await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.watch_training_run(&run, Instant::now()).try_next().await,
        Err(Error::Deadline)
    ));
    assert!(matches!(
        c.stream_training_run_logs(&run, &target(), 10001, false, deadline())
            .try_next()
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.stream_training_run_logs(&run, &LogTarget::default(), 0, false, deadline())
            .try_next()
            .await,
        Err(Error::Invalid(_))
    ));
    let mut huge = file();
    huge.size_bytes = 16 * 1024 * 1024 + 1;
    assert!(matches!(
        c.download_prediction_run_file(&run, MANIFEST, &huge, deadline())
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.download_prediction_run_file(&run, "", &file(), deadline())
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.download_table_snapshot_file(&missing, MANIFEST, &file(), deadline())
            .await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.list_table_snapshot_files(&run, 0, 101).await,
        Err(Error::Invalid(_))
    ));
    assert!(mock.calls.is_empty());
}

#[tokio::test]
async fn a_slow_reader_cannot_consume_buffered_data_past_the_deadline() {
    let mock = Mock::script(
        tokens(),
        vec![stream(vec![line("first"), line("second")], End::Clean)],
    )
    .await;
    let end = Instant::now() + Duration::from_secs(1);
    let mut lines = mock
        .client
        .stream_training_run_logs(&original(), &target(), 0, false, end);
    assert_eq!(lines.try_next().await.unwrap().unwrap().line, "first");
    tokio::time::sleep_until(end.into()).await;
    assert!(matches!(lines.try_next().await, Err(Error::Deadline)));
}

#[tokio::test]
async fn downloads_reject_oversized_chunks_even_with_a_valid_checksum() {
    use sha2::{Digest, Sha256};

    // Exactly 21,846 base64 groups of three zero bytes = 65,538 bytes.
    let bytes = vec![0_u8; 65_538];
    let descriptor = ArtifactFile {
        size_bytes: bytes.len() as u64,
        digest: format!("sha256:{}", hex::encode(Sha256::digest(&bytes))),
        ..Default::default()
    };
    let mock = Mock::script(
        tokens(),
        vec![stream(
            vec![chunk(&descriptor, 0, &"AAAA".repeat(21_846))],
            End::Clean,
        )],
    )
    .await;
    assert!(matches!(
        mock.client
            .download_table_snapshot_file(&original(), MANIFEST, &descriptor, deadline())
            .await,
        Err(Error::ArtifactMismatch)
    ));
}

#[tokio::test]
async fn a_name_only_watch_pins_the_first_uid_and_requires_it_on_reconnect() {
    let mut mock = Mock::script(
        tokens(),
        vec![
            stream(vec![snapshot(), event("MODIFIED", "changed")], End::Clean),
            stream(vec![event("SNAPSHOT", "changed")], End::Clean),
            stream(vec![event("SNAPSHOT", " ")], End::Clean),
        ],
    )
    .await;
    let mut first = mock.client.watch_table_snapshot("run", deadline());
    let event = first.try_next().await.unwrap().unwrap();
    assert_eq!(event.resource.uid, "u");
    assert!(matches!(first.try_next().await, Err(Error::Identity)));
    let request = mock.request("CatalogService/WatchTableSnapshot", "synthetic-ksa");
    assert_eq!(request, json!({"name":"run","namespace":"lab"}));
    let mut reopened = mock
        .client
        .watch_table_snapshot(event.resource.as_option().unwrap(), deadline());
    assert!(matches!(reopened.try_next().await, Err(Error::Identity)));
    assert_eq!(
        mock.request("CatalogService/WatchTableSnapshot", "synthetic-ksa")["uid"],
        "u"
    );
    let mut blank = mock.client.watch_table_snapshot("run", deadline());
    assert!(matches!(blank.try_next().await, Err(Error::Identity)));
    assert!(matches!(
        mock.client
            .watch_table_snapshot("", deadline())
            .try_next()
            .await,
        Err(Error::Invalid(_))
    ));
}

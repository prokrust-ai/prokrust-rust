//! Wire checks for setup, history, activity, diagnostics and license reads.

use prokrust::{
    ActivityReference, DiagnosticScope, Error, ErrorCode, LicenseReportScope, MetricQuery,
    Resource, ResourceKind::*, SnapshotHistory, TokenSource,
};
use serde_json::{Value, json};

use super::{Mock, original, specimen, tokens, wire_spec};

const KSA: &str = "synthetic-ksa";

fn item() -> Value {
    json!({"namespace":"lab","name":"run","uid":"u","resourceVersion":"v007"})
}

#[tokio::test]
async fn resources_use_current_identity_full_specs_and_opaque_pages() {
    let mut replies = vec![
        (
            200,
            json!({"namespace":"lab","name":"default","uid":"setup"})
        );
        6
    ];
    replies.extend(vec![(200, item()); 11]);
    replies.extend(vec![
        (
            200,
            json!({"resources":[item()],"nextPageToken":"next+=/"})
        );
        9
    ]);
    let mut mock = Mock::new(tokens(), replies).await;
    macro_rules! setup {
        ($create:ident,$get:ident, $kind:literal) => {{
            let model = concat!($kind, "Spec");
            assert_eq!(mock.client.$create(specimen(model)).await.unwrap().uid, "setup");
            assert_eq!(mock.request(concat!("CatalogService/Create", $kind), KSA), json!({"namespace":"lab","name":"default","spec":wire_spec(model)}));
            assert_eq!(mock.client.$get().await.unwrap().name, "default");
            assert_eq!(mock.request(concat!("CatalogService/Get", $kind), KSA), json!({"namespace":"lab","name":"default"}));
        }};
    }
    setup!(create_artifact_store, get_artifact_store, "ArtifactStore");
    setup!(
        create_ballista_cluster,
        get_ballista_cluster,
        "BallistaCluster"
    );
    setup!(
        create_prokrust_policy,
        get_prokrust_policy,
        "ProkrustPolicy"
    );
    macro_rules! create {
        ($name:ident, $path:literal, $kind:literal) => {{
            let model = concat!($kind, "Spec");
            assert_eq!(mock.client.$name("run", specimen(model)).await.unwrap().uid, "u");
            assert_eq!(mock.request($path, KSA), json!({"namespace":"lab","name":"run","spec":wire_spec(model)}));
        }};
    }
    create!(
        create_graph_snapshot,
        "CatalogService/CreateGraphSnapshot",
        "GraphSnapshot"
    );
    create!(
        create_snapshot_build,
        "CatalogService/CreateSnapshotBuild",
        "SnapshotBuild"
    );
    create!(
        create_table_snapshot,
        "CatalogService/CreateTableSnapshot",
        "TableSnapshot"
    );
    create!(
        create_training_study,
        "TrainingService/CreateTrainingStudy",
        "TrainingStudy"
    );
    create!(
        create_inference_endpoint,
        "PredictionService/CreateInferenceEndpoint",
        "InferenceEndpoint"
    );
    macro_rules! get {
        ($name:ident, $path:literal) => {{
            assert_eq!(mock.client.$name("run").await.unwrap().resource_version, "v007");
            assert_eq!(mock.request($path, KSA), json!({"namespace":"lab","name":"run"}));
        }};
    }
    get!(get_graph_snapshot, "CatalogService/GetGraphSnapshot");
    get!(get_snapshot_build, "CatalogService/GetSnapshotBuild");
    get!(get_table_snapshot, "CatalogService/GetTableSnapshot");
    get!(get_model, "TrainingService/GetModel");
    get!(get_training_study, "TrainingService/GetTrainingStudy");
    get!(
        get_inference_endpoint,
        "PredictionService/GetInferenceEndpoint"
    );
    macro_rules! list {
        ($name:ident, $path:literal) => {{
            let page = mock.client.$name(500, "opaque+=").await.unwrap();
            assert_eq!(page.resources[0].uid, "u");
            assert_eq!(page.next_page_token, "next+=/");
            assert_eq!(mock.request($path, KSA), json!({"namespace":"lab","pageSize":500, "pageToken":"opaque+="}));
        }};
    }
    list!(list_graph_snapshots, "CatalogService/ListGraphSnapshots");
    list!(list_graphs, "CatalogService/ListGraphs");
    list!(
        list_prediction_queries,
        "CatalogService/ListPredictionQueries"
    );
    list!(list_snapshot_builds, "CatalogService/ListSnapshotBuilds");
    list!(
        list_snapshot_preparations,
        "CatalogService/ListSnapshotPreparations"
    );
    list!(list_table_snapshots, "CatalogService/ListTableSnapshots");
    list!(
        list_inference_endpoints,
        "PredictionService/ListInferenceEndpoints"
    );
    list!(list_models, "TrainingService/ListModels");
    list!(list_training_studies, "TrainingService/ListTrainingStudies");
}

#[tokio::test]
async fn creates_never_retry_and_resource_pages_reject_replacements_or_stalls() {
    let mut foreign = item();
    foreign["namespace"] = json!("other");
    let mock = Mock::new(
        tokens(),
        vec![
            (503, json!({"code":"unavailable"})),
            (200, foreign.clone()),
            (200, json!({"resources":[foreign]})),
            (200, json!({"nextPageToken":"stuck"})),
            (400, json!({"code":"out_of_range"})),
        ],
    )
    .await;
    let client = &mock.client;
    assert!(matches!(
        client.create_training_study("x", specimen("TrainingStudySpec")).await,
        Err(Error::Rpc(e)) if e.code == ErrorCode::Unavailable
    ));
    assert_eq!(mock.calls.len(), 1);
    assert!(matches!(
        client.get_model("run").await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        client.list_models(1, "").await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        client.list_graphs(1, "stuck").await,
        Err(Error::StalledCursor)
    ));
    assert!(matches!(
        client.list_prediction_queries(1, "old").await,
        Err(Error::RestartListing(_))
    ));
    assert!(client.list_inference_endpoints(501, "").await.is_err());
    let mut policy: prokrust::models::ProkrustPolicySpec = specimen("ProkrustPolicySpec");
    policy.admission.graph.nodes_max = i64::MAX;
    assert!(matches!(
        client.create_prokrust_policy(policy).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(mock.calls.len(), 5);
}

fn model() -> Resource {
    let mut model = item();
    model["uid"] = json!("model-uid");
    model["spec"] = json!({"trainingRunRef":{"name":"train","uid":"training-uid"},"artifact":{"digest":"model-artifact"},"trainingResultDigest":"result"});
    serde_json::from_value(model).unwrap()
}

#[tokio::test]
async fn retained_model_reports_are_bound_to_the_training_run_and_both_digests() {
    let report = json!({"manifestDigest":"model-artifact","reportDigest":"result","trainingRunUid":"training-uid","reportJson":"{\"seed\":18446744073709551615}"});
    let mut replies = vec![(200, report.clone())];
    for key in ["manifestDigest", "reportDigest", "trainingRunUid"] {
        let mut changed = report.clone();
        changed[key] = json!("model-uid");
        replies.push((200, changed));
    }
    let mut mock = Mock::new(tokens(), replies).await;
    let report = mock.client.get_model_report(&model()).await.unwrap();
    assert_eq!(report.parse_report::<Value>().unwrap()["seed"], u64::MAX);
    assert_eq!(
        mock.request("TrainingService/GetModelReport", KSA)["uid"],
        "model-uid"
    );
    for _ in 0..3 {
        assert!(matches!(
            mock.client.get_model_report(&model()).await,
            Err(Error::ArtifactMismatch)
        ));
    }
}

#[tokio::test]
async fn history_profile_preview_and_conversion_keep_distinct_owners() {
    let reference = json!({"namespace":"lab","kind":"TableSnapshot","name":"run","uid":"u"});
    let digest = format!("sha256:{}", "a".repeat(64));
    let profile = json!({
        "snapshotRef": reference, "manifestDigest": digest,
        "publishedArtifactDigest": "published", "rowCount":"0", "scope":"FullSnapshot"
    });
    let mut other = profile.clone();
    other["snapshotRef"]["uid"] = json!("wrong");
    let mut mock = Mock::new(tokens(), vec![
        (200, json!({"totalCount":4,"runningCount":1})),
        (200, json!({"totalCount":4,"resources":[item()],"nextPageToken":"more"})),
        (200,profile.clone()), (200,other), (200,profile),
        (200, json!({"manifestDigest":digest,"file":{"index":2},"totalRows":"18446744073709551615"})),
        (200, json!({"manifestDigest":"other","file":{"index":2}})),
        (200, json!({"manifestDigest":digest,"reportDigest":"digest","reportJson":"{}","truncated":true,"totalReports":3})),
        (200, json!({"reportDigest":"failure","reportJson":"{}","totalReports":1})),
        (200, json!({"manifestDigest":"changed","reportDigest":"digest","reportJson":"{}","totalReports":1})),
    ]).await;
    let run = original();
    let counts = mock
        .client
        .list_snapshot_history(TableSnapshot, SnapshotHistory::Parent("events"), 0, "")
        .await
        .unwrap();
    assert_eq!(counts.total_count, 4);
    assert_eq!(
        mock.request("CatalogService/ListSnapshotHistory", KSA),
        json!({"namespace":"lab","snapshotKind":"TableSnapshot","parentName":"events"})
    );
    let orphaned = mock
        .client
        .list_snapshot_history(GraphSnapshot, SnapshotHistory::Orphaned, 100, "before")
        .await
        .unwrap();
    assert_eq!(orphaned.next_page_token, "more");
    assert_eq!(
        mock.request("CatalogService/ListSnapshotHistory", KSA),
        json!({"namespace":"lab","snapshotKind":"GraphSnapshot","orphanedOnly":true,"pageSize":100,"pageToken":"before"})
    );
    let profile = mock.client.get_table_snapshot_profile(&run).await.unwrap();
    assert_eq!(profile.row_count, Some(0));
    assert_eq!(profile.null_count, None);
    assert_eq!(
        mock.request("CatalogService/GetTableSnapshotProfile", KSA)["uid"],
        "u"
    );
    assert!(matches!(
        mock.client.get_table_snapshot_profile(&run).await,
        Err(Error::ArtifactMismatch)
    ));
    mock.request("CatalogService/GetTableSnapshotProfile", KSA);
    let mut stale = item();
    stale["status"] = json!({"publication":{"artifactDigest":"previous"}});
    let stale: Resource = serde_json::from_value(stale).unwrap();
    assert!(matches!(
        mock.client.get_table_snapshot_profile(&stale).await,
        Err(Error::ArtifactMismatch)
    ));
    mock.request("CatalogService/GetTableSnapshotProfile", KSA);
    let preview = mock
        .client
        .preview_table_snapshot(&run, &digest, 2, u64::MAX - 1, 1)
        .await
        .unwrap();
    assert_eq!(preview.total_rows, u64::MAX);
    assert_eq!(
        mock.request("CatalogService/PreviewTableSnapshot", KSA)["rowOffset"],
        (u64::MAX - 1).to_string()
    );
    assert!(matches!(
        mock.client
            .preview_table_snapshot(&run, &digest, 2, 0, 1)
            .await,
        Err(Error::ArtifactMismatch)
    ));
    mock.request("CatalogService/PreviewTableSnapshot", KSA);
    assert!(
        mock.client
            .get_table_snapshot_conversion_report(&run, Some(&digest), 2)
            .await
            .unwrap()
            .truncated
    );
    let request = mock.request("CatalogService/GetTableSnapshotConversionReport", KSA);
    assert_eq!(request["manifestDigest"], digest);
    assert_eq!(request["reportIndex"], 2);
    assert_eq!(
        mock.client
            .get_table_snapshot_conversion_report(&run, None, 0)
            .await
            .unwrap()
            .report_digest,
        "failure"
    );
    assert!(
        mock.request("CatalogService/GetTableSnapshotConversionReport", KSA)
            .get("manifestDigest")
            .is_none()
    );
    assert!(matches!(
        mock.client
            .get_table_snapshot_conversion_report(&run, Some(&digest), 0)
            .await,
        Err(Error::ArtifactMismatch)
    ));
}

#[tokio::test]
async fn activity_pages_keep_root_owner_and_workflow_pins_and_unavailable_nodes() {
    let root = json!({"namespace":"lab","kind":"TrainingRun","name":"run","uid":"u"});
    let workflow = json!({"namespace":"lab","kind":"Workflow","name":"job","uid":"wf"});
    let mut other = workflow.clone();
    other["uid"] = json!("replacement");
    let mut mock = Mock::new(tokens(), vec![
        (200, json!({"roots":[{"id":"run","resourceRef":root},{"id":"forbidden","unavailableReason":"Forbidden"}],"revision":"r1","nextPageToken":"roots+="})),
        (200, json!({"incomplete":true,"nodes":[{"id":"planned"},{"resourceRef":root}],"nextPageToken":"children"})),
        (200, json!({"nodes":[{"id":"execution"}],"workflowRef":workflow,"nextPageToken":"exec-2"})),
        (200, json!({"workflowRef":workflow})),
        (200, json!({"workflowRef":other})),
        (200, json!({"unavailableReason":"WorkflowUnavailable"})),
        (200, json!({"nodes":[{"resourceRef":{"namespace":"other","kind":"Table","name":"t","uid":"tu"}}]})),
        (400, json!({"code":"out_of_range"})),
    ]).await;
    let roots = mock
        .client
        .list_activities(&[TrainingRun], &["Running"], 25, "")
        .await
        .unwrap();
    assert_eq!(roots.revision, "r1");
    assert_eq!(roots.roots[1].unavailable_reason, "Forbidden");
    assert_eq!(
        mock.request("CatalogService/ListActivities", KSA),
        json!({"namespace":"lab","kinds":["TrainingRun"],"states":["Running"],"pageSize":25})
    );
    let owner: &ActivityReference = &roots.roots[0].resource_ref;
    assert!(
        mock.client
            .get_activity(owner, 0, "")
            .await
            .unwrap()
            .incomplete
    );
    assert_eq!(
        mock.request("CatalogService/GetActivity", KSA),
        json!({"rootRef":root})
    );
    let first = mock
        .client
        .get_activity_execution(owner, None, 1, "")
        .await
        .unwrap();
    assert_eq!(
        mock.request("CatalogService/GetActivityExecution", KSA),
        json!({"ownerRef":root,"pageSize":1})
    );
    let pin = first.workflow_ref.as_option();
    mock.client
        .get_activity_execution(owner, pin, 1, &first.next_page_token)
        .await
        .unwrap();
    assert_eq!(
        mock.request("CatalogService/GetActivityExecution", KSA),
        json!({"ownerRef":root,"workflowRef":workflow,"pageToken":"exec-2","pageSize":1})
    );
    assert!(matches!(
        mock.client
            .get_activity_execution(owner, pin, 1, "exec-2")
            .await,
        Err(Error::Identity)
    ));
    assert_eq!(
        mock.client
            .get_activity_execution(owner, None, 0, "")
            .await
            .unwrap()
            .unavailable_reason,
        "WorkflowUnavailable"
    );
    assert!(matches!(
        mock.client.get_activity(owner, 1, "children").await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        mock.client.list_activities(&[], &[], 0, "expired").await,
        Err(Error::RestartListing(_))
    ));
}

#[tokio::test]
async fn diagnostics_preserve_revision_zero_optional_bounds_cursors_and_resync() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ksa");
    std::fs::write(&file, "first").unwrap();
    let summary = json!({"resourceUid":"u","trainingRunUid":"u","attemptUid":"attempt-1","stateToken":"s/+=","revision":"0"});
    let mut cached = summary.clone();
    cached["notModified"] = json!(true);
    let mut mock = Mock::new(TokenSource::file(&file), vec![
        (200,summary),(200,cached),
        (200, json!({"resourceUid":"u","attemptUid":"attempt-1","revision":"18446744073709551615","cursor":"series+=","series":[{"key":"loss","points":[{"optimizerStep":"0","value":0}]}]})),
        (200, json!({"resourceUid":"u","attemptUid":"attempt-1","resync":true})),
        (200, json!({"resourceUid":"u","attemptUid":"attempt-1","cursor":"poll","events":[{"sequence":"18446744073709551615"}]})),
        (200, json!({"resourceUid":"u","attemptUid":"attempt-1","cursor":"poll"})),
        (200, json!({"resourceUid":"u","attemptUid":"attempt-1","hasMore":true,"cursor":"export/+=","jsonl":"{\"epoch\":1}\n"})),
        (200, json!({"resourceUid":"u","attemptUid":"attempt-1","resync":true})),
    ]).await;
    let run = original();
    let scope = DiagnosticScope::training_run(&run);
    let current = mock
        .client
        .get_training_diagnostics_summary(scope, None)
        .await
        .unwrap();
    let initial = mock.request("TrainingService/GetTrainingDiagnosticsSummary", "first");
    assert_eq!(
        initial,
        json!({"scope":{"resourceKind":"TrainingRun","namespace":"lab","name":"run","uid":"u"}})
    );
    let pinned = scope.attempt(&current.attempt_uid);
    std::fs::write(&file, "second").unwrap();
    assert!(
        mock.client
            .get_training_diagnostics_summary(pinned, Some(&current))
            .await
            .unwrap()
            .not_modified
    );
    let conditional = mock.request("TrainingService/GetTrainingDiagnosticsSummary", "second");
    assert_eq!(conditional["scope"]["attemptUid"], "attempt-1");
    assert_eq!(conditional["ifRevision"], "0");
    assert_eq!(conditional["ifStateToken"], "s/+=");
    let query = MetricQuery {
        keys: &["loss"],
        axis: "step",
        from: Some(0),
        to: Some(u64::MAX),
        max_points: 2000,
    };
    let series = mock
        .client
        .get_training_metric_series(pinned, &query, "")
        .await
        .unwrap();
    assert_eq!(series.revision, u64::MAX);
    assert_eq!(series.series[0].points[0].optimizer_step, Some(0));
    let request = mock.request("TrainingService/GetTrainingMetricSeries", "second");
    assert_eq!(request["from"], "0");
    assert_eq!(request["to"], u64::MAX.to_string());
    assert_eq!(request["metricKeys"], json!(["loss"]));
    assert!(
        mock.client
            .get_training_metric_series(pinned, &query, &series.cursor)
            .await
            .unwrap()
            .resync
    );
    assert_eq!(
        mock.request("TrainingService/GetTrainingMetricSeries", "second")["cursor"],
        "series+="
    );
    let events = mock
        .client
        .get_training_diagnostic_events(pinned, 200, "")
        .await
        .unwrap();
    assert_eq!(events.events[0].sequence, u64::MAX);
    assert_eq!(
        mock.request("TrainingService/GetTrainingDiagnosticEvents", "second")["limit"],
        200
    );
    let idle = mock
        .client
        .get_training_diagnostic_events(pinned, 200, &events.cursor)
        .await
        .unwrap();
    assert!(!idle.has_more);
    assert_eq!(
        mock.request("TrainingService/GetTrainingDiagnosticEvents", "second")["cursor"],
        "poll"
    );
    let page = mock
        .client
        .export_training_diagnostics(pinned, "")
        .await
        .unwrap();
    assert_eq!(page.jsonl, "{\"epoch\":1}\n");
    assert!(page.has_more);
    mock.request("TrainingService/ExportTrainingDiagnostics", "second");
    assert!(
        mock.client
            .export_training_diagnostics(pinned, &page.cursor)
            .await
            .unwrap()
            .resync
    );
    assert_eq!(
        mock.request("TrainingService/ExportTrainingDiagnostics", "second")["cursor"],
        "export/+="
    );
    assert!(mock.calls.is_empty());
}

#[tokio::test]
async fn model_diagnostics_reject_replaced_resources_attempts_and_stuck_pages() {
    let mut mock = Mock::new(tokens(), vec![
        (200, json!({"resourceUid":"model-uid","trainingRunUid":"training-uid","attemptUid":"a1","stateToken":"state"})),
        (200, json!({"resourceUid":"model-uid","trainingRunUid":"different","attemptUid":"a1"})),
        (200, json!({"resourceUid":"model-uid","attemptUid":"a2"})),
        (200, json!({"resourceUid":"replacement","attemptUid":"a1"})),
        (200, json!({"resourceUid":"model-uid","attemptUid":"a1","hasMore":true,"cursor":"same"})),
    ]).await;
    let item = model();
    let scope = DiagnosticScope::model(&item);
    let summary = mock
        .client
        .get_training_diagnostics_summary(scope, None)
        .await
        .unwrap();
    assert_eq!(
        mock.request("TrainingService/GetTrainingDiagnosticsSummary", KSA)["scope"]["resourceKind"],
        "Model"
    );
    let pinned = scope.attempt(&summary.attempt_uid);
    assert!(matches!(
        mock.client
            .get_training_diagnostics_summary(pinned, None)
            .await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        mock.client
            .get_training_diagnostic_events(pinned, 0, "")
            .await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        mock.client.export_training_diagnostics(pinned, "").await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        mock.client
            .export_training_diagnostics(pinned, "same")
            .await,
        Err(Error::StalledCursor)
    ));
}

#[tokio::test]
async fn license_reads_require_explicit_scope_and_preserve_the_status_snapshot() {
    let ns = "LICENSE_REPORT_SCOPE_NAMESPACE";
    let installation = "LICENSE_REPORT_SCOPE_INSTALLATION";
    let workload = json!({"namespace":"lab","name":"run","uid":"u","kind":"TrainingRun"});
    let mut mock = Mock::new(tokens(), vec![
        (200, json!({"status":{"namespace":"lab","scope":ns,"snapshotId":"s1","stale":true}})),
        (200, json!({"namespace":"lab","scope":ns,"workloads":[workload],"snapshotId":"s1","nextPageToken":"abc/+="})),
        (409, json!({"code":"aborted","message":"report changed"})),
        (200, json!({"status":{"scope":installation,"snapshotId":"s2"}})),
        (200, json!({"scope":installation,"workloads":[workload],"snapshotId":"s2"})),
        (200, json!({"uid":"admin","resourceVersion":"v-1","ready":false})),
        (403, json!({"code":"permission_denied"})),
        (200, json!({"status":{"scope":installation,"snapshotId":"s3"}})),
        (200, json!({"namespace":"lab","scope":ns,"snapshotId":"changed"})),
    ]).await;
    let status = mock
        .client
        .get_license_status(LicenseReportScope::Namespace)
        .await
        .unwrap();
    assert!(status.status.stale);
    assert_eq!(
        mock.request("LicensingService/GetLicenseStatus", KSA),
        json!({"namespace":"lab","scope":ns})
    );
    let page = mock
        .client
        .list_license_workloads(
            LicenseReportScope::Namespace,
            500,
            "",
            &status.status.snapshot_id,
        )
        .await
        .unwrap();
    assert_eq!(
        mock.request("LicensingService/ListLicenseWorkloads", KSA),
        json!({"namespace":"lab","scope":ns,"expectedSnapshotId":"s1","pageSize":500})
    );
    assert!(matches!(mock.client
            .list_license_workloads(LicenseReportScope::Namespace, 500, &page.next_page_token, &page.snapshot_id)
            .await, Err(Error::RestartListing(e)) if e.code == ErrorCode::Aborted));
    assert_eq!(
        mock.request("LicensingService/ListLicenseWorkloads", KSA)["pageToken"],
        "abc/+="
    );
    mock.client
        .get_license_status(LicenseReportScope::Installation)
        .await
        .unwrap();
    assert_eq!(
        mock.request("LicensingService/GetLicenseStatus", KSA),
        json!({"scope":installation})
    );
    mock.client
        .list_license_workloads(LicenseReportScope::Installation, 0, "", "s2")
        .await
        .unwrap();
    assert_eq!(
        mock.request("LicensingService/ListLicenseWorkloads", KSA),
        json!({"scope":installation,"expectedSnapshotId":"s2"})
    );
    mock.client
        .get_license_activation(LicenseReportScope::Installation)
        .await
        .unwrap();
    assert_eq!(
        mock.request("LicensingService/GetLicenseActivation", KSA),
        json!({})
    );
    assert!(matches!(
        mock.client.get_license_activation(LicenseReportScope::Installation).await,
        Err(Error::Rpc(e)) if e.code == ErrorCode::PermissionDenied
    ));
    assert!(matches!(
        mock.client
            .get_license_status(LicenseReportScope::Namespace)
            .await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        mock.client
            .list_license_workloads(LicenseReportScope::Namespace, 0, "", "s1")
            .await,
        Err(Error::Identity)
    ));
    assert_eq!(mock.calls.len(), 3);
}

#[tokio::test]
async fn invalid_scopes_bounds_and_targets_are_rejected_before_io() {
    let mock = Mock::new(tokens(), vec![]).await;
    let client = &mock.client;
    let run = original();
    let scope = DiagnosticScope::training_run(&run);
    let pinned = scope.attempt("a1");
    let query = MetricQuery {
        keys: &["a"],
        axis: "epoch",
        from: Some(1),
        to: Some(0),
        ..Default::default()
    };
    assert!(
        client
            .get_training_metric_series(pinned, &query, "")
            .await
            .is_err()
    );
    assert!(
        client
            .get_training_diagnostic_events(scope, 0, "")
            .await
            .is_err()
    );
    assert!(
        client
            .get_training_diagnostic_events(pinned, 201, "")
            .await
            .is_err()
    );
    assert!(client.export_training_diagnostics(scope, "").await.is_err());
    assert!(
        client
            .list_snapshot_history(Graph, SnapshotHistory::Orphaned, 0, "")
            .await
            .is_err()
    );
    assert!(
        client
            .list_snapshot_history(TableSnapshot, SnapshotHistory::Parent(""), 1, "")
            .await
            .is_err()
    );
    assert!(
        client
            .list_snapshot_history(GraphSnapshot, SnapshotHistory::Orphaned, 101, "")
            .await
            .is_err()
    );
    assert!(client.list_activities(&[], &[], 201, "").await.is_err());
    assert!(
        client
            .get_table_snapshot_conversion_report(&run, Some(""), 0)
            .await
            .is_err()
    );
    assert!(
        client
            .get_activity(&ActivityReference::default(), 0, "")
            .await
            .is_err()
    );
    assert!(
        client
            .get_license_status(LicenseReportScope::Unspecified)
            .await
            .is_err()
    );
    assert!(
        client
            .get_license_activation(LicenseReportScope::Namespace)
            .await
            .is_err()
    );
    assert!(
        client
            .list_license_workloads(LicenseReportScope::Namespace, 501, "", "")
            .await
            .is_err()
    );
    assert!(mock.calls.is_empty());
}

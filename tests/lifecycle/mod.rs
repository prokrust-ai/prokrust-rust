//! Verify lifecycle requests at the HTTPS boundary. No Kubernetes mutations.
use std::collections::BTreeMap;

use prokrust::{
    ConnectionType, Error, ErrorCode, Resource, ResourceKind::*, v1alpha1::CancellationDisposition,
};
use serde_json::{Value, json};

use super::{Mock, original, specimen, tokens, wire_spec};
use prokrust::models::{RetryResources, TableSpec};

const KSA: &str = "synthetic-ksa";

fn identity(version: &str) -> Value {
    json!({"namespace":"lab","name":"run","uid":"u","resourceVersion":version})
}

fn accepted() -> Value {
    json!({"resource":identity("007"),"deletionRequested":true})
}

#[tokio::test]
async fn full_replacements_and_cancellations_use_exact_observed_version() {
    let mut replies = vec![(200, identity("next")); 12];
    replies.push((
        200,
        json!({"resource":identity("007"),"disposition":"CANCELLATION_DISPOSITION_TOO_LATE"}),
    ));
    let mut mock = Mock::new(tokens(), replies).await;
    let run = original();
    macro_rules! update {
        ($method:ident, $path:literal, $model:literal) => {{
            let result = mock.client.$method(&run, specimen($model)).await.unwrap();
            assert_eq!(result.resource_version, "next");
            let mut expected = identity("007");
            expected["spec"] = wire_spec($model);
            assert_eq!(mock.request($path, KSA), expected);
        }};
    }
    update!(
        update_ballista_cluster,
        "CatalogService/UpdateBallistaCluster",
        "BallistaClusterSpec"
    );
    update!(update_graph, "CatalogService/UpdateGraph", "GraphSpec");
    update!(
        update_prediction_query,
        "CatalogService/UpdatePredictionQuery",
        "PredictionQuerySpec"
    );
    update!(
        update_prokrust_policy,
        "CatalogService/UpdateProkrustPolicy",
        "ProkrustPolicySpec"
    );
    update!(update_table, "CatalogService/UpdateTable", "TableSpec");
    update!(
        update_inference_endpoint,
        "PredictionService/UpdateInferenceEndpoint",
        "InferenceEndpointSpec"
    );
    macro_rules! cancel {
        ($method:ident,$path:literal) => {{
            assert_eq!(mock.client.$method(&run).await.unwrap().uid, "u");
            assert_eq!(mock.request($path, KSA), identity("007"));
        }};
    }
    cancel!(cancel_graph_snapshot, "CatalogService/CancelGraphSnapshot");
    cancel!(cancel_table_snapshot, "CatalogService/CancelTableSnapshot");
    cancel!(
        cancel_snapshot_preparation,
        "CatalogService/CancelSnapshotPreparation"
    );
    cancel!(cancel_training_run, "TrainingService/CancelTrainingRun");
    cancel!(cancel_training_study, "TrainingService/CancelTrainingStudy");
    cancel!(
        cancel_prediction_run,
        "PredictionService/CancelPredictionRun"
    );
    let result = mock.client.cancel_snapshot_build(&run).await.unwrap();
    assert_eq!(
        result.disposition.as_known(),
        Some(CancellationDisposition::TooLate)
    );
    assert_eq!(
        mock.request("CatalogService/CancelSnapshotBuild", KSA),
        identity("007")
    );
}

#[tokio::test]
async fn titles_are_explicit_and_conflicts_require_refresh() {
    let mut mock = Mock::new(tokens(),vec![
        (200,identity("v/new+001")),
        (200,identity("v/new+002")),
        (409,json!({"code":"aborted","message":"refresh the resource"})),
        (200,json!({"namespace":"lab","name":"run","uid":"replacement","resourceVersion":"next"})),
    ]).await;
    let run = original();
    let titled = mock
        .client
        .set_resource_title(TrainingRun, &run, "  Readings  ")
        .await
        .unwrap();
    let request = mock.request("CatalogService/SetResourceTitle", KSA);
    assert_eq!(request["title"], "Readings");
    assert_eq!(request["kind"], "TrainingRun");
    mock.client
        .set_resource_title(TrainingRun, &titled, "")
        .await
        .unwrap();
    let clear = mock.request("CatalogService/SetResourceTitle", KSA);
    assert_eq!(clear.get("title"), Some(&json!("")));
    assert_eq!(clear["resourceVersion"], "v/new+001");
    assert!(
        matches!(mock.client.update_graph(&run,specimen("GraphSpec")).await, Err(Error::Rpc(e)) if e.code == ErrorCode::Aborted)
    );
    assert!(matches!(
        mock.client.cancel_prediction_run(&run).await,
        Err(Error::Identity)
    ));
    assert_eq!(mock.calls.len(), 2);
}

#[tokio::test]
async fn ordinary_deletes_never_request_cascades_and_provider_response_can_omit_resource() {
    let mut replies = vec![(200, accepted()); 15];
    replies.push((200, json!({"deletionRequested":true})));
    let mut mock = Mock::new(tokens(), replies).await;
    let run = original();
    macro_rules! remove {
        ($method:ident,$path:literal) => {{
            assert!(mock.client.$method(&run).await.unwrap().deletion_requested);
            assert_eq!(mock.request($path, KSA), identity("007"));
        }};
    }
    remove!(delete_artifact_store, "CatalogService/DeleteArtifactStore");
    remove!(
        delete_ballista_cluster,
        "CatalogService/DeleteBallistaCluster"
    );
    remove!(delete_graph, "CatalogService/DeleteGraph");
    remove!(delete_graph_snapshot, "CatalogService/DeleteGraphSnapshot");
    remove!(
        delete_prediction_query,
        "CatalogService/DeletePredictionQuery"
    );
    remove!(
        delete_prokrust_policy,
        "CatalogService/DeleteProkrustPolicy"
    );
    remove!(delete_snapshot_build, "CatalogService/DeleteSnapshotBuild");
    remove!(
        delete_snapshot_preparation,
        "CatalogService/DeleteSnapshotPreparation"
    );
    remove!(delete_table, "CatalogService/DeleteTable");
    remove!(delete_table_snapshot, "CatalogService/DeleteTableSnapshot");
    remove!(
        delete_inference_endpoint,
        "PredictionService/DeleteInferenceEndpoint"
    );
    remove!(
        delete_prediction_run,
        "PredictionService/DeletePredictionRun"
    );
    remove!(delete_model, "TrainingService/DeleteModel");
    remove!(delete_training_run, "TrainingService/DeleteTrainingRun");
    remove!(delete_training_study, "TrainingService/DeleteTrainingStudy");
    let kind = ConnectionType {
        api_version: "sources.example/v1".into(),
        kind: "ExampleConnection".into(),
        ..Default::default()
    };
    let result = mock
        .client
        .delete_source_connection(&kind, &run)
        .await
        .unwrap();
    assert!(result.deletion_requested);
    assert!(!result.resource.is_set());
    let mut expected = identity("007");
    expected["type"] = json!(kind);
    assert_eq!(
        mock.request("ProviderCatalogService/DeleteSourceConnection", KSA),
        expected
    );
}

fn query_review() -> Value {
    json!({"resource":identity("fresh/009"),"allowed":false,"permissionsKnown":true,
    "queryCascade":{"allowed":true,"permissionsKnown":true,"children":[
        {"kind":"Model","name":"model","uid":"m1"},
        {"kind":"TrainingRun","name":"train","uid":"t1"}
    ]}})
}

fn study_review() -> Value {
    json!({"resource":identity("fresh/010"),"allowed":true,"permissionsKnown":true,
    "studyChildren":{"allowed":true,"permissionsKnown":true,"children":[
        {"kind":"TrainingRun","name":"trial","uid":"trial-id"}
    ]}})
}

#[tokio::test]
async fn query_cascade_freezes_reviewed_version_children_and_id_for_explicit_replay() {
    let mut mock = Mock::new(
        tokens(),
        vec![
            (200, query_review()),
            (503, json!({"code":"unavailable"})),
            (200, accepted()),
        ],
    )
    .await;
    let review = mock
        .client
        .review_deletion(PredictionQuery, &original())
        .await
        .unwrap();
    assert!(!review.details().allowed);
    assert_eq!(review.resource().resource_version, "fresh/009");
    assert_eq!(
        mock.request("CatalogService/ReviewDeletion", KSA),
        json!({"namespace":"lab","kind":"PredictionQuery","name":"run","uid":"u"})
    );
    let intent = review.into_cascade("request-01").unwrap();
    assert!(mock.calls.is_empty());
    assert!(
        matches!(intent.submit().await, Err(Error::Rpc(e)) if e.code == ErrorCode::Unavailable)
    );
    let request = mock.request("CatalogService/DeletePredictionQuery", KSA);
    let mut expected = identity("fresh/009");
    expected["queryCascade"] =
        json!({"requestId":"request-01","children":query_review()["queryCascade"]["children"]});
    assert_eq!(request, expected);
    assert!(mock.calls.is_empty());
    assert!(intent.submit().await.unwrap().deletion_requested);
    assert_eq!(
        mock.request("CatalogService/DeletePredictionQuery", KSA),
        request
    );
}

#[tokio::test]
async fn study_children_require_an_independent_approval_and_the_exact_inventory() {
    let mut mock = Mock::new(tokens(), vec![(200, study_review()), (200, accepted())]).await;
    let review = mock
        .client
        .review_deletion(TrainingStudy, &original())
        .await
        .unwrap();
    let intent = review.into_cascade("request-02").unwrap();
    assert!(intent.request().study_children.is_set());
    intent.submit().await.unwrap();
    mock.request("CatalogService/ReviewDeletion", KSA);
    let request = mock.request("TrainingService/DeleteTrainingStudy", KSA);
    let mut expected = identity("fresh/010");
    expected["studyChildren"] =
        json!({"requestId":"request-02","children":study_review()["studyChildren"]["children"]});
    assert_eq!(request, expected);
}

#[tokio::test]
async fn incomplete_or_denied_reviews_never_issue_deletes() {
    let mut reviews = Vec::new();
    for (key, value) in [
        ("/permissionsKnown", json!(false)),
        ("/queryCascade/permissionsKnown", json!(false)),
        ("/queryCascade/allowed", json!(false)),
        ("/queryCascade/children", json!([])),
        ("/queryCascade/children/1/uid", json!("m1")),
        ("/queryCascade/children/0/kind", json!("Graph")),
        ("/queryCascade/children/1/name", json!("")),
    ] {
        let mut value_review = query_review();
        *value_review.pointer_mut(key).unwrap() = value;
        reviews.push((PredictionQuery, value_review));
    }
    let mut blocked = query_review();
    blocked["queryCascade"]["blockers"] =
        json!([{"kind":"InferenceEndpoint","name":"live","uid":"live-id"}]);
    reviews.push((PredictionQuery, blocked));
    let mut resuming = query_review();
    resuming["resource"]["annotations"]["ml.prokrust.ai/query-cascade"] = json!(
        json!({
            "queryUid":"u","requestId":"request-01","children":[]
        })
        .to_string()
    );
    reviews.push((PredictionQuery, resuming));
    let mut managed = study_review();
    managed["managed"] = json!(true);
    reviews.push((TrainingStudy, managed));
    let mut denied = study_review();
    denied["allowed"] = json!(false);
    reviews.push((TrainingStudy, denied));
    let mut wrong_type = study_review();
    wrong_type["studyChildren"]["children"][0]["kind"] = json!("PredictionRun");
    reviews.push((TrainingStudy, wrong_type));
    for (kind, field, mut value, count) in [
        (TrainingStudy, "studyChildren", study_review(), 17),
        (PredictionQuery, "queryCascade", query_review(), 513),
    ] {
        value[field]["children"] = Value::Array((0..count).map(|i|
            json!({"kind":"TrainingRun","name":format!("r-{i}"),"uid":format!("u-{i}")})
        ).collect());
        reviews.push((kind, value));
    }
    let mut mock = Mock::new(
        tokens(),
        reviews
            .iter()
            .map(|(_, response)| (200, response.clone()))
            .collect(),
    )
    .await;
    for (kind, _) in reviews {
        let review = mock
            .client
            .review_deletion(kind, &original())
            .await
            .unwrap();
        assert!(review.into_cascade("request-01").is_err());
        mock.request("CatalogService/ReviewDeletion", KSA);
    }
    assert!(mock.calls.is_empty());
}

#[tokio::test]
async fn retry_returns_a_new_build_for_exactly_one_snapshot_and_request() {
    let build = json!({
        "namespace":"lab","name":"build-abc","uid":"new","resourceVersion":"v1",
        "spec":{"request":{"requestId":"attempt-01","snapshotRef":{"kind":"TableSnapshot","name":"run","uid":"u"}}}
    });
    let mut foreign = build.clone();
    foreign["spec"]["request"]["snapshotRef"]["uid"] = json!("changed");
    let mut wrong_id = build.clone();
    wrong_id["spec"]["request"]["requestId"] = json!("attempt-02");
    let mut mock = Mock::new(
        tokens(),
        vec![(200, build), (200, foreign), (200, wrong_id)],
    )
    .await;
    let mut source = original();
    source.resource_version.clear();
    let result = mock
        .client
        .retry_snapshot(
            TableSnapshot,
            &source,
            "attempt-01",
            Some(RetryResources {
                requests: Some(BTreeMap::from([("cpu".into(), "500m".into())])),
                ..Default::default()
            }),
            Some("standard"),
        )
        .await
        .unwrap();
    assert_eq!(result.name, "build-abc");
    let request = mock.request("CatalogService/RetrySnapshot", KSA);
    assert_eq!(
        request,
        json!({"namespace":"lab","kind":"TableSnapshot","name":"run","uid":"u",
        "requestId":"attempt-01","resources":{"requests":{"cpu":"500m"}},"placementTemplateRef":{"name":"standard"}})
    );
    for _ in 0..2 {
        assert!(matches!(
            mock.client
                .retry_snapshot(TableSnapshot, &source, "attempt-01", None, None)
                .await,
            Err(Error::Identity)
        ));
        let request = mock.request("CatalogService/RetrySnapshot", KSA);
        assert!(request.get("resources").is_none());
        assert!(request.get("placementTemplateRef").is_none());
    }
}

fn preparation() -> Resource {
    let mut value = identity("pre/001");
    value["status"] = json!({"phase":"Failed","observedCommandSequence":4,
        "tables":{
            "events":{"phase":"Failed","lastBuildRef":{"name":"build-a","uid":"a","ordinal":2}},
            "reused":{"phase":"Failed","reused":true,"lastBuildRef":{"name":"build-b","uid":"b","ordinal":1}}
        },
        "graphSnapshot":{"phase":"Failed","lastBuildRef":{"name":"build-g","uid":"g","ordinal":1}}
    });
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn preparation_retry_pins_sequence_builds_and_overrides_on_explicit_replay() {
    let mut mock = Mock::new(
        tokens(),
        vec![(503, json!({"code":"unavailable"})), (200, identity("v2"))],
    )
    .await;
    let command = mock
        .client
        .preparation_retry(
            &preparation(),
            "command-01",
            &["events", "$graph"],
            BTreeMap::from([(
                "events".into(),
                RetryResources {
                    limits: Some(BTreeMap::from([("cpu".into(), "2".into())])),
                    ..Default::default()
                },
            )]),
        )
        .unwrap();
    assert_eq!(command.request().sequence, 5);
    assert!(mock.calls.is_empty());
    assert!(
        matches!(mock.client.retry_snapshot_preparation(&command).await,Err(Error::Rpc(e)) if e.code==ErrorCode::Unavailable)
    );
    assert_eq!(mock.calls.len(), 1);
    let expected = json!({"namespace":"lab","name":"run","uid":"u","resourceVersion":"pre/001",
        "sequence":"5","commandId":"command-01","failedBuildRefs":[
            {"name":"build-a","uid":"a","ordinal":2},{"name":"build-g","uid":"g","ordinal":1}],
        "resourceOverrides":{"events":{"limits":{"cpu":"2"}}}});
    assert_eq!(
        mock.request("CatalogService/RetrySnapshotPreparation", KSA),
        expected
    );
    let updated = mock
        .client
        .retry_snapshot_preparation(&command)
        .await
        .unwrap();
    assert_eq!(updated.resource_version, "v2");
    assert_eq!(
        mock.request("CatalogService/RetrySnapshotPreparation", KSA),
        expected
    );
}

#[tokio::test]
async fn invalid_mutations_and_unobserved_retries_are_local_failures() {
    let mock = Mock::new(tokens(), vec![]).await;
    let client = &mock.client;
    let run = original();
    for invalid in [
        Resource {
            resource_version: " ".into(),
            ..original()
        },
        Resource {
            uid: String::new(),
            ..original()
        },
        Resource {
            namespace: "different".into(),
            ..original()
        },
        Resource {
            deletion_timestamp: "2026-01-01T00:00:00Z".into(),
            ..original()
        },
    ] {
        assert!(client.cancel_training_run(&invalid).await.is_err());
        assert!(client.delete_graph(&invalid).await.is_err());
        assert!(
            client
                .update_prediction_query(&invalid, specimen("PredictionQuerySpec"))
                .await
                .is_err()
        );
    }
    for title in ["invalid\nline", "invalid\u{2028}line", &"x".repeat(121)] {
        assert!(client.set_resource_title(Table, &run, title).await.is_err());
    }
    assert!(
        client
            .set_resource_title(ArtifactStore, &run, "title")
            .await
            .is_err()
    );
    let mut invalid: TableSpec = specimen("TableSpec");
    invalid.source.connection_name.clear();
    assert!(client.update_table(&run, invalid).await.is_err());
    assert!(
        client
            .retry_snapshot(
                TableSnapshot,
                &run,
                "attempt-01",
                Some(RetryResources::default()),
                None
            )
            .await
            .is_err()
    );
    for invalid in ["short", "UPPERCASE", "invalid_id"] {
        assert!(
            client
                .retry_snapshot(TableSnapshot, &run, invalid, None, None)
                .await
                .is_err()
        );
    }
    assert!(
        client
            .retry_snapshot(Graph, &run, "attempt-01", None, None)
            .await
            .is_err()
    );
    for aliases in [
        vec![],
        vec!["missing"],
        vec!["reused"],
        vec!["events", "events"],
    ] {
        assert!(
            client
                .preparation_retry(&preparation(), "command-01", &aliases, BTreeMap::new())
                .is_err()
        );
    }
    assert!(
        client
            .preparation_retry(
                &preparation(),
                "command-01",
                &["events"],
                BTreeMap::from([("$graph".into(), RetryResources::default())])
            )
            .is_err()
    );
    assert!(mock.calls.is_empty());
}

#[tokio::test]
async fn deletes_require_acknowledgement_and_cannot_mix_review_types() {
    let mut mixed = query_review();
    mixed["studyChildren"] = study_review()["studyChildren"].clone();
    let mock = Mock::new(
        tokens(),
        vec![
            (
                200,
                json!({"resource":identity("007"),"deletionRequested":false}),
            ),
            (200, json!({})),
            (200, mixed.clone()),
            (200, mixed),
            (200, query_review()),
            (200, json!({"resource":identity("fresh/009")})),
        ],
    )
    .await;
    let kind = ConnectionType {
        api_version: "sources.example/v1".into(),
        kind: "ExampleConnection".into(),
        ..Default::default()
    };
    let client = &mock.client;
    assert!(matches!(
        client.delete_graph(&original()).await,
        Err(Error::InvalidResponse(_))
    ));
    assert!(matches!(
        client.delete_source_connection(&kind, &original()).await,
        Err(Error::InvalidResponse(_))
    ));
    for kind in [PredictionQuery, TrainingStudy] {
        assert!(matches!(
            client.review_deletion(kind, &original()).await,
            Err(Error::InvalidResponse(_))
        ));
    }
    let intent = client
        .review_deletion(PredictionQuery, &original())
        .await
        .unwrap()
        .into_cascade("request-01")
        .unwrap();
    assert!(matches!(
        intent.submit().await,
        Err(Error::InvalidResponse(_))
    ));
}

#[tokio::test]
async fn persisted_intents_require_the_original_request_id_and_identity() {
    let mut query = query_review();
    query["resource"]["annotations"]["ml.prokrust.ai/query-cascade"] = json!(
        json!({
            "queryUid":"u","requestId":"saved-01","reviewedResourceVersion":"original",
            "children":query["queryCascade"]["children"]
        })
        .to_string()
    );
    let mut study = study_review();
    study["resource"]["spec"]["control"]["deleteChildren"] = json!({
        "studyUid":"u","requestId":"saved-01","reviewedResourceVersion":"original",
        "children":[{"name":"trial","uid":"trial-id"}]
    });
    for (kind, response) in [(PredictionQuery, query), (TrainingStudy, study)] {
        let mock = Mock::new(tokens(), vec![(200, response); 2]).await;
        let review = mock
            .client
            .review_deletion(kind, &original())
            .await
            .unwrap();
        assert!(review.into_cascade("changed-01").is_err());
        let review = mock
            .client
            .review_deletion(kind, &original())
            .await
            .unwrap();
        if kind == PredictionQuery {
            assert!(
                mock.client
                    .delete_prediction_query(review.resource())
                    .await
                    .is_err()
            );
        } else {
            assert!(
                mock.client
                    .delete_training_study(review.resource())
                    .await
                    .is_err()
            );
        }
        assert!(review.into_cascade("saved-01").is_ok());
        assert_eq!(mock.calls.len(), 2);
    }
}

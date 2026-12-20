//! Exercise the shipped example over Connect JSON and check provider wire boundaries.
use std::time::{Duration, Instant};

use prokrust::{ConnectionType, Error, models::*, v1alpha1::CreateSourceConnectionRequest};
use serde_json::{Value, json};

use super::{Mock, original, resource, specimen, tokens};

#[path = "../../examples/prepare_synthetic.rs"]
mod example;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn provider_request(mock: &mut Mock, method: &str) -> Value {
    mock.request(&format!("ProviderCatalogService/{method}"), "synthetic-ksa")
}

fn catalog_request(mock: &mut Mock, method: &str, name: &str) -> Value {
    let request = mock.request(&format!("CatalogService/{method}"), "synthetic-ksa");
    assert_eq!(request["name"], name);
    request
}

#[tokio::test]
async fn synthetic_example_discovers_types_pins_uids_and_waits_for_current_inputs() {
    let fixture: Value = serde_json::from_str(include_str!("synthetic.json")).unwrap();
    let kind = json!({"apiVersion":"sources.prokrust.ai/v1beta1","kind":"SyntheticConnection"});
    let providers = json!({"providers":[{
        "id":"prokrust.ai/synthetic","enabled":true,
        "connections":[{"type":kind}],
        "selectors":[{"schemaVersion":"older"},{"schemaVersion":"v1","defaultForNew":true}],
        "capabilities":["probe","browse","inspect"]
    }]});
    let connection = |observed| {
        json!({
            "namespace":"lab","name":"fixture","uid":"source-uid","generation":"2",
            "status":{"conditions":[
                {"type":"RuntimeReady","status":"True","observedGeneration":2},
                {"type":"AcceptingNewScans","status":"True","observedGeneration":2},
                {"type":"ArtifactAccessReady","status":"True","observedGeneration":observed}
            ]}
        })
    };
    let mut replies = vec![
        (200, providers),
        (200, connection(1)),
        (200, connection(1)),
        (200, connection(2)),
        (200, json!({"responseJson":"eyJ1c2FibGUiOnRydWV9"})),
        (
            200,
            json!({"responseJson":"eyJlbnRyaWVzIjpbeyJzZWxlY3RhYmxlIjp0cnVlfV19"}),
        ),
        (
            200,
            json!({"responseJson":"eyJtZXRhZGF0YSI6eyJlc3RpbWF0ZWRSb3dzIjoiMTI4In19"}),
        ),
    ];
    let inputs = [
        ("events", "Table"),
        ("reference", "Table"),
        ("event-graph", "Graph"),
        ("predict-reading", "PredictionQuery"),
        ("event-data", "SnapshotPreparation"),
    ];
    for (name, _) in inputs {
        if name == "event-data" {
            replies.push((
                200,
                json!({"namespace":"lab","name":name,"status":{"advisory":true}}),
            ));
        }
        for observed in [0, 1, 2] {
            let mut input = resource(&format!("uid-{name}"), "Ready", observed);
            input["name"] = json!(name);
            replies.push((200, input));
        }
    }
    let mut mock = Mock::new(tokens(), replies).await;
    example::prepare(&mock.client, deadline()).await.unwrap();

    provider_request(&mut mock, "ListConnectorProviders");
    let create = provider_request(&mut mock, "CreateSourceConnection");
    assert_eq!(create["type"], kind);
    assert_eq!(create["name"], "fixture");
    let request: CreateSourceConnectionRequest = serde_json::from_value(create).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&request.spec_json).unwrap(),
        json!({"seed":42,"partitions":2,"rowsPerPartition":64})
    );
    for _ in 0..2 {
        assert_eq!(
            provider_request(&mut mock, "GetSourceConnection"),
            json!({"namespace":"lab","type":kind,"name":"fixture"})
        );
    }
    for method in [
        "ProbeSourceConnection",
        "BrowseConnectorSources",
        "InspectConnectorSource",
    ] {
        let request = provider_request(&mut mock, method);
        assert_eq!(
            request["connection"],
            json!({"name":"fixture","uid":"source-uid","type":kind})
        );
        assert!(request.get("parent").is_none());
        if method == "InspectConnectorSource" {
            assert_eq!(
                request["selector"],
                json!({"schemaVersion":"v1","configJson":"eyJkYXRhc2V0IjoiZXZlbnRzIn0="})
            );
        }
    }
    for (name, resource_type) in inputs {
        let preview = (name == "event-data")
            .then(|| catalog_request(&mut mock, "PreviewSnapshotPreparation", name));
        let create = catalog_request(&mut mock, &format!("Create{resource_type}"), name);
        let spec = &create["spec"];
        let expected: buffa_types::Struct = serde_json::from_value(fixture[name].clone()).unwrap();
        assert_eq!(spec, &json!(expected));
        match resource_type {
            "Table" => {
                assert_eq!(
                    spec["source"]["connectionRef"],
                    json!({"apiVersion":"sources.prokrust.ai/v1beta1","kind":"SyntheticConnection","name":"fixture"})
                );
                assert_eq!(
                    spec["source"]["selector"],
                    json!({"schemaVersion":"v1","config":{"dataset":"events"}})
                );
            }
            "Graph" => assert_eq!(spec["tables"]["reference"]["tableRef"]["name"], "reference"),
            "PredictionQuery" => assert_eq!(
                spec["pql"],
                "PREDICT events.reading FOR EACH events.event_id"
            ),
            "SnapshotPreparation" => {
                assert_eq!(preview.unwrap(), create);
                assert_eq!(spec["graphRef"]["name"], "event-graph");
            }
            _ => unreachable!(),
        }
        for _ in 0..2 {
            catalog_request(&mut mock, &format!("Get{resource_type}"), name);
        }
    }
    assert!(mock.calls.is_empty());
}

fn connection_type() -> ConnectionType {
    ConnectionType {
        api_version: "sources.prokrust.ai/v1beta1".into(),
        kind: "SyntheticConnection".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn connection_pages_and_nested_browse_preserve_opaque_bytes() {
    let mut mock = Mock::new(
        tokens(),
        vec![
            (200, resource("u", "Ready", 2)),
            (
                200,
                json!({"connections":[resource("u","Ready",2)],"continueToken":"a/+="}),
            ),
            (200, json!({})),
            (
                200,
                json!({"responseJson":"eyJyb3dzIjoiMTg0NDY3NDQwNzM3MDk1NTE2MTUifQ=="}),
            ),
            (200, json!({"continueToken":"stuck"})),
            (400, json!({"code":"out_of_range"})),
        ],
    )
    .await;
    let kind = connection_type();
    let connection = mock
        .client
        .create_source_connection(&kind, "run", SyntheticConnectionSpec::new(42, 2, 64))
        .await
        .unwrap();
    let req: CreateSourceConnectionRequest =
        serde_json::from_value(provider_request(&mut mock, "CreateSourceConnection")).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&req.spec_json).unwrap(),
        json!({"seed":42,"partitions":2,"rowsPerPartition":64})
    );
    let first = mock
        .client
        .list_source_connections(&kind, 12, "")
        .await
        .unwrap();
    assert_eq!(first.connections[0].uid, connection.uid);
    let request = provider_request(&mut mock, "ListSourceConnections");
    assert_eq!(request["type"], json!(kind));
    assert_eq!(request["pageSize"], 12);
    let last = mock
        .client
        .list_source_connections(&kind, 0, &first.continue_token)
        .await
        .unwrap();
    assert!(last.continue_token.is_empty());
    assert_eq!(
        provider_request(&mut mock, "ListSourceConnections")["continueToken"],
        "a/+="
    );
    let parent = Selector::from(SyntheticSelector::new(SyntheticDataset::Events));
    let result = mock
        .client
        .browse_connector_sources(&kind, &connection, Some(&parent), 1000, &[0xff, 0, 255])
        .await
        .unwrap();
    let request = provider_request(&mut mock, "BrowseConnectorSources");
    assert_eq!(request["pageSize"], 1000);
    assert_eq!(request["pageToken"], "/wD/");
    assert_eq!(
        request["parent"],
        json!({"schemaVersion":"v1","configJson":"eyJkYXRhc2V0IjoiZXZlbnRzIn0="})
    );
    assert_eq!(result.response_json, br#"{"rows":"18446744073709551615"}"#);
    assert!(matches!(
        mock.client.list_source_connections(&kind, 1, "stuck").await,
        Err(Error::StalledCursor)
    ));
    assert!(matches!(
        mock.client
            .list_source_connections(&kind, 1, "expired")
            .await,
        Err(Error::RestartListing(_))
    ));
}

#[tokio::test]
async fn invalid_authoring_requests_never_leave_client() {
    let mock = Mock::new(tokens(), vec![]).await;
    let c = &mock.client;
    let kind = connection_type();
    let connection = original();
    let wrong = Selector::from(S3Selector::new(ObjectSelectorKind::Prefix, "prefix"));
    assert!(matches!(
        c.inspect_connector_source(&kind, &connection, &wrong).await,
        Err(Error::Invalid(_))
    ));
    let invalid = SyntheticConnectionSpec::new(1, 0, 0);
    assert!(matches!(
        c.create_source_connection(&kind, "fixture", invalid).await,
        Err(Error::Model { .. })
    ));
    let mut other = kind.clone();
    other.api_version = "other.example/v1".into();
    assert!(matches!(
        c.create_source_connection(&other, "fixture", SyntheticConnectionSpec::new(1, 1, 1))
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.get_source_connection(&ConnectionType::default(), "fixture")
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.list_source_connections(&kind, 13, "").await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.browse_connector_sources(&kind, &connection, None, 1001, &[])
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.browse_connector_sources(&kind, &connection, Some(&wrong), 1, &[])
            .await,
        Err(Error::Invalid(_))
    ));
    let mut table: TableSpec = specimen("TableSpec");
    table.source.connection_name.clear();
    assert!(matches!(
        c.create_table("events", table).await,
        Err(Error::Model { .. })
    ));
    for invalid in [
        prokrust::Resource {
            uid: String::new(),
            ..original()
        },
        prokrust::Resource {
            name: String::new(),
            ..original()
        },
        prokrust::Resource {
            namespace: "other".into(),
            ..original()
        },
    ] {
        assert!(matches!(
            c.probe_source_connection(&kind, &invalid).await,
            Err(Error::Identity)
        ));
    }
    assert!(mock.calls.is_empty());
}

#[tokio::test]
async fn authoring_rejects_missing_and_replaced_identities_and_invalid_inputs() {
    let mock = Mock::new(
        tokens(),
        vec![
            (200, json!({"namespace":"lab","name":"run"})),
            (200, json!({"namespace":"other","name":"run"})),
            (200, resource("new", "Ready", 2)),
            (200, resource("new", "Ready", 2)),
            (200, resource("u", "Invalid", 2)),
            (200, resource("u", "NeedsReview", 2)),
            (
                200,
                json!({"connections":[{"namespace":"other","name":"fixture","uid":"u"}]}),
            ),
        ],
    )
    .await;
    let c = &mock.client;
    let input = original();
    assert!(matches!(
        c.create_graph("run", specimen("GraphSpec")).await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.preview_snapshot_preparation("run", specimen("SnapshotPreparationSpec"))
            .await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.wait_source_connection(&connection_type(), &input, deadline())
            .await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.wait_graph(&input, deadline()).await,
        Err(Error::Identity)
    ));
    assert!(matches!(
        c.wait_table(&input, deadline()).await,
        Err(Error::Terminal("Invalid"))
    ));
    assert!(matches!(
        c.wait_snapshot_preparation(&input, deadline()).await,
        Err(Error::Terminal("NeedsReview"))
    ));
    assert!(matches!(
        c.list_source_connections(&connection_type(), 0, "").await,
        Err(Error::Identity)
    ));
}

mod models;

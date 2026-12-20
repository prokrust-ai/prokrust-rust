//! Verify pinned schemas against real HTTPS requests and Protobuf Struct responses.
use super::{Mock, original, provider_request, specimen, tokens};
use prokrust::{
    Error, Resource,
    models::*,
    v1alpha1::{CreateSourceConnectionRequest, InspectConnectorSourceRequest},
};
use serde_json::{Value, json};

fn providers() -> Vec<(ConnectionSpec, Selector)> {
    let reference = || NameRef::new("read-only");
    let principal = "arn:aws:iam::123456789012:role/reader";
    let storage = || LakehouseStorage::new(LakehouseBackend::S3, "bucket", "data/", principal);
    let s3 = S3ConnectionSpec::new(
        "bucket",
        "us-east-1",
        "data/",
        "123456789012",
        principal,
        reference(),
    );
    let mut iceberg = IcebergConnectionSpec::new(storage(), reference());
    iceberg.metadata_path = Some("metadata/v1.metadata.json".into());
    let mut paimon = PaimonConnectionSpec::new(storage(), reference());
    paimon.warehouse_path = Some("warehouse".into());
    let identity = "reader@fixture-project.iam.gserviceaccount.com";
    let mut gcs = GCSConnectionSpec::new("bucket", "data/", "123456", identity);
    gcs.auth_mode = Some(GCSConnectionAuthMode::Impersonation);
    let mut bq = BigQueryConnectionSpec::new(
        "fixture-project",
        "fixture-project",
        "us",
        vec!["events".into()],
        identity,
    );
    bq.auth_mode = Some(BigQueryConnectionAuthMode::Impersonation);
    vec![
        (
            SyntheticConnectionSpec::new(0, 1, 0).into(),
            SyntheticSelector::new(SyntheticDataset::Events).into(),
        ),
        (
            s3.into(),
            S3Selector::new(ObjectSelectorKind::Object, "data/events.parquet").into(),
        ),
        (
            gcs.into(),
            GCSSelector::new(ObjectSelectorKind::Prefix, "data/").into(),
        ),
        (
            bq.into(),
            BigQuerySelector::new(BigQuerySelectorKind::Dataset, "events").into(),
        ),
        (
            iceberg.into(),
            IcebergSelector {
                snapshot_id: Some("9007199254740993".into()),
                ..Default::default()
            }
            .into(),
        ),
        (paimon.into(), PaimonSelector::new("analytics").into()),
    ]
}

#[tokio::test]
async fn every_provider_uses_its_pinned_wire_type_and_selector() {
    let metadata: Value = serde_json::from_str(include_str!("../../scripts/models.json")).unwrap();
    let mut mock = Mock::new(tokens(), vec![(200, json!(original())); 12]).await;
    for (spec, selector) in providers() {
        let kind = spec.connection_type();
        let descriptor = &metadata["connections"][&kind.kind];
        assert_eq!(kind.api_version, descriptor["apiVersion"]);
        assert_eq!(selector.connection_type(), kind);
        assert_eq!(selector.schema_version(), descriptor["schemaVersion"]);
        let created = mock
            .client
            .create_source_connection(&kind, "run", spec)
            .await
            .unwrap();
        let request: CreateSourceConnectionRequest =
            serde_json::from_value(provider_request(&mut mock, "CreateSourceConnection")).unwrap();
        assert_eq!(*request.r#type, kind);
        let encoded: Value = serde_json::from_slice(&request.spec_json).unwrap();
        jsonschema::validator_for(&metadata["models"][descriptor["spec"].as_str().unwrap()])
            .unwrap()
            .validate(&encoded)
            .unwrap();
        assert!(encoded.get("placementTemplateRef").is_none());
        mock.client
            .inspect_connector_source(&kind, &created, &selector)
            .await
            .unwrap();
        let request: InspectConnectorSourceRequest =
            serde_json::from_value(provider_request(&mut mock, "InspectConnectorSource")).unwrap();
        assert_eq!(request.selector.schema_version, "v1");
        assert_eq!(
            serde_json::from_slice::<Value>(&request.selector.config_json).unwrap(),
            json!(selector)
        );

        let mut table: TableSpec = specimen("TableSpec");
        table.source = TableSource::new("run", selector.clone());
        table.validate().unwrap();
        let resource: Resource = serde_json::from_value(json!({"spec":table})).unwrap();
        assert_eq!(
            TableSpec::from_resource(&resource).unwrap().source.selector,
            selector
        );
    }
    assert!(mock.calls.is_empty());
}

#[test]
fn exact_typed_readback_refuses_unknown_or_missing_fields_and_rounded_integers() {
    let mut run: TrainingRunSpec = specimen("TrainingRunSpec");
    run.cpu_workers = Some(0);
    run.model.validation_interval_steps = Some(9_007_199_254_740_991);
    let resource = |spec: &Value| serde_json::from_value(json!({"spec":spec})).unwrap();
    let mut fields = json!(run);
    assert_eq!(
        TrainingRunSpec::from_resource(&resource(&fields)).unwrap(),
        run
    );
    assert!(TableSpec::from_resource(&resource(&fields)).is_err());
    assert!(TrainingRunSpec::from_resource(&Resource::default()).is_err());
    fields["model"]["validationIntervalSteps"] = json!(9_007_199_254_740_992_u64);
    assert!(TrainingRunSpec::from_resource(&resource(&fields)).is_err());
    fields["model"]["validationIntervalSteps"] = json!(1);
    fields["futureField"] = json!(true);
    assert!(TrainingRunSpec::from_resource(&resource(&fields)).is_err());
    fields.as_object_mut().unwrap().remove("futureField");
    fields.as_object_mut().unwrap().remove("seed");
    assert!(serde_json::from_value::<TrainingRunSpec>(fields).is_err());

    let digest = format!("sha256:{}", "a".repeat(64));
    let spec = ModelSpec::new(
        ModelArtifact::new(&digest, "application/json", 1, "s3://bucket/result"),
        "v1",
        &digest,
        &digest,
        ModelTask::Regression,
        &digest,
        &digest,
        ModelTrainingRunRef::new("run", "uid"),
    );
    assert_eq!(
        ModelSpec::from_resource(&resource(&json!(spec))).unwrap(),
        spec
    );
}

#[test]
fn connector_constraints_and_table_discriminators_are_enforced() {
    let mut table: TableSpec = specimen("TableSpec");
    table.source = TableSource::new(
        "fixture",
        BigQuerySelector::new(BigQuerySelectorKind::Table, "events"),
    );
    assert!(matches!(
        table.validate(),
        Err(Error::Model {
            model: "BigQuerySelector",
            ..
        })
    ));
    let mut selector = IcebergSelector {
        table: Some("events".into()),
        ..Default::default()
    };
    assert!(selector.validate().is_err());
    selector.namespace = Some(vec!["sales".into()]);
    selector.snapshot_id = Some("1234".into());
    selector.validate().unwrap();
    selector.tag = Some("daily".into());
    assert!(selector.validate().is_err());
    assert!(
        BigQuerySelector::new(BigQuerySelectorKind::Table, "dataset")
            .validate()
            .is_err()
    );
    let mut bq = BigQueryConnectionSpec::new(
        "fixture-project",
        "fixture-project",
        "us",
        vec!["events".into()],
        "reader@fixture-project.iam.gserviceaccount.com",
    );
    assert!(bq.validate().is_err());
    bq.auth_mode = Some(BigQueryConnectionAuthMode::Impersonation);
    bq.validate().unwrap();
    bq.credentials_secret_ref = Some(NameRef::new("another"));
    assert!(bq.validate().is_err());
    assert!(matches!(
        S3Selector::new(ObjectSelectorKind::Object, "x".repeat(1025)).validate(),
        Err(Error::Model { .. })
    ));

    for (pointer, value) in [
        ("/source/selector/schemaVersion", "v2"),
        ("/source/selector/config/dataset", "unknown"),
        ("/source/connectionRef/kind", "OtherConnection"),
        ("/source/connectionRef/apiVersion", "other.example/v1beta1"),
        ("/featureTimePolicy", "unknown"),
    ] {
        let mut table: Value = specimen("TableSpec");
        *table.pointer_mut(pointer).unwrap() = json!(value);
        assert!(serde_json::from_value::<TableSpec>(table).is_err());
    }
}

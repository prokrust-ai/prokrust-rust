//! Verify pinned schemas against real HTTPS requests and Protobuf Struct responses.
use super::{Mock, original, provider_request, specimen, tokens};
use prokrust::{
    Error, Resource,
    models::*,
    v1alpha1::{CreateSourceConnectionRequest, InspectConnectorSourceRequest},
};
use serde_json::{Value, json};

static CONNECTORS: std::sync::LazyLock<Value> =
    std::sync::LazyLock::new(|| serde_json::from_str(include_str!("../connectors.json")).unwrap());

macro_rules! connector {
    ($ty:ident) => {
        serde_json::from_value::<$ty>(CONNECTORS[stringify!($ty)].clone()).unwrap()
    };
}

#[test]
fn core_specs_round_trip_through_protobuf() {
    macro_rules! round_trip {
        ($ty:ident) => {{
            let spec: $ty = specimen(stringify!($ty));
            let resource = serde_json::from_value(json!({"spec":spec})).unwrap();
            assert_eq!($ty::from_resource(&resource).unwrap(), spec);
        }};
    }
    round_trip!(ArtifactStoreSpec);
    round_trip!(BallistaClusterSpec);
    round_trip!(GraphSnapshotSpec);
    round_trip!(GraphSpec);
    round_trip!(InferenceEndpointSpec);
    round_trip!(PredictionQuerySpec);
    round_trip!(PredictionRunSpec);
    round_trip!(ProkrustPolicySpec);
    round_trip!(SnapshotBuildSpec);
    round_trip!(SnapshotPreparationSpec);
    round_trip!(TableSnapshotSpec);
    round_trip!(TableSpec);
    round_trip!(TrainingRunSpec);
    round_trip!(TrainingStudySpec);
}

fn providers() -> Vec<(ConnectionSpec, Selector)> {
    macro_rules! pair {
        ($spec:ident, $selector:ident) => {{
            let spec = connector!($spec);
            let selector = connector!($selector);
            let resource = serde_json::from_value(json!({"spec":spec})).unwrap();
            assert_eq!($spec::from_resource(&resource).unwrap(), spec);
            (spec.into(), selector.into())
        }};
    }
    vec![
        pair!(SyntheticConnectionSpec, SyntheticSelector),
        pair!(S3ConnectionSpec, S3Selector),
        pair!(GCSConnectionSpec, GCSSelector),
        pair!(BigQueryConnectionSpec, BigQuerySelector),
        pair!(IcebergConnectionSpec, IcebergSelector),
        pair!(PaimonConnectionSpec, PaimonSelector),
        pair!(GitHubConnectionSpec, GitHubSelector),
        pair!(AdlsConnectionSpec, AdlsSelector),
        pair!(DatabricksConnectionSpec, DatabricksSelector),
        pair!(PostgresConnectionSpec, PostgresSelector),
        pair!(RedshiftConnectionSpec, RedshiftSelector),
        pair!(SnowflakeConnectionSpec, SnowflakeSelector),
    ]
}

#[tokio::test]
async fn every_provider_uses_its_pinned_wire_type_and_selector() {
    let metadata: Value = serde_json::from_str(include_str!("../../scripts/models.json")).unwrap();
    let pairs = providers();
    let mut kinds = std::collections::BTreeSet::new();
    assert_eq!(
        pairs.len(),
        metadata["connections"].as_object().unwrap().len()
    );
    assert_eq!(CONNECTORS.as_object().unwrap().len(), 2 * pairs.len());
    let mut mock = Mock::new(tokens(), vec![(200, json!(original())); 3 * pairs.len()]).await;
    for (spec, selector) in pairs {
        let kind = spec.connection_type();
        assert!(kinds.insert(kind.kind.clone()));
        let descriptor = &metadata["connections"][&kind.kind];
        assert_eq!(
            json!(selector),
            CONNECTORS[descriptor["selector"].as_str().unwrap()]
        );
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
        assert_eq!(encoded, CONNECTORS[descriptor["spec"].as_str().unwrap()]);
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
        assert_eq!(*request.connection.r#type, kind);
        assert_eq!(request.selector.schema_version, "v1");
        assert_eq!(
            serde_json::from_slice::<Value>(&request.selector.config_json).unwrap(),
            json!(selector)
        );

        let mut table: TableSpec = specimen("TableSpec");
        table.source = TableSource::new("run", selector.clone());
        mock.client
            .create_table("run", table.clone())
            .await
            .unwrap();
        let create = super::catalog_request(&mut mock, "CreateTable", "run");
        assert_eq!(create["spec"]["source"], json!(table.source));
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
    SyntheticConnectionSpec::new(0, 1, 0).validate().unwrap();
    let mut selector = IcebergSelector {
        table: Some("events".into()),
        ..Default::default()
    };
    assert!(selector.validate().is_err());
    selector.namespace = Some(vec!["sales".into()]);
    selector.snapshot_id = Some("9007199254740993".into());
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

#[test]
fn standalone_authentication_conditions_match_the_published_schemas() {
    let mut github = connector!(GitHubConnectionSpec);
    github.validate().unwrap();
    github.host = Some("github.example.com".into());
    assert!(github.validate().is_err());
    github.credentials_secret_ref = Some(NameRef::new("github-app"));
    github.validate().unwrap();
    github.files[0].sha256.pop();
    assert!(github.validate().is_err());

    let mut lake = connector!(AdlsConnectionSpec);
    lake.credentials_secret_ref = None;
    assert!(lake.validate().is_err());
    lake.auth_mode = AdlsConnectionAuthMode::Federation;
    lake.validate().unwrap();
    lake.credentials_secret_ref = Some(NameRef::new("secret"));
    assert!(lake.validate().is_err());

    let mut db = connector!(DatabricksConnectionSpec);
    db.credentials_secret_ref = None;
    assert!(db.validate().is_err());
    db.auth_mode = DatabricksConnectionAuthMode::Federation;
    assert!(db.validate().is_err());
    db.principal = "11111111-1111-4111-8111-111111111111".into();
    db.validate().unwrap();
    db.credentials_secret_ref = Some(NameRef::new("machine"));
    assert!(db.validate().is_err());
    db.auth_mode = DatabricksConnectionAuthMode::OAuthM2M;
    db.validate().unwrap();
    assert_eq!(json!(db)["authMode"], "oauthM2M");

    let mut pg = connector!(PostgresConnectionSpec);
    pg.auth_mode = PostgresConnectionAuthMode::Password;
    pg.validate().unwrap();
    let mut wire = json!(pg);
    wire["authMode"] = json!("token");
    assert!(serde_json::from_value::<PostgresConnectionSpec>(wire).is_err());
    pg.port = 65536;
    assert!(pg.validate().is_err());

    let mut rs = connector!(RedshiftConnectionSpec);
    rs.auth_mode = RedshiftConnectionAuthMode::Iam;
    assert!(rs.validate().is_err());
    rs.secret_arn = None;
    rs.validate().unwrap();
    rs.auth_mode = RedshiftConnectionAuthMode::SecretsManager;
    assert!(rs.validate().is_err());

    let mut sf = connector!(SnowflakeConnectionSpec);
    sf.credentials_secret_ref = Some(NameRef::new("token"));
    assert!(sf.validate().is_err());
    sf.auth_mode = SnowflakeConnectionAuthMode::Token;
    sf.validate().unwrap();
    sf.credentials_secret_ref = None;
    assert!(sf.validate().is_err());
}

#[tokio::test]
async fn rejects_mismatched_connections_and_malformed_selectors_before_sending() {
    let mock = Mock::new(tokens(), vec![]).await;
    let pg = connector!(PostgresConnectionSpec);
    let kind = ConnectionSpec::from(pg).connection_type();
    let rs = connector!(RedshiftConnectionSpec);
    let other: Selector = connector!(RedshiftSelector).into();
    assert!(matches!(
        mock.client.create_source_connection(&kind, "run", rs).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        mock.client
            .inspect_connector_source(&kind, &original(), &other)
            .await,
        Err(Error::Invalid(_))
    ));
    let mut github = connector!(GitHubConnectionSpec);
    github.host = Some("github.example.org".into());
    let auth = ConnectionSpec::from(github);
    assert!(matches!(
        mock.client
            .create_source_connection(&auth.connection_type(), "run", auth)
            .await,
        Err(Error::Model { .. })
    ));

    for invalid in [
        Selector::from(GitHubSelector::new("../outside.parquet")),
        AdlsSelector::new("files/readme.txt").into(),
        DatabricksSelector::new(SqlSelectorKind::Table, "retail").into(),
        PostgresSelector::new(SqlSelectorKind::Schema, "bad;sql").into(),
        RedshiftSelector::new(SqlSelectorKind::Schema, "UPPER").into(),
        SnowflakeSelector::new(SqlSelectorKind::Table, "RETAIL").into(),
    ] {
        assert!(invalid.validate().is_err());
        let mut table: TableSpec = specimen("TableSpec");
        table.source = TableSource::new("run", invalid);
        let resource = serde_json::from_value(json!({"spec":table})).unwrap();
        assert!(TableSpec::from_resource(&resource).is_err());
        assert!(matches!(
            mock.client.create_table("run", table).await,
            Err(Error::Model { .. })
        ));
    }
    let mut schema = PostgresSelector::new(SqlSelectorKind::Schema, "retail");
    schema.validate().unwrap();
    schema.table = Some("invoices".into());
    assert!(schema.validate().is_err());
    let mut raw = json!(schema);
    raw["table"] = Value::Null;
    assert!(serde_json::from_value::<PostgresSelector>(raw).is_err());
    assert!(mock.calls.is_empty());
}

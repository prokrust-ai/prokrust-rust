//! Typed resource specs, connector configurations and source selectors.
//!
//! Constructors take required fields. Optional fields use `Option` and are
//! omitted when absent. Validate locally with `spec.validate()?`. The client
//! repeats this check before sending a request. Kubernetes admission, policy
//! and cross-resource checks remain authoritative on the server.
//!
//! ```
//! use prokrust::models::{NameRef, PredictionQuerySpec};
//! let query = PredictionQuerySpec::new(
//!     NameRef::new("event-graph"),
//!     "PREDICT events.reading FOR EACH events.event_id",
//! );
//! query.validate()?;
//! # Ok::<(), prokrust::Error>(())
//! ```
//!
//! Authoring operations require a concrete spec for the target resource.
//!
//! ```compile_fail
//! # fn create(client: &prokrust::Client) {
//! let _request = client.create_table("events", serde_json::json!({}));
//! # }
//! ```
//!
//! ```compile_fail
//! # fn create(client: &prokrust::Client, spec: prokrust::models::TrainingRunSpec) {
//! let _request = client.create_prediction_run("scores", spec);
//! # }
//! ```
//!
//! ```compile_fail
//! # fn create(client: &prokrust::Client, kind: &prokrust::ConnectionType) {
//! let _request = client.create_source_connection(kind, "fixture", b"{}");
//! # }
//! ```

use std::{collections::BTreeMap, sync::LazyLock};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{ConnectionType, Error, Resource, Result, v1alpha1};

static SCHEMAS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../scripts/models.json")).expect("generated model schemas")
});

pub(crate) trait Model: Serialize {
    fn checked(&self) -> Result<Value>;
}

fn encode<T: Serialize>(model: &T) -> Result<Value> {
    serde_json::to_value(model).map_err(|_| Error::Invalid("invalid model"))
}

// Serde's default Option decoder collapses null into an omitted field. For
// non-nullable connector fields, only missing keys may default to None.
fn non_null<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    decoder: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(decoder).map(Some)
}

// Protobuf Struct represents every number as a double. Preserve fractions,
// recover exact integer fields and reject ambiguous rounded large integers.
fn normalize(value: &mut Value) -> Result<()> {
    match value {
        Value::Number(n) => {
            let Some(f) = n.as_f64().filter(|v| v.abs() <= 9_007_199_254_740_991.0) else {
                return Err(Error::Invalid(
                    "spec number outside the exact Struct integer range",
                ));
            };
            if f.fract() == 0.0 {
                *n = (f as i64).into();
            }
        }
        Value::Array(items) => items.iter_mut().try_for_each(normalize)?,
        Value::Object(map) => map.values_mut().try_for_each(normalize)?,
        _ => {}
    }
    Ok(())
}

fn decode<T: DeserializeOwned + Model>(resource: &Resource) -> Result<T> {
    if !resource.spec.is_set() {
        return Err(Error::InvalidResponse("missing resource spec"));
    }
    let mut value = encode(&*resource.spec)?;
    normalize(&mut value)?;
    let spec: T = serde_json::from_value(value)
        .map_err(|_| Error::InvalidResponse("spec does not match the requested type"))?;
    spec.checked()?;
    Ok(spec)
}

macro_rules! model {
    ($name:ident $(, $field:ident.$nested:ident)?) => {
        impl Model for $name {
            fn checked(&self) -> Result<Value> {
                static VALIDATOR: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
                    jsonschema::validator_for(&SCHEMAS["models"][stringify!($name)])
                        .expect("invalid generated schema")
                });
                $(self.$field.$nested.validate()?;)?
                let mut value = encode(self)?;
                normalize(&mut value)?;
                VALIDATOR.validate(&value).map_err(|error| Error::Model {
                    model: stringify!($name),
                    field: error.instance_path().to_string(),
                    rule: error.schema_path().to_string(),
                })?;
                Ok(value)
            }
        }

        impl $name {
            /// Check field bounds and shapes without sending a request.
            pub fn validate(&self) -> Result<()> {
                self.checked().map(drop)
            }
        }
    };
}

macro_rules! readable {
    ($name:ident) => {
        impl $name {
            /// Decode a complete resource spec and check its schema. A Resource
            /// carries no kind field, so use the type corresponding to the RPC.
            pub fn from_resource(resource: &Resource) -> Result<Self> {
                decode(resource)
            }
        }
    };
}

macro_rules! providers {
    ($($variant:ident => ($spec:ident, $selector:ident, $api:literal, $kind:literal, $version:literal),)+) => {
        /// Typed input for a registered connection. Each concrete spec implements
        /// conversion into this enum, so it can also be passed directly.
        #[derive(Debug, Clone, PartialEq)]
        pub enum ConnectionSpec {
            $($variant($spec),)+
        }

        /// A typed selector paired with its connector and schema version.
        #[derive(Debug, Clone, PartialEq, Serialize)]
        #[serde(untagged)]
        pub enum Selector {
            $($variant($selector),)+
        }

        $(
            impl From<$spec> for ConnectionSpec {
                fn from(spec: $spec) -> Self { Self::$variant(spec) }
            }
            impl From<$selector> for Selector {
                fn from(config: $selector) -> Self { Self::$variant(config) }
            }
        )+

        impl ConnectionSpec {
            /// The connection type that must appear in provider discovery.
            pub fn connection_type(&self) -> ConnectionType {
                match self {
                    $(Self::$variant(_) => connection_type($api, $kind),)+
                }
            }

            pub(crate) fn bytes(&self, kind: &ConnectionType) -> Result<Vec<u8>> {
                if kind != &self.connection_type() {
                    return Err(Error::Invalid("connection spec does not match the registered type"));
                }
                let value = match self {
                    $(Self::$variant(spec) => spec.checked()?,)+
                };
                bounded(&value, 256 * 1024)
            }
        }

        impl Selector {
            /// The connection type required for this selector.
            pub fn connection_type(&self) -> ConnectionType {
                match self {
                    $(Self::$variant(_) => connection_type($api, $kind),)+
                }
            }

            /// Compare this version with the forms returned by provider discovery.
            pub fn schema_version(&self) -> &'static str {
                match self {
                    $(Self::$variant(_) => $version,)+
                }
            }

            /// Check the selected provider configuration.
            pub fn validate(&self) -> Result<()> {
                match self {
                    $(Self::$variant(config) => config.validate(),)+
                }
            }

            fn decode(source: &SourceWire) -> Result<Self> {
                let config = source.selector.config.clone();
                let key = (
                    source.connection_ref.api_version.as_str(),
                    source.connection_ref.kind.as_str(),
                    source.selector.schema_version.as_str(),
                );
                match key {
                    $(($api, $kind, $version) => serde_json::from_value(config).map(Self::$variant),)+
                    _ => return Err(Error::Invalid("unsupported connection type or selector version")),
                }.map_err(|_| Error::Invalid("invalid typed selector"))
            }
        }
    };
}

include!("generated/models.rs");

fn connection_type(api: &str, kind: &str) -> ConnectionType {
    ConnectionType {
        api_version: api.into(),
        kind: kind.into(),
        ..Default::default()
    }
}

fn bounded(value: &Value, limit: usize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Invalid("invalid connector model"))?;
    if bytes.len() > limit {
        return Err(Error::Invalid(
            "connector input exceeds provider size limit",
        ));
    }
    Ok(bytes)
}

impl Selector {
    pub(crate) fn wire(&self, kind: &ConnectionType) -> Result<v1alpha1::SourceSelector> {
        if kind != &self.connection_type() {
            return Err(Error::Invalid(
                "selector does not match the registered type",
            ));
        }
        self.validate()?;
        Ok(v1alpha1::SourceSelector {
            schema_version: self.schema_version().into(),
            config_json: bounded(&encode(self)?, 64 * 1024)?,
            ..Default::default()
        })
    }
}

/// A table source pairs a connection name with a typed selector. The selector
/// determines the exact API group, connection kind and selector version.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSource {
    pub connection_name: String,
    pub selector: Selector,
}

impl TableSource {
    pub fn new(name: impl Into<String>, selector: impl Into<Selector>) -> Self {
        Self {
            connection_name: name.into(),
            selector: selector.into(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SourceWire {
    connection_ref: ConnectionWire,
    selector: SelectorWire,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ConnectionWire {
    api_version: String,
    kind: String,
    name: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SelectorWire {
    schema_version: String,
    config: Value,
}

impl Serialize for TableSource {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::Error;
        let kind = self.selector.connection_type();
        SourceWire {
            connection_ref: ConnectionWire {
                api_version: kind.api_version,
                kind: kind.kind,
                name: self.connection_name.clone(),
            },
            selector: SelectorWire {
                schema_version: self.selector.schema_version().into(),
                config: encode(&self.selector).map_err(S::Error::custom)?,
            },
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TableSource {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        let source = SourceWire::deserialize(decoder)?;
        let selector = Selector::decode(&source).map_err(serde::de::Error::custom)?;
        Ok(Self::new(source.connection_ref.name, selector))
    }
}

/// Retry overrides may replace only limits or only requests. Resource
/// names map to Kubernetes quantity strings such as `"500m"` and `"2Gi"`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryResources {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<BTreeMap<String, String>>,
}

impl RetryResources {
    /// Validate resource maps for a snapshot retry.
    pub fn validate(&self) -> Result<()> {
        self.checked().map(drop)
    }
}

impl Model for RetryResources {
    fn checked(&self) -> Result<Value> {
        if self.requests.is_none() && self.limits.is_none() {
            return Err(Error::Invalid("supply retry requests or limits"));
        }
        for map in [&self.requests, &self.limits].into_iter().flatten() {
            if map.len() > 1024
                || map.iter().any(|(key, value)| {
                    key.trim().is_empty() || value.trim().is_empty() || value.len() > 16384
                })
            {
                return Err(Error::Invalid("invalid retry resource quantities"));
            }
        }
        encode(self)
    }
}

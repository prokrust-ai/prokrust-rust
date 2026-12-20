//! Transport, credential rotation and client-visible errors.

use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use connectrpc::client::{ClientConfig, HttpClient};
use http::{HeaderValue, Uri, header::AUTHORIZATION};
use rustls::{RootCertStore, crypto::aws_lc_rs};
use tokio::time::timeout;

pub use connectrpc::{ConnectError, ErrorCode};

/// Client-side failures and the server's Connect error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid client input: {0}")]
    Invalid(&'static str),
    #[error("invalid {model}{field} (schema rule {rule})")]
    Model {
        model: &'static str,
        field: String,
        rule: String,
    },
    #[error("could not read a valid Kubernetes ServiceAccount token")]
    TokenUnavailable,
    #[error("deadline elapsed; remote work may still be running")]
    Deadline,
    #[error("Connect RPC failed: {0}")]
    Rpc(#[source] Box<ConnectError>),
    #[error("list expired; restart from the first page")]
    RestartListing(#[source] Box<ConnectError>),
    #[error("resource identity changed or is missing")]
    Identity,
    #[error("resource is being deleted")]
    Deleting,
    #[error("resource reached terminal phase {0}")]
    Terminal(&'static str),
    #[error("the server returned a nonadvancing page cursor")]
    StalledCursor,
    #[error("invalid server response: {0}")]
    InvalidResponse(&'static str),
    #[error("invalid stream: {0}")]
    InvalidStream(&'static str),
    #[error("artifact identity, length, offset or checksum mismatch")]
    ArtifactMismatch,
}

/// Result returned by SDK operations.
pub type Result<T> = std::result::Result<T, Error>;

type TokenFuture = Pin<Box<dyn Future<Output = Option<String>> + Send>>;

/// Explicit Kubernetes ServiceAccount token supplier. No credentials are cached.
#[derive(Clone)]
pub struct TokenSource(Arc<dyn Fn() -> TokenFuture + Send + Sync>);

impl TokenSource {
    /// Read the current projected ServiceAccount token file before every request.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        Self::callback(move || {
            let path = path.clone();
            async move { tokio::fs::read_to_string(path).await.ok() }
        })
    }

    /// Supply a fresh ServiceAccount token or return `None` if unavailable.
    pub fn callback<F, Fut>(load: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<String>> + Send + 'static,
    {
        Self(Arc::new(move || Box::pin(load())))
    }
}

/// A reusable asynchronous client for one installation and workspace.
#[derive(Clone)]
pub struct Client {
    pub(crate) namespace: String,
    pub(crate) poll_interval: Duration,
    rpc_timeout: Duration,
    tokens: TokenSource,
    config: ClientConfig,
    http: HttpClient,
}

impl Client {
    /// Trust public WebPKI roots. Supply an HTTPS origin without a path or credentials.
    pub fn new(origin: &str, namespace: &str, tokens: TokenSource) -> Result<Self> {
        let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        Self::with_roots(origin, namespace, tokens, roots)
    }

    /// Use a specific trust store, for example a private installation CA.
    pub fn with_roots(
        origin: &str,
        namespace: &str,
        tokens: TokenSource,
        roots: RootCertStore,
    ) -> Result<Self> {
        let invalid = Error::Invalid("expected an HTTPS origin");
        let uri: Uri = origin.parse().map_err(|_| invalid)?;
        if uri.scheme_str() != Some("https")
            || uri.host().is_none_or(str::is_empty)
            || uri.path() != "/"
            || uri.query().is_some()
            || origin.contains(['@', '#'])
        {
            return Err(Error::Invalid("expected an HTTPS origin"));
        }
        if namespace.trim().is_empty() {
            return Err(Error::Invalid("a namespace is required"));
        }
        let tls =
            rustls::ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| Error::Invalid("could not configure TLS"))?
                .with_root_certificates(roots)
                .with_no_client_auth();
        Ok(Self {
            namespace: namespace.to_owned(),
            tokens,
            rpc_timeout: Duration::from_secs(30),
            poll_interval: Duration::from_secs(2),
            config: ClientConfig::new(uri).json(),
            http: HttpClient::with_tls(Arc::new(tls)),
        })
    }

    /// Bound unary calls and stream setup, including token retrieval. Default is 30 seconds.
    /// Stream reads use the caller’s absolute deadline.
    pub fn with_timeout(mut self, duration: Duration) -> Result<Self> {
        if duration.is_zero() {
            return Err(Error::Invalid("timeout must be positive"));
        }
        self.rpc_timeout = duration;
        Ok(self)
    }

    /// Set the delay between job reads. Default is two seconds.
    pub fn with_poll_interval(mut self, duration: Duration) -> Result<Self> {
        if duration.is_zero() {
            return Err(Error::Invalid("poll interval must be positive"));
        }
        self.poll_interval = duration;
        Ok(self)
    }

    pub(crate) async fn call<T, Fut>(
        &self,
        send: impl FnOnce(HttpClient, ClientConfig) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = std::result::Result<T, ConnectError>>,
    {
        self.start(None, send).await.map(|(value, _)| value)
    }

    // Unary calls and streaming calls share credential rotation and redaction.
    // For a stream, the initial RPC timeout still bounds the wait for headers.
    pub(crate) async fn start<T, Fut>(
        &self,
        deadline: Option<Instant>,
        send: impl FnOnce(HttpClient, ClientConfig) -> Fut,
    ) -> Result<(T, Redactor)>
    where
        Fut: Future<Output = std::result::Result<T, ConnectError>>,
    {
        let remaining = deadline.map_or(self.rpc_timeout, |end| {
            end.saturating_duration_since(Instant::now())
        });
        if remaining.is_zero() {
            return Err(Error::Deadline);
        }
        timeout(self.rpc_timeout.min(remaining), async {
            let raw = (self.tokens.0)().await.ok_or(Error::TokenUnavailable)?;
            let token = raw.trim();
            if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(Error::TokenUnavailable);
            }
            let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::TokenUnavailable)?;
            header.set_sensitive(true);
            let config = self
                .config
                .clone()
                .with_default_timeout(remaining)
                .with_default_header(AUTHORIZATION, header);
            let redactor = Redactor(raw);
            let response = send(self.http.clone(), config)
                .await
                .map_err(|e| redactor.error(e))?;
            Ok((response, redactor))
        })
        .await
        .map_err(|_| Error::Deadline)?
    }
}

// Retained only for the active call so that late Connect errors receive
// exactly the same treatment as errors returned with response headers.
pub(crate) struct Redactor(String);

impl Redactor {
    pub(crate) fn error(&self, error: ConnectError) -> Error {
        let token = self.0.trim();
        let message = error
            .message
            .as_deref()
            .unwrap_or_default()
            .replace(token, "[redacted]");
        let mut safe = ConnectError::new(error.code, message);
        safe.details = error
            .details
            .into_iter()
            .filter(|detail| serde_json::to_string(detail).is_ok_and(|json| !json.contains(token)))
            .collect();
        Error::Rpc(Box::new(safe))
    }
}

//! Pull one Connect message at a time. Dropping a stream drops its response body.
//! No background reader or automatic reconnection can read ahead or replay logs.

use std::time::Instant;

use async_stream::try_stream;
use futures_util::stream::BoxStream;
use sha2::{Digest, Sha256};
use tokio::time::timeout_at;

use crate::{Client, ConnectError, Error, Result, client::Redactor, v1alpha1::rpc::*, v1alpha1::*};

/// An owned, lazy stream. Poll through the end to receive a possible final RPC error.
/// Use futures_util::TryStreamExt::try_next, or drop the stream to cancel it.
pub type ResponseStream<T> = BoxStream<'static, Result<T>>;

/// Pass a resource to pin a known UID or a name to discover it from the first snapshot.
pub enum WatchTarget<'a> {
    /// Start with a name in the client's namespace.
    Name(&'a str),
    /// Require this namespace, name and UID from the first event onward.
    Resource(&'a Resource),
}

impl<'a> From<&'a str> for WatchTarget<'a> {
    fn from(name: &'a str) -> Self {
        Self::Name(name)
    }
}

impl<'a> From<&'a Resource> for WatchTarget<'a> {
    fn from(resource: &'a Resource) -> Self {
        Self::Resource(resource)
    }
}

async fn receive<T>(
    deadline: Instant,
    redactor: &Redactor,
    next: impl Future<Output = std::result::Result<Option<T>, ConnectError>>,
) -> Result<Option<T>> {
    if Instant::now() >= deadline {
        return Err(Error::Deadline);
    }
    // ServerStream::message requires a complete Connect END_STREAM envelope.
    // A truncated body or a late error must reach the caller, including after
    // the expected last chunk, deletion event or log line.
    timeout_at(deadline.into(), next)
        .await
        .map_err(|_| Error::Deadline)?
        .map_err(|error| redactor.error(error))
}

// Generated methods have distinct concrete clients but the same wire contracts.
// Keep one implementation per family and preserve the generated RPC names.
macro_rules! open_stream {
    ($client:expr, $service:ident, $method:ident, $request:expr, $deadline:expr) => {{
        let request = $request;
        $client.start(Some($deadline), |http, config| async move {
            $service::new(http, config).$method(request).await
        })
    }};
}

macro_rules! watch {
    ($service:ident, $method:ident) => {
        /// Pass a name to learn the UID from the initial snapshot, or a resource
        /// to require a known UID. Each new call starts with a fresh snapshot.
        pub fn $method<'a>(
            &self,
            target: impl Into<WatchTarget<'a>>,
            deadline: Instant,
        ) -> ResponseStream<WatchResourceResponse> {
            let client = self.clone();
            let request = self.watch_request(target.into());
            Box::pin(try_stream! {
                let mut request = request?;
                let (mut stream, redactor) =
                    open_stream!(client, $service, $method, request.clone(), deadline).await?;
                let mut first = true;
                let mut deleted = false;
                while let Some(message) = receive(
                    deadline, &redactor, stream.message::<WatchResourceResponse>(),
                ).await? {
                    let event = message.to_owned_message();
                    client.check_identity(&event.resource, &request.name)?;
                    if first && request.uid.is_empty() {
                        request.uid.clone_from(&event.resource.uid);
                    }
                    if event.resource.uid != request.uid {
                        Err(Error::Identity)?;
                    }
                    match (first, deleted, event.r#type.as_known()) {
                        (true, false, Some(WatchEventType::Snapshot)) => first = false,
                        (false, false, Some(WatchEventType::Modified)) => {}
                        (false, false, Some(WatchEventType::Deleted)) => deleted = true,
                        _ => Err(Error::InvalidStream("unexpected watch event sequence"))?,
                    }
                    yield event;
                }
                if first {
                    Err(Error::InvalidStream("watch ended before its snapshot"))?;
                }
            })
        }
    };
}

fn check_target(target: &LogTarget) -> Result<()> {
    if target.pod_name.trim().is_empty() || target.container.trim().is_empty() {
        return Err(Error::Invalid(
            "a log target needs a pod name and container",
        ));
    }
    Ok(())
}

macro_rules! logs {
    ($service:ident, $list:ident, $stream:ident) => {
        /// List pod and container pairs owned by this exact resource instance.
        pub async fn $list(&self, resource: &Resource) -> Result<ListLogTargetsResponse> {
            self.check_active(resource, &resource.name)?;
            let page = unary!(
                self,
                $service,
                $list,
                ListLogTargetsRequest {
                    namespace: self.namespace.clone(),
                    name: resource.name.clone(),
                    uid: resource.uid.clone(),
                    ..Default::default()
                }
            )?;
            for target in &page.targets {
                check_target(target)?;
            }
            Ok(page)
        }

        /// Read a listed pod and container. Zero tail lines reads from the beginning.
        /// Following a target never reconnects automatically. Drop the stream to stop.
        pub fn $stream(
            &self,
            resource: &Resource,
            target: &LogTarget,
            tail_lines: u32,
            follow: bool,
            deadline: Instant,
        ) -> ResponseStream<StreamLogsResponse> {
            let client = self.clone();
            let request = self.logs_request(resource, target, tail_lines, follow);
            Box::pin(try_stream! {
                let request = request?;
                let (mut stream, redactor) =
                    open_stream!(client, $service, $stream, request.clone(), deadline).await?;
                while let Some(message) = receive(
                    deadline, &redactor, stream.message::<StreamLogsResponse>(),
                ).await? {
                    let line = message.to_owned_message();
                    if line.pod_name != request.pod_name || line.container != request.container {
                        Err(Error::InvalidStream("log target changed"))?;
                    }
                    yield line;
                }
            })
        }
    };
}

const FILE_LIMIT: u64 = 16 * 1024 * 1024;
const CHUNK_LIMIT: usize = 64 * 1024;

pub(super) fn sha256_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    })
}

struct Download<'a> {
    manifest: &'a str,
    file: &'a ArtifactFile,
    bytes: Vec<u8>,
    received: bool,
}

impl<'a> Download<'a> {
    fn new(manifest: &'a str, file: &'a ArtifactFile) -> Result<Self> {
        if file.size_bytes > FILE_LIMIT {
            return Err(Error::Invalid("file exceeds the 16 MiB download limit"));
        }
        if !sha256_digest(manifest) || !sha256_digest(&file.digest) {
            return Err(Error::Invalid("expected SHA-256 manifest and file digests"));
        }
        Ok(Self {
            manifest,
            file,
            bytes: Vec::with_capacity(file.size_bytes as usize),
            received: false,
        })
    }

    fn append(&mut self, chunk: DownloadArtifactFileResponse) -> Result<()> {
        if chunk.manifest_digest != self.manifest
            || !chunk.file.is_set()
            || chunk.file.index != self.file.index
            || chunk.file.filename != self.file.filename
            || chunk.file.media_type != self.file.media_type
            || chunk.file.digest != self.file.digest
            || chunk.file.size_bytes != self.file.size_bytes
            || chunk.offset != self.bytes.len() as u64
            || chunk.data.len() > CHUNK_LIMIT
            || self.bytes.len() + chunk.data.len() > self.file.size_bytes as usize
            // The server sends one descriptor even for an empty file.
            || (chunk.data.is_empty() && (self.received || self.file.size_bytes != 0))
        {
            return Err(Error::ArtifactMismatch);
        }
        self.bytes.extend_from_slice(&chunk.data);
        self.received = true;
        Ok(())
    }

    fn finish(self) -> Result<Vec<u8>> {
        if !self.received
            || self.bytes.len() as u64 != self.file.size_bytes
            || format!("sha256:{}", hex::encode(Sha256::digest(&self.bytes))) != self.file.digest
        {
            return Err(Error::ArtifactMismatch);
        }
        Ok(self.bytes)
    }
}

macro_rules! files {
    ($service:ident, $list:ident, $download:ident) => {
        /// List one page of files. Use next_offset while has_more is true.
        pub async fn $list(
            &self,
            resource: &Resource,
            offset: u32,
            size: u32,
        ) -> Result<ListArtifactFilesResponse> {
            self.check_active(resource, &resource.name)?;
            if size > 100 {
                return Err(Error::Invalid("file page size exceeds 100"));
            }
            let files = unary!(
                self,
                $service,
                $list,
                ListArtifactFilesRequest {
                    namespace: self.namespace.clone(),
                    name: resource.name.clone(),
                    uid: resource.uid.clone(),
                    offset,
                    page_size: size,
                    ..Default::default()
                }
            )?;
            if files.manifest_digest.trim().is_empty() {
                return Err(Error::ArtifactMismatch);
            }
            if files.has_more && files.next_offset <= offset {
                return Err(Error::StalledCursor);
            }
            Ok(files)
        }

        /// Download a listed file of at most 16 MiB. Returns bytes only after verifying
        /// all descriptors, offsets, a clean stream end, total size and SHA-256.
        pub async fn $download(
            &self,
            resource: &Resource,
            manifest: &str,
            file: &ArtifactFile,
            deadline: Instant,
        ) -> Result<Vec<u8>> {
            self.check_active(resource, &resource.name)?;
            let mut download = Download::new(manifest, file)?;
            let request = DownloadArtifactFileRequest {
                namespace: self.namespace.clone(),
                name: resource.name.clone(),
                uid: resource.uid.clone(),
                manifest_digest: manifest.into(),
                file_index: file.index,
                ..Default::default()
            };
            let (mut stream, redactor) =
                open_stream!(self, $service, $download, request, deadline).await?;
            while let Some(message) = receive(
                deadline,
                &redactor,
                stream.message::<DownloadArtifactFileResponse>(),
            )
            .await?
            {
                download.append(message.to_owned_message())?;
            }
            let bytes = download.finish()?;
            if Instant::now() >= deadline {
                return Err(Error::Deadline);
            }
            Ok(bytes)
        }
    };
}

impl Client {
    fn watch_request(&self, target: WatchTarget<'_>) -> Result<WatchResourceRequest> {
        let (name, uid) = match target {
            WatchTarget::Name(name) => (self.get_request(name)?.name, String::new()),
            WatchTarget::Resource(resource) => {
                self.check_identity(resource, &resource.name)?;
                (resource.name.clone(), resource.uid.clone())
            }
        };
        Ok(WatchResourceRequest {
            namespace: self.namespace.clone(),
            name,
            uid,
            ..Default::default()
        })
    }

    fn logs_request(
        &self,
        resource: &Resource,
        target: &LogTarget,
        tail_lines: u32,
        follow: bool,
    ) -> Result<StreamLogsRequest> {
        self.check_active(resource, &resource.name)?;
        check_target(target)?;
        if tail_lines > 10_000 {
            return Err(Error::Invalid("tail lines must be 0..=10000"));
        }
        Ok(StreamLogsRequest {
            namespace: self.namespace.clone(),
            name: resource.name.clone(),
            uid: resource.uid.clone(),
            pod_name: target.pod_name.clone(),
            container: target.container.clone(),
            tail_lines: tail_lines.into(),
            follow,
            ..Default::default()
        })
    }

    watch!(CatalogServiceClient, watch_graph_snapshot);
    watch!(CatalogServiceClient, watch_snapshot_build);
    watch!(CatalogServiceClient, watch_table_snapshot);
    watch!(PredictionServiceClient, watch_inference_endpoint);
    watch!(PredictionServiceClient, watch_prediction_run);
    watch!(TrainingServiceClient, watch_training_run);
    watch!(TrainingServiceClient, watch_training_study);

    logs!(
        CatalogServiceClient,
        list_graph_snapshot_log_targets,
        stream_graph_snapshot_logs
    );
    logs!(
        CatalogServiceClient,
        list_snapshot_build_log_targets,
        stream_snapshot_build_logs
    );
    logs!(
        CatalogServiceClient,
        list_table_snapshot_log_targets,
        stream_table_snapshot_logs
    );
    logs!(
        PredictionServiceClient,
        list_prediction_run_log_targets,
        stream_prediction_run_logs
    );
    logs!(
        TrainingServiceClient,
        list_training_run_log_targets,
        stream_training_run_logs
    );

    files!(
        CatalogServiceClient,
        list_table_snapshot_files,
        download_table_snapshot_file
    );
    files!(
        PredictionServiceClient,
        list_prediction_run_files,
        download_prediction_run_file
    );
}

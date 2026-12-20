//! Prokrust control API client for Kubernetes ServiceAccounts.

/// Generated Prokrust control API messages and raw Connect RPCs.
#[allow(non_camel_case_types, clippy::all, rustdoc::all)]
pub mod v1alpha1 {
    include!("generated/messages.rs");
    /// Generated Connect services. Raw clients do not configure authentication.
    pub mod rpc {
        include!("generated/services.rs");
    }
}

mod client;
mod operations;

pub use client::{Client, ConnectError, Error, ErrorCode, Result, TokenSource};
pub use operations::{
    CascadeDeletion, DeletionReview, PreparationRetry, ResourceKind, ResponseStream, WatchTarget,
};
pub use v1alpha1::{
    ArtifactFile, ConnectionType, LogTarget, Resource, SourceSelector, WatchEventType,
};

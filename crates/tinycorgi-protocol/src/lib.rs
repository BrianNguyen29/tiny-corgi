//! Pure wire contracts, configuration schemas, and diagnostic models for `tinycorgi`.
//!
//! This crate intentionally performs no I/O and holds no platform-specific dependencies.

pub mod config;
pub mod diagnosis;
pub mod ipc;
pub mod model;

pub use config::{
    ClampedProfileHints, ConfigError, HostBudgetConfig, HostConfig, PolicyConfig, PressureConfig,
    ProfileRule, ProjectMeta, RepoHintsConfig, ShimsConfig, UnavailablePolicy,
};
pub use diagnosis::{
    DeadlineCpuWindow, DiagnosisPayload, Evidence, ExecutionMeasurements, ExecutionSummary,
    MAX_CONTEXT_TOKEN_BYTES, ObservationContext, ObservationStatus, OutcomeClass,
    RecommendedAction, RecommendedActionType, bounded_context_token,
};
pub use ipc::{
    ActiveJobView, AdmissionBudget, ClientMsg, ContainmentHandle, DaemonMsg, HeldLockView,
    HostStatusSnapshot, MAX_IPC_FRAME_BYTES, PROTOCOL_VERSION, QueueReasonGroup, QueuedJobView,
    ReannouncedLease, WireEnvelope,
};
pub use model::{
    CapabilityLevel, Fingerprint, IngressOrigin, LeaseId, LockKey, LockScope, ModelError,
    PlatformCapabilities, Priority, SessionId,
};

/// Returns the supported wire protocol version.
#[must_use]
pub const fn protocol_version() -> u16 {
    PROTOCOL_VERSION
}

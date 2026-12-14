use serde::{Deserialize, Serialize};

/// A timestamped event envelope delivered over `GET /api/events`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope {
    /// Unix timestamp in milliseconds when the event was emitted.
    pub ts: u64,
    /// Conversation session (`s-{hash}`) or fallback request ID (`r-{id}`).
    pub session_id: String,
    /// Event payload.
    #[serde(flatten)]
    pub event: SessionEvent,
}

/// Structured lifecycle and diagnostic events emitted by the proxy data plane.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEvent {
    /// A new request entered the proxy for this session.
    RequestStarted {
        client: String,
        model: String,
        path: String,
        stream: bool,
    },
    /// A new routing/retry attempt began within the current request.
    AttemptStarted { client: String, attempt: usize },
    /// Requested virtual model alias was not found in configuration.
    UnknownModel { client: String, model: String },
    /// Request is waiting in the dispatcher queue for a rate slot.
    WaitingForSlot { client: String, model: String },
    /// Dispatcher could not grant a permit; retrying after a short backoff.
    NoPermit { client: String },
    /// Selected lane is in cooldown; sleeping until it becomes available.
    Sleeping {
        client: String,
        lane: String,
        duration: String,
    },
    /// Cooldown sleep finished.
    WokeUp { client: String },
    /// Acquired a permit and selected a concrete upstream lane.
    TryingLane { client: String, lane: String },
    /// Sending the HTTP request to the upstream provider.
    SendingUpstream { client: String },
    /// Upstream HTTP request failed before a response was received.
    UpstreamError { client: String, error: String },
    /// Upstream returned response headers.
    ResponseHeaders {
        client: String,
        status: u16,
        mode: String,
    },
    /// SSE stream timed out with no activity.
    StreamDry { client: String },
    /// SSE stream encountered a transport or decoding error.
    StreamError { client: String, error: String },
    /// Upstream returned 200 OK with an empty completion.
    EmptyCompletion { client: String },
    /// Gemini thought-signature cache lookup summary for a request.
    ThoughtSignatureLookup {
        client: String,
        found: usize,
        not_found: usize,
    },
    /// Gemini tool history used Google's validator-bypass placeholder.
    ThoughtSignatureFallbackUsed {
        client: String,
        lane: String,
        provider: String,
        model: String,
        tool_call_id: Option<String>,
        reason: String,
    },
    /// Upstream returned 200 OK with non-JSON body on a buffered request.
    InvalidJson { client: String },
    /// Failed to read the buffered response body.
    PayloadError { client: String, error: String },
    /// Lane was benched for a cooldown period.
    LaneBenched {
        client: String,
        lane: String,
        duration: String,
        status: u16,
    },
    /// Lane was soft-excluded due to a non-retryable status.
    LaneSoftExcluded {
        client: String,
        lane: String,
        status: u16,
    },
    /// Client streaming expectation differed from upstream response mode.
    SseMismatch {
        client: String,
        client_is_sse: bool,
        upstream_is_sse: bool,
    },
    /// Request finished (successfully or with an error status).
    RequestCompleted {
        client: String,
        status: u16,
        model: String,
        target_model: Option<String>,
        key: Option<String>,
        path: String,
        duration: String,
    },
}

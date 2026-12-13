use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub ts: u64,
    pub session_id: String,
    #[serde(flatten)]
    pub event: SessionEvent,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEvent {
    RequestStarted {
        client: String,
        model: String,
        path: String,
        stream: bool,
    },
    AttemptStarted {
        client: String,
        attempt: usize,
    },
    UnknownModel {
        client: String,
        model: String,
    },
    WaitingForSlot {
        client: String,
        model: String,
    },
    NoPermit {
        client: String,
    },
    Sleeping {
        client: String,
        lane: String,
        duration: String,
    },
    WokeUp {
        client: String,
    },
    TryingLane {
        client: String,
        lane: String,
    },
    SendingUpstream {
        client: String,
    },
    UpstreamError {
        client: String,
        error: String,
    },
    ResponseHeaders {
        client: String,
        status: u16,
        mode: String,
    },
    StreamDry {
        client: String,
    },
    StreamError {
        client: String,
        error: String,
    },
    EmptyCompletion {
        client: String,
    },
    ThoughtSignatureFallbackUsed {
        client: String,
        lane: String,
        provider: String,
        model: String,
        tool_call_id: Option<String>,
        reason: String,
    },
    InvalidJson {
        client: String,
    },
    PayloadError {
        client: String,
        error: String,
    },
    LaneBenched {
        client: String,
        lane: String,
        duration: String,
        status: u16,
    },
    LaneSoftExcluded {
        client: String,
        lane: String,
        status: u16,
    },
    SseMismatch {
        client: String,
        client_is_sse: bool,
        upstream_is_sse: bool,
    },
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

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DashConfig {
    pub version: Option<String>,
    pub lanes: Option<usize>,
    pub capacity_rpm: Option<usize>,
    pub rpms: Option<serde_json::Value>,
    pub started: Option<u64>,
    pub provider_window_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Stats {
    pub total: u64,
    pub models: Vec<ModelStat>,
    pub clients: Vec<ClientStat>,
    pub statuses: Vec<StatusStat>,
    pub lanes: Vec<LaneStat>,
    pub active: u64,
    pub streamed: u64,
    pub buffered: u64,
    pub events: Vec<EventStat>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ModelStat {
    pub model: String,
    pub requests: u64,
    pub avg_latency_ms: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub avg_ttft_ms: u64,
    pub max_ttft_ms: u64,
    pub avg_tokens_per_sec: u64,
    pub truncated: u64,
    pub tool_calls: u64,
    pub reasoning_tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClientStat {
    pub client: String,
    pub requests: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StatusStat {
    pub status: String,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LaneStat {
    pub provider: String,
    pub requests: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EventStat {
    pub kind: String,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SavingRow {
    pub model: String,
    pub requests: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub input_per_mtok: f64,
    pub output_per_mtok: f64,
    pub usd: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SavingsResponse {
    pub rows: Vec<SavingRow>,
    pub default_rate: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Snapshot {
    pub t: u64,
    pub total: u64,
}

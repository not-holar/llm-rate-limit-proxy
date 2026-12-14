use serde::{Deserialize, Serialize};

pub use llm_proxy_events::{EventEnvelope, SessionEvent};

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

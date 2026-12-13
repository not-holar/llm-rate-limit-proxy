//! Live session event broadcasting and synchronized terminal logging.
//!
//! Every proxy request emits structured [`SessionEvent`]s keyed by a session ID
//! (`s-{hash}` for multi-turn conversations, `r-{id}` for single/unhashed
//! requests). [`Broadcast::send`] prints the human-readable log line to stderr
//! and fans the structured event out to any connected dashboard SSE clients,
//! keeping terminal output and the live UI in sync.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use serde::Serialize;
use tokio::sync::broadcast;

/// Channel capacity for live dashboard subscribers. Slow subscribers that fall
/// behind by more than this many events skip missed frames and keep streaming.
const CHANNEL_CAPACITY: usize = 1024;

/// A timestamped event envelope delivered over `GET /api/events`.
#[derive(Debug, Clone, Serialize)]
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
#[derive(Debug, Clone, Serialize)]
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

/// Fan-out broadcaster for [`EventEnvelope`]s.
#[derive(Debug, Clone)]
pub struct Broadcast {
    tx: broadcast::Sender<EventEnvelope>,
}

impl Default for Broadcast {
    fn default() -> Self {
        Self::new()
    }
}

impl Broadcast {
    /// Create a new event broadcaster.
    #[must_use]
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(CHANNEL_CAPACITY);
        Self { tx }
    }

    /// Subscribe to live events.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<EventEnvelope> {
        self.tx.subscribe()
    }

    /// Log the event to stderr (when applicable) and broadcast it to all active
    /// dashboard subscribers.
    pub fn send(&self, session_id: impl Into<String>, event: SessionEvent) {
        eprintln!("{event}");

        let envelope = EventEnvelope {
            ts: unix_millis(),
            session_id: session_id.into(),
            event,
        };
        // Ignore SendError: it only means no dashboard SSE clients are connected.
        let _ = self.tx.send(envelope);
    }
}

fn unix_millis() -> u64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    u64::try_from(millis).unwrap_or(u64::MAX)
}

#[allow(clippy::too_many_lines)]
impl core::fmt::Display for SessionEvent {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SessionEvent::RequestStarted { .. } | SessionEvent::AttemptStarted { .. } => {}
            SessionEvent::UnknownModel { client, model } => {
                write!(f, "[{client}] Virtual model not found: {model}")?;
            }
            SessionEvent::WaitingForSlot { client, .. } => {
                write!(f, "\n[{client}] Waiting for rate_slot")?;
            }
            SessionEvent::NoPermit { client } => {
                write!(f, "[{client}] Couldn't get a permit. Will retry in 10s.")?;
            }
            SessionEvent::Sleeping {
                client,
                lane,
                duration,
            } => {
                write!(
                    f,
                    "\n[{client}] 💤 Sleeping for {duration} until the closest model-key-provider combination ({lane}) is available again"
                )?;
            }
            SessionEvent::WokeUp { client } => {
                write!(f, "[{client}] ☕☀️ Done sleeping")?;
            }
            SessionEvent::TryingLane { client, lane } => {
                write!(f, "[{client}] Trying {lane}")?;
            }
            SessionEvent::SendingUpstream { client } => {
                write!(f, "[{client}] Sending request upstream")?;
            }
            SessionEvent::UpstreamError { client, error } => {
                write!(f, "[{client}] ⚠️ Hit an error: {error}")?;
            }
            SessionEvent::ResponseHeaders {
                client,
                status,
                mode,
            } => {
                write!(
                    f,
                    "[{client}] Got response. Status: {status}. Starting {mode} path",
                    status = StatusCode::from_u16(*status)
                        .as_ref()
                        .map(StatusCode::to_string)
                        .unwrap_or(status.to_string())
                )?;
            }
            SessionEvent::StreamDry { client } => {
                write!(
                    f,
                    "[{client}] SSE stream went dry (no activity/heartbeats for 2 minutes)"
                )?;
            }
            SessionEvent::StreamError { client, error } => {
                write!(f, "[{client}] ⚠️ Response stream error: {error}")?;
            }
            SessionEvent::EmptyCompletion { client } => {
                write!(f, "[{client}] ⚠️ Empty completion")?;
            }
            SessionEvent::ThoughtSignatureFallbackUsed {
                client,
                lane,
                provider,
                model,
                tool_call_id,
                reason,
            } => {
                let call = tool_call_id
                    .as_deref()
                    .map_or("unavailable".to_owned(), str::to_owned);
                write!(
                    f,
                    "[{client}] ⚠️ Thought-signature fallback used for {lane} ({provider}/{model}); prior reasoning context may be degraded (tool_call_id: {call}, reason: {reason})"
                )?;
            }
            SessionEvent::InvalidJson { client } => {
                write!(
                    f,
                    "[{client}] Upstream's response StatusCode is OK(200), but the payload isn't valid JSON"
                )?;
            }
            SessionEvent::PayloadError { client, error } => {
                write!(f, "[{client}] Couldn't load response payload:\n{error}")?;
            }
            SessionEvent::LaneBenched {
                client,
                lane,
                duration,
                status,
            } => {
                write!(
                    f,
                    "[{client}]  ✋ Benched {lane} for {duration}   Status: {status}",
                    status = StatusCode::from_u16(*status)
                        .as_ref()
                        .map(StatusCode::to_string)
                        .unwrap_or(status.to_string())
                )?;
            }
            SessionEvent::LaneSoftExcluded {
                client,
                lane,
                status,
            } => {
                write!(
                    f,
                    "[{client}] 🚫 Lane ({lane}) soft-excluded, Status {status}",
                    status = StatusCode::from_u16(*status)
                        .as_ref()
                        .map(StatusCode::to_string)
                        .unwrap_or(status.to_string())
                )?;
            }
            SessionEvent::SseMismatch {
                client,
                client_is_sse,
                upstream_is_sse,
            } => {
                write!(
                    f,
                    "[{client}] ⚠️ client_is_sse ({client_is_sse}) does not match upstream_is_sse ({upstream_is_sse}). This will most likely cause issues."
                )?;
                if *client_is_sse {
                    write!(
                        f,
                        "[{client}] Consider disabling streaming mode in your client."
                    )?;
                } else {
                    write!(
                        f,
                        "[{client}] This is upstream's fault as the client didn't request SSE."
                    )?;
                }
            }
            SessionEvent::RequestCompleted {
                client,
                status,
                model,
                target_model,
                key,
                path,
                duration,
            } => {
                let key_str = key.as_deref().unwrap_or("");

                let status_suffix = if *status == 200 { "💚" } else { "" };
                let target_suffix = if let Some(target_model) = target_model {
                    format!(" -> \"{target_model}\"")
                } else {
                    String::new()
                };

                let status = StatusCode::from_u16(*status)
                    .as_ref()
                    .map(StatusCode::to_string)
                    .unwrap_or(status.to_string());

                write!(
                    f,
                    "[{client}] 📨  Status: {status}{status_suffix}   API key: {key_str}   Model: \"{model}\"{target_suffix}   Path: {path} ({duration})"
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn broadcast_delivers_serialized_envelope() {
        let b = Broadcast::new();
        let mut rx = b.subscribe();
        b.send(
            "s-0123456789abcdef",
            SessionEvent::RequestStarted {
                client: "cli".into(),
                model: "fast".into(),
                path: "/v1/chat/completions".into(),
                stream: true,
            },
        );
        let env = rx.recv().await.expect("receive event");
        assert_eq!(env.session_id, "s-0123456789abcdef");
        let json = serde_json::to_value(&env).expect("serialize");
        assert_eq!(json["type"], "request_started");
        assert_eq!(json["client"], "cli");
        assert_eq!(json["model"], "fast");
        assert_eq!(json["stream"], true);
    }

    #[test]
    fn thought_signature_fallback_event_has_safe_fields() {
        let event = SessionEvent::ThoughtSignatureFallbackUsed {
            client: "cli".into(),
            lane: "lane".into(),
            provider: "google".into(),
            model: "gemini-test".into(),
            tool_call_id: Some("call-1".into()),
            reason: "missing_cached_signature".into(),
        };
        let json = serde_json::to_value(event).expect("serialize fallback event");
        assert_eq!(json["type"], "thought_signature_fallback_used");
        assert_eq!(json["tool_call_id"], "call-1");
        assert_eq!(json["reason"], "missing_cached_signature");
        assert!(json.get("signature").is_none());
    }
}

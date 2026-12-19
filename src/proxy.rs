//! The data-plane proxy: authenticate the client, resolve the requested model to a
//! routing plan, then walk that plan — acquiring a rate slot per step, rewriting the
//! model, forwarding, and failing over on retryable errors. Buffered and streaming
//! (SSE, with heartbeats) responses share the same planning + failover logic.

use alloc::sync::Arc;
use core::cell::LazyCell;
use core::cell::OnceCell;
use core::hash::{Hash, Hasher};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::hash::DefaultHasher;
use std::time::Instant;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{OriginalUri, State};
use axum::http;
use axum::http::HeaderValue;
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::BufMut;
use bytes::BytesMut;
use futures_util::TryStreamExt;
use serde_json::json;
use tokio_stream::wrappers::ReceiverStream;

use crate::config::{Alias, Protocol, ProtocolShape};
use crate::dispatch::Permit;
use crate::pool::Lane;
use crate::pool::LaneSkeleton;
use crate::pool::key_to_string_censored;
use crate::{AppState, auth, models};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

/// Optional absolute wall-clock budget for the whole request (queue + retries +
/// upstream), set by the client via this header.
const DEADLINE_HEADER: &str = "x-llm-rate-limit-proxy-deadline-ms";

/// Cooldown for a lane the provider rebuffed without saying for how long.
const DEFAULT_BENCH: Duration = Duration::from_secs(61);

/// Cooldown for a lane with an error but no specified retry delay.
const DEFAULT_BENCH_ON_ERROR: Duration = Duration::from_mins(7);

type Tx = tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>;

fn err(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(serde_json::json!({"error": {"message": message, "code": code}})),
    )
        .into_response()
}

fn parse_deadline(headers: &HeaderMap) -> Option<Instant> {
    headers
        .get(DEADLINE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|ms| Instant::now() + Duration::from_millis(ms))
}

/// Run `fut` unless the deadline elapses first; `None` means the deadline hit.
async fn with_deadline<F: core::future::Future>(
    deadline: Option<Instant>,
    fut: F,
) -> Option<F::Output> {
    match deadline {
        Some(i) => tokio::time::timeout_at(i.into(), fut).await.ok(),
        None => Some(fut.await),
    }
}

/// Shed response. Carries `Retry-After` so a shed client backs off instead of
/// hammering, and a distinct code so this is diagnosable apart from the other
/// 503s. The configured cap is deliberately not disclosed to callers.
fn overloaded() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        Json(serde_json::json!({
            "error": {"message": "proxy at capacity; retry shortly", "code": "overloaded"}
        })),
    )
        .into_response()
}

fn deadline_exceeded() -> Response {
    // Counted by the caller via record_event("deadline") where the state is in
    // scope; this only builds the response.
    err(
        StatusCode::GATEWAY_TIMEOUT,
        "deadline_exceeded",
        "request deadline exceeded",
    )
}

/// Headers we never copy from client→upstream or upstream→client.
fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
    )
}

/// Statuses worth another attempt on a different key.
///
/// 529 is not in any RFC but providers use it for "temporarily overloaded" —
/// NVIDIA returned it in production and it went straight to the client as a
/// terminal error, which is the opposite of what it means. 408 is the same
/// shape: the request timed out, not the request was wrong.
const fn is_retryable(status: u16) -> bool {
    matches!(status, 408 | 413 | 429 | 500 | 502 | 503 | 504 | 529)
}

/// Collapse a duplicated `/v1` prefix before forwarding.
///
/// Harnesses are configured with a base URL and their SDK appends the rest, and
/// the two conventions disagree about who owns the `/v1`: some want it in the
/// base, others prepend it themselves. Configure both and the client sends
/// `/v1/v1/chat/completions`. Forwarded as-is that hits a provider route which
/// doesn't exist, and the answer is a bare router "404 page not found" — plain
/// text, naming nothing, indistinguishable from a missing model.
///
/// No provider routes a repeated version segment, so collapsing it is always
/// what the caller meant, and being tolerant here costs a user nothing while
/// saving them an afternoon.
fn normalize_path(path_query: &str) -> String {
    if path_query.is_empty() {
        return String::new();
    }
    if path_query.starts_with("/v1") && !path_query.starts_with("/v1/") {
        return path_query.to_string();
    }

    format!(
        "/v1/{}",
        path_query.trim_prefix("/").trim_start_matches("v1/")
    )
}

/// The Anthropic API version to send when a client did not pick one. Pinned
/// rather than tracking latest: the version decides the response shape, and
/// silently moving it would change what clients receive without them asking.
const ANTHROPIC_VERSION: &str = "2023-06-01";

/// How long the provider asked us to stay away, from `Retry-After`. Only the
/// delta-seconds form is read — RFC 9110 also allows an HTTP-date, which needs a
/// date parser we don't carry; that form reads as "no guidance" so the caller
/// falls back to its own backoff instead of guessing at zero.
fn retry_after_from_headers(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get(header::RETRY_AFTER)?.to_str().ok()?;
    eprintln!("Retry-After (raw): {raw:#?}");
    let secs: u64 = raw.trim().parse().ok()?;
    Some(Duration::from_secs(secs))
}

/// Holds one concurrency slot, releasing it on drop so a request frees its slot
/// however it ends — success, error, deadline, or the client hanging up mid-stream
/// — without every exit path having to remember.
pub struct InflightGuard(Arc<AtomicUsize>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Claim a concurrency slot, or `None` when the proxy is already at `max`.
///
/// The slot is claimed first and handed back on refusal, so the check is a single
/// atomic and concurrent callers can never both observe room and overshoot the cap
/// the way a separate load-then-increment can.
pub fn try_admit(counter: &Arc<AtomicUsize>, max: usize) -> Option<InflightGuard> {
    if counter.fetch_add(1, Ordering::Relaxed) >= max {
        counter.fetch_sub(1, Ordering::Relaxed);
        return None;
    }
    Some(InflightGuard(counter.clone()))
}

// /// How often a request blocked by model pressure re-checks for a free permit.
// /// Slots free stochastically as generations finish, so polling fits better than
// /// a queue: there is no moment to wake a specific waiter.
// const GOVERNOR_POLL: Duration = Duration::from_millis(250);

// /// Wait for a model-concurrency permit, giving up if the deadline would pass
// /// first. Ungoverned models return immediately. `beat` is invoked once per poll
// /// so a committed stream can keep its client alive; returning false means the
// /// client is gone.
// async fn admit_model(
//     state: &Arc<AppState>,
//     model: &str,
//     deadline: Option<Instant>,
//     mut beat: impl FnMut() -> bool,
// ) -> Option<governor::ModelPermit> {
//     loop {
//         if let Some(permit) = governor::admit(&state.governor, model, Instant::now()).await {
//             return Some(permit);
//         }
//         if deadline.is_some_and(|d| Instant::now() + GOVERNOR_POLL >= d) {
//             return None;
//         }
//         tokio::time::sleep(GOVERNOR_POLL).await;
//         if !beat() {
//             return None;
//         }
//     }
// }

/// Record a finished request: one metric, one log line.
///
/// The **path** is in the line deliberately. A misconfigured harness sends a
/// path the proxy forwards verbatim, and the provider answers a bare 404 that
/// names nothing. Seeing `/v1/v1/chat/completions` in the log is the difference
/// between diagnosing that in seconds and guessing at it for an afternoon.
#[derive(Debug, Clone, Hash)]
struct RecordArgs {
    session_id: String,
    client: String,
    virtual_model: String,
    path: String,
    status: StatusCode,
    lane: Option<LaneSkeleton>,
    started: Instant,
}

fn record(
    state: &AppState,
    RecordArgs {
        session_id,
        client,
        lane,
        path,
        started,
        status,
        virtual_model,
    }: RecordArgs,
) {
    let _ = state
        .metrics
        .record_request(&client, &virtual_model, status.into());
    // Which key carried it. For a key-rotation proxy this is the one field that
    // answers "is rotation actually spreading load", and its absence hides a
    // pool quietly collapsing onto one key.
    let duration = Instant::now()
        .checked_duration_since(started)
        .map_or("None".to_string(), |x| {
            humantime::format_duration(x).to_string()
        });
    state.events.send(
        session_id,
        crate::events::SessionEvent::RequestCompleted {
            client,
            status: status.into(),
            model: virtual_model,
            target_model: lane.as_ref().map(|x| x.model.clone()),
            key: lane
                .as_ref()
                .map(|x| key_to_string_censored(&x.key).to_owned()),
            path,
            duration,
        },
    );
}

/// Take the rebuffed lane out of rotation for as long as the provider asked, or
/// a short default. A key that just answered 429 will answer the same way to the
/// next request, so without this every request pays to rediscover it.
fn bench_lane(
    state: &AppState,
    lane: &Lane,
    status: StatusCode,
    cooldown: Option<Duration>,
    client: &str,
    session_id: &str,
) {
    let cooldown = cooldown.unwrap_or(DEFAULT_BENCH);

    lane.bench(Instant::now() + cooldown);
    let _ = state.metrics.record_event("lane_benched");
    // Retries are invisible in the access log, which only records how a
    // request finally ended. Without this line an operator can see that the
    // governor engaged but has no way to count the pushback behind it.
    state.events.send(
        session_id,
        crate::events::SessionEvent::LaneBenched {
            client: client.to_owned(),
            lane: lane.to_string_brief(),
            duration: humantime::format_duration(cooldown).to_string(),
            status: status.into(),
        },
    );
}

// --- Routing plan ------------------------------------------------------------

// /// One attempt in a request's routing plan: which provider to target (any if
// /// `None`) and what model to send (unchanged if `None`).
// #[derive(Debug)]
// struct PlanStep {
//     provider: Option<String>,
//     model: Option<String>,
// }

// /// Resolve the requested model to an ordered plan. An alias expands to its fallback
// /// targets; a plain model becomes up to a few "any lane, unchanged model" steps so
// /// key-level failover still applies.
// fn resolve_plan(
//     model: Option<&str>,
//     aliases: &[Alias],
//     pool_len: usize,
//     offering: &[String],
// ) -> Vec<PlanStep> {
//     if let Some(name) = model
//         && let Some(alias) = aliases.iter().find(|a| a.name == name)
//     {
//         // Group targets by model in order of first appearance
//         let mut models = Vec::new();
//         for t in &alias.targets {
//             if !models.contains(&t.model) {
//                 models.push(t.model.clone());
//             }
//         }
//         let mut steps = Vec::new();
//         for m in models {
//             for t in alias.targets.iter().filter(|t| t.model == m) {
//                 steps.push(PlanStep {
//                     provider: Some(t.provider.clone()),
//                     model: Some(t.model.clone()),
//                 });
//             }
//         }
//         return steps;
//     }
//     // Try the providers whose catalog actually lists this model first. Sending it
//     // to one that doesn't spends a rate slot to earn a 404 and then fails over,
//     // so with several providers configured this is the difference between one
//     // clean call and a tour of every key.
//     let mut steps: Vec<PlanStep> = offering
//         .iter()
//         .map(|p| PlanStep {
//             provider: Some(p.clone()),
//             model: None,
//         })
//         .collect();
//     // Always keep at least one unrestricted attempt: a catalog can be stale, or
//     // never fetched at all, and being wrong about that must not strand a request.
//     let anywhere = pool_len.clamp(1, 4).saturating_sub(steps.len()).max(1);
//     steps.extend((0..anywhere).map(|_| PlanStep {
//         provider: None,
//         model: None,
//     }));
//     steps
// }

fn requested_model(body: &serde_json::Value) -> Option<String> {
    body.get("model")
        .and_then(|m| m.as_str())
        .map(str::to_string)
}

/// Conversation identity for sticky routing: the model plus the opening messages.
/// An agent session appends to its transcript every turn but never rewrites the
/// head, so hashing the head yields the same value each turn while the tail grows
/// — which is exactly the prefix the upstream would have cached. `None` for
/// requests with no `messages` array, which carry no conversation to pin.
fn session_key(body: &serde_json::Value) -> Option<u64> {
    let messages = body.get("messages")?.as_array()?;
    let mut h = DefaultHasher::new();
    body.get("model")
        .and_then(|m| m.as_str())
        .unwrap_or_default()
        .hash(&mut h);
    if let Some(msg) = messages.first() {
        msg.to_string().hash(&mut h);
    }
    Some(h.finish())
}

/// Ask the upstream to report exact token counts in the final SSE frame by
/// setting `stream_options.include_usage`.
///
/// Without it a streamed response carries no usage at all and token figures have
/// to be guessed from frame counts. Returns `None` when there is nothing to do:
/// a body that isn't a JSON object, or one where the client already set
/// `stream_options` — their choice wins over our accounting.
fn inject_usage(body: &serde_json::Value) -> Option<Bytes> {
    let mut v = body.clone();
    let obj = v.as_object_mut()?;
    if obj.contains_key("stream_options") {
        return None;
    }
    obj.insert(
        "stream_options".to_string(),
        serde_json::json!({"include_usage": true}),
    );
    serde_json::to_vec(&v).ok().map(Bytes::from)
}

/// Return `body` with its `model` field replaced, or unchanged if there's no
/// override or the body isn't a JSON object.
fn rewrite_model(body: &Bytes, model: Option<&str>) -> Bytes {
    let Some(model) = model else {
        return body.clone();
    };
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(mut v) => {
            if let Some(obj) = v.as_object_mut() {
                obj.insert(
                    "model".to_string(),
                    serde_json::Value::String(model.to_string()),
                );
                if let Ok(bytes) = serde_json::to_vec(&v) {
                    return Bytes::from(bytes);
                }
            }
            body.clone()
        }
        Err(_) => body.clone(),
    }
}

fn build_request(
    state: &Arc<AppState>,
    permit: &Permit,
    method: &reqwest::Method,
    path_query: &str,
    fwd_headers: &[(String, String)],
    body: Bytes,
) -> reqwest::RequestBuilder {
    let path_query = if permit.no_v1 {
        path_query.strip_prefix("/v1").unwrap_or(path_query)
    } else {
        path_query
    };
    let url = format!("{}{}", permit.base_url, path_query);
    let mut rb = state.http.request(method.clone(), &url);
    for (n, v) in fwd_headers {
        rb = rb.header(n, v);
    }
    match permit.protocol {
        Protocol::OpenAi | Protocol::OpenAiGemini => {
            rb = rb.header("authorization", format!("Bearer {}", permit.key));
        }
        // Anthropic authenticates with `x-api-key` and requires a version on every
        // request. A client that sent its own version keeps it: that header pins
        // the response shape it is prepared to parse, which is its call, not ours.
        Protocol::Anthropic => {
            rb = rb.header("x-api-key", permit.key.as_str());
            if !fwd_headers
                .iter()
                .any(|(n, _)| n.eq_ignore_ascii_case("anthropic-version"))
            {
                rb = rb.header("anthropic-version", ANTHROPIC_VERSION);
            }
        }
        Protocol::Gemini => {
            rb = rb.header("x-goog-api-key", permit.key.as_str());
        }
    }
    rb.body(body)
}

// --- Model catalog -----------------------------------------------------------

/// Answer `/v1/models` by merging every provider's catalog with the configured
/// aliases, refreshing any provider whose copy has expired.
async fn serve_catalog(
    state: &Arc<AppState>,
    aliases: &[Alias],
    deadline: Option<Instant>,
) -> Response {
    let providers: Vec<String> = {
        let store = state.store.lock().unwrap();
        store.providers.iter().map(|p| p.name.clone()).collect()
    };

    let mut catalogs = Vec::with_capacity(providers.len());
    for provider in &providers {
        if let Some(cached) = state.catalog.fresh(provider, Instant::now()) {
            catalogs.push(cached);
            continue;
        }
        match fetch_catalog(state, provider, deadline).await {
            Some(models) => {
                state.catalog.put(provider, models.clone(), Instant::now());
                catalogs.push(models);
            }
            // One provider being unreachable must not blank the whole catalog:
            // fall back to what we last saw, and simply omit a provider we have
            // never reached.
            None => {
                if let Some(stale) = state.catalog.stale(provider) {
                    catalogs.push(stale);
                }
            }
        }
    }

    Json(models::merge(&catalogs, aliases, &state.context_limits)).into_response()
}

/// Fetch one provider's catalog. Takes a rate slot like any other upstream call
/// — it is a real request against that key's budget, cache or not.
async fn fetch_catalog(
    state: &Arc<AppState>,
    provider: &str,
    deadline: Option<Instant>,
) -> Option<Vec<serde_json::Value>> {
    let permit = with_deadline(
        deadline,
        state.dispatch.acquire_for(Some(provider), None, None),
    )
    .await??;
    let path = match permit.protocol {
        Protocol::Gemini => "/v1beta/models",
        _ if permit.no_v1 => "/models",
        _ => "/v1/models",
    };
    let rb = state.http.get(format!("{}{}", permit.base_url, path));
    let rb = match permit.protocol {
        Protocol::OpenAi | Protocol::OpenAiGemini => {
            rb.header("authorization", format!("Bearer {}", permit.key))
        }
        Protocol::Anthropic => rb
            .header("x-api-key", permit.key.as_str())
            .header("anthropic-version", ANTHROPIC_VERSION),
        Protocol::Gemini => rb.header("x-goog-api-key", permit.key.as_str()),
    };
    let resp = rb.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    // Deserialize via serde_json rather than reqwest's `json()`: that helper sits
    // behind a feature only the dev-dependency enables, so using it here builds
    // under `cargo test` (features unify across dev-deps) and fails a real build.
    let body = resp.bytes().await.ok()?;
    Some(models::extract(&serde_json::from_slice(&body).ok()?))
}

// --- Entry point -------------------------------------------------------------

/// Proxy handler entry point for incoming requests.
///
/// # Panics
///
/// Panics if constructing the response body fails.
#[allow(clippy::too_many_lines)]
pub async fn handle(
    State(state): State<Arc<AppState>>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // Wall clock for the access line: what the client actually waited, including
    // queueing and retries, not just the last upstream hop.
    let t0 = Instant::now();
    if state.setup_required.load(Ordering::Relaxed) {
        return err(
            StatusCode::SERVICE_UNAVAILABLE,
            "setup_required",
            "setup required",
        );
    }

    // Keyed auth: a valid client key must be presented. Its label is the metrics
    // dimension for "who" — trusted (admin-set), never the secret.
    let clients = { state.store.lock().unwrap().clients.clone() };
    // Anthropic-native clients send `x-api-key`; the OpenAI world sends
    // `Authorization: Bearer`. Accept either, so a client authenticates the way
    // its own protocol says to rather than the way this proxy would prefer.
    let client = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .or_else(|| headers.get("x-api-key").and_then(|v| v.to_str().ok()))
        .and_then(|k| auth::verify_client_key(k, &clients));
    let Some(client) = client else {
        let _ = state.metrics.record_event("unauthorized");
        return err(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid API key",
        );
    };

    if state.pool.load().is_empty() {
        return err(
            StatusCode::SERVICE_UNAVAILABLE,
            "no_capacity",
            "no enabled provider keys",
        );
    }

    // Shed before parsing: an agent transcript is a large body and the paths below
    // walk it more than once, so a flood must be turned away before that cost is
    // paid. The guard rides the whole request and frees its slot on drop.
    let max_inflight = { state.store.lock().unwrap().settings.max_inflight };
    let Some(inflight_guard) = try_admit(&state.inflight, max_inflight) else {
        let _ = state.metrics.record_event("shed");
        return overloaded();
    };

    // Common request shape for both paths.
    let deadline = parse_deadline(&headers);
    let path_query = normalize_path(
        uri.path_and_query()
            .map_or("/v1", axum::http::uri::PathAndQuery::as_str),
    );
    let aliases = { state.store.lock().unwrap().aliases.clone() };

    // Catalog requests are answered locally rather than forwarded. Forwarding
    // would spend rate budget on a poll, return whichever provider won the lane,
    // and hide every alias — which are routable names a harness can only learn
    // about from here.
    // Matched on the normalized path, not the raw one: a harness sending the
    // doubled prefix asks for its catalog down the same wrong path as everything
    // else, and routing decisions must see what forwarding will see.
    let route = path_query.split('?').next().unwrap_or_default();
    if method == Method::GET && route == "/v1/models" {
        return serve_catalog(&state, &aliases, deadline).await;
    }

    // `/v1/props` is llama.cpp's, and harnesses poll it for `n_ctx` because it is
    // the only endpoint in common use that states a context window at all. Left
    // unhandled it forwards upstream, spends a rate slot, and earns a 404 — so a
    // client asking the one question we can now answer gets nothing, and pays for
    // the privilege.
    //
    // Answered only once a ceiling has actually been learned. A guess here is
    // worse than silence: silence leaves the client on its own default, while a
    // wrong n_ctx is a number it will trust.
    if method == Method::GET && route == "/v1/props" {
        let Some(n_ctx) = state.context_limits.smallest() else {
            return err(
                StatusCode::NOT_FOUND,
                "unknown_context",
                "no context window observed yet for any model",
            );
        };
        record(
            &state,
            RecordArgs {
                session_id: format!("r-{}", state.next_request_id()),
                client,
                virtual_model: "props".into(),
                path: path_query,
                status: StatusCode::OK,
                lane: None,
                started: t0,
            },
        );
        return Json(serde_json::json!({
            "default_generation_settings": { "n_ctx": n_ctx },
            "n_ctx": n_ctx,
            "total_slots": 1,
        }))
        .into_response();
    }

    // Parsed exactly once. Four helpers need to look inside the body and an
    // agent transcript is the largest thing this process handles, so parsing it
    // per-helper was the most expensive avoidable work on the hot path. A body
    // that isn't JSON simply answers `None` to all of them and is forwarded
    // untouched, which is what a passthrough proxy should do anyway.
    let parsed: Option<serde_json::Value> = serde_json::from_slice(&body).ok();

    let requested = parsed.as_ref().and_then(requested_model);

    let Some(model_label) = requested.clone() else {
        return err(
            StatusCode::BAD_REQUEST,
            "no_model_requested",
            "the request didn't provide a model",
        );
    };
    let session = parsed.as_ref().and_then(session_key);
    let session_id = match session {
        Some(h) => format!("s-{h:016x}"),
        None => format!("r-{}", state.next_request_id()),
    };

    // What the harness asked for, in counts and sizes only. Conversation depth
    // and output budget are the two that explain a bill; temperature and tool
    // count explain behaviour that otherwise looks like the model changing.
    if let Some(v) = parsed.as_ref() {
        let n = |k: &str| {
            v.get(k)
                .and_then(|x| x.as_array())
                .map_or(0, |a| a.len() as u64)
        };
        let temp_x100 = v
            .get("temperature")
            .and_then(serde_json::Value::as_f64)
            .map_or(0, |t| {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                {
                    (t * 100.0) as u64
                }
            });
        let max_tok = v
            .get("max_tokens")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let _ = state
            .metrics
            .record_shape(&client, n("messages"), n("tools"), max_tok, temp_x100);
    }

    let client_is_sse = parsed.as_ref().is_some_and(wants_stream);
    state.metrics.record_stream_mix(client_is_sse);

    state.events.send(
        session_id.clone(),
        crate::events::SessionEvent::RequestStarted {
            client: client.clone(),
            model: model_label.clone(),
            path: path_query.clone(),
            stream: client_is_sse,
        },
    );

    let core_args = HandleCoreArgs {
        state: state.clone(),
        request_method: method,
        request_headers: headers,
        request_body: body,
        path: path_query.clone(),
        virtual_model: model_label.clone(),
        client_is_sse,
        session,
        session_id: session_id.clone(),
        client: client.clone(),
        request_started: t0,
    };

    let deadline_record_args = RecordArgs {
        session_id,
        client,
        virtual_model: model_label,
        path: path_query,
        status: StatusCode::GATEWAY_TIMEOUT,
        lane: None,
        started: t0,
    };

    if client_is_sse {
        // Streaming: commit 200 text/event-stream now and drive the request in a worker
        // that heartbeats while it paces/retries, then relays the upstream SSE body.
        let (tx, rx): (Tx, _) = tokio::sync::mpsc::channel(16);

        let heartbeat_tx = tx.clone();
        let heartbeat_task = tokio::spawn(async move {
            while heartbeat_tx.send(HEARTBEAT_FRAME).await.is_ok() {
                tokio::time::sleep(HEARTBEAT_INTERVAL).await;
            }
        });

        tokio::spawn(async move {
            let _active_guard = state.metrics.track_active();
            let _inflight_guard = inflight_guard; // move them here so that they don't stop counting prematurely

            let sse = match with_deadline(deadline, handle_core(core_args)).await {
                None => {
                    let _ = state.metrics.record_event("deadline");
                    record(&state, deadline_record_args);

                    sse_error(StatusCode::GATEWAY_TIMEOUT.into())
                }
                Some((StatusCode::OK, _, full_sse_history)) => full_sse_history,
                Some((status, _, _)) => sse_error(status.into()),
            };

            heartbeat_task.abort();

            let _ = tx.send(Ok(sse)).await;
        });

        Response::builder()
            .header(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            )
            .body(Body::from_stream(ReceiverStream::new(rx)))
            .expect("Failed to construct streamed response")
    } else {
        let _active_guard = state.metrics.track_active();

        match with_deadline(deadline, handle_core(core_args)).await {
            None => {
                let _ = state.metrics.record_event("deadline");
                record(&state, deadline_record_args);

                deadline_exceeded()
            }
            Some((status, headers, body)) => {
                let mut response = Response::builder().status(StatusCode::OK);

                // for (key, value) in headers.iter().flat_map(|x| x.iter()) {
                //     response = response.header(key, value);
                // }

                if let Some(headers) = headers
                    && let Some(content_type) = headers.get(reqwest::header::CONTENT_TYPE)
                    && let Ok(content_type) = HeaderValue::from_bytes(content_type.as_bytes())
                {
                    response = response.header(reqwest::header::CONTENT_TYPE, content_type);
                }

                response
                    .status(status)
                    .body(Body::from(body))
                    .expect("Failed to construct buffered response")
            }
        }
    }
}

#[derive(Debug, Clone)]
struct HandleCoreArgs {
    state: Arc<AppState>,
    request_method: Method,
    request_headers: HeaderMap,
    request_body: Bytes,
    path: String,
    virtual_model: String,
    client_is_sse: bool,
    session: Option<u64>,
    session_id: String,
    client: String,
    request_started: Instant,
}

#[allow(clippy::too_many_lines)]
async fn handle_core(
    HandleCoreArgs {
        state,
        request_method,
        request_headers,
        request_body,
        path,
        client_is_sse,
        virtual_model,
        session,
        session_id,
        client,
        request_started,
    }: HandleCoreArgs,
) -> (StatusCode, Option<HeaderMap>, Bytes) {
    let fwd_headers: Vec<(String, String)> = request_headers
        .iter()
        .filter(|(n, _)| {
            !n.as_str().eq_ignore_ascii_case("authorization")
                && !n.as_str().eq_ignore_ascii_case("x-api-key")
                && !is_hop_by_hop(n.as_str())
        })
        .filter_map(|(n, v)| {
            v.to_str()
                .ok()
                .map(|v| (n.as_str().to_string(), v.to_string()))
        })
        .collect();

    // let mut excluded: HashSet<LaneSkeleton> = HashSet::default();

    let pool = state.pool.clone();
    let mut attempt = 0usize;
    let mut skip_usage_injection = false;

    'attempt: loop {
        tokio::task::yield_now().await;
        attempt += 1;
        state.events.send(
            session_id.clone(),
            crate::events::SessionEvent::AttemptStarted {
                client: client.clone(),
                attempt,
            },
        );

        let alias_exists = {
            let aliases = &state.store.lock().unwrap().aliases;
            aliases.iter().any(|a| a.name == virtual_model)
        };
        if !alias_exists {
            state.events.send(
                session_id.clone(),
                crate::events::SessionEvent::UnknownModel {
                    client: client.clone(),
                    model: virtual_model.clone(),
                },
            );

            let headers = HeaderMap::from_iter([(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )]);

            let body = serde_json::to_vec(&serde_json::json!({
                "error": {
                    "message": format!("virtual model not found: {virtual_model}"),
                    "code": "unknown_model"
                }
            }))
            .unwrap_or_default()
            .into();

            return (StatusCode::NOT_FOUND, Some(headers), body);
        }

        // let mut excluded: HashSet<LaneSkeleton> = HashSet::default();

        let queued_at = Instant::now();
        state.events.send(
            session_id.clone(),
            crate::events::SessionEvent::WaitingForSlot {
                client: client.clone(),
                model: virtual_model.clone(),
            },
        );
        let route_path = path.split('?').next().unwrap_or(&path);
        let want_protocol = ProtocolShape::of_route(route_path);
        let rate_slot = state
            .dispatch
            .acquire_for_alias(&virtual_model, session, Some(want_protocol))
            .await;

        let Some(permit) = rate_slot else {
            state.events.send(
                session_id.clone(),
                crate::events::SessionEvent::NoPermit {
                    client: client.clone(),
                },
            );
            let headers = HeaderMap::from_iter([(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )]);
            let body = serde_json::to_vec(&serde_json::json!({
                "error": {
                    "message": format!("no eligible provider for model: {virtual_model}"),
                    "code": "no_eligible_provider"
                }
            }))
            .unwrap_or_default()
            .into();
            return (StatusCode::SERVICE_UNAVAILABLE, Some(headers), body);
        };

        let lane = &permit.lane;
        let cooldown_until = lane.cooldown_ends(Instant::now());

        if let Some(time) = cooldown_until.and_then(|t| t.checked_add(Duration::from_secs(1))) {
            let duration = time
                .checked_duration_since(Instant::now())
                .map_or("None".to_string(), |x| {
                    humantime::format_duration(x).to_string()
                });
            state.events.send(
                session_id.clone(),
                crate::events::SessionEvent::Sleeping {
                    client: client.clone(),
                    lane: lane.to_string_brief(),
                    duration,
                },
            );

            tokio::time::sleep_until(time.into()).await;
            state.events.send(
                session_id.clone(),
                crate::events::SessionEvent::WokeUp {
                    client: client.clone(),
                },
            );
        }

        let _ = state
            .metrics
            .record_queue_wait(Instant::now().saturating_duration_since(queued_at));

        state.events.send(
            session_id.clone(),
            crate::events::SessionEvent::TryingLane {
                client: client.clone(),
                lane: lane.to_string_brief(),
            },
        );

        let out_body = rewrite_model(&request_body, Some(lane.model.as_str()));
        let out_body = if lane.protocol == Protocol::Gemini {
            crate::gemini_openai::openai_to_native(
                serde_json::from_slice(&out_body).unwrap_or_default(),
            )
            .to_string()
            .into()
        } else {
            out_body
        };
        let (out_body, did_inject_usage) =
            if !skip_usage_injection && client_is_sse && lane.protocol.is_openai_compatible() {
                match serde_json::from_slice::<serde_json::Value>(&out_body)
                    .ok()
                    .and_then(|body| inject_usage(&body))
                {
                    Some(injected) => (injected, true),
                    None => (out_body, false),
                }
            } else {
                (out_body, false)
            };
        let (out_body, fallback_result) = if lane.protocol == Protocol::OpenAiGemini {
            let prepared = state
                .thought_signatures
                .prepare_request(&out_body, &session_id)
                .await;
            let fallback_result = prepared.clone();
            (prepared.body, Some(fallback_result))
        } else {
            (out_body, None)
        };

        if let Some(prepared) = fallback_result {
            if prepared.found + prepared.not_found > 0 {
                state.events.send(
                    session_id.clone(),
                    crate::events::SessionEvent::ThoughtSignatureLookup {
                        client: client.clone(),
                        found: prepared.found,
                        not_found: prepared.not_found,
                    },
                );
            }
            if prepared.fallback_used {
                state.events.send(
                    session_id.clone(),
                    crate::events::SessionEvent::ThoughtSignatureFallbackUsed {
                        client: client.clone(),
                        lane: lane.to_string_brief(),
                        provider: lane.provider.clone(),
                        model: lane.model.clone(),
                        tool_call_id: prepared.tool_call_id,
                        reason: "missing_cached_signature".to_owned(),
                    },
                );
            }
        }
        let upstream_at = Instant::now();

        state.events.send(
            session_id.clone(),
            crate::events::SessionEvent::SendingUpstream {
                client: client.clone(),
            },
        );

        let deadline = upstream_at.checked_add(Duration::from_mins(15));

        let upstream_path = if lane.protocol == Protocol::Gemini {
            let method = if client_is_sse {
                "streamGenerateContent"
            } else {
                "generateContent"
            };
            format!("/v1beta/models/{}:{}", lane.model, method)
        } else {
            path.clone()
        };

        let upstream = with_deadline(
            deadline,
            build_request(
                &state,
                &permit,
                &request_method,
                &upstream_path,
                &fwd_headers,
                out_body,
            )
            .send(),
        )
        .await;

        let elapsed = Instant::now().saturating_duration_since(upstream_at);

        if elapsed.as_secs() > 7 * 60 {
            let cooldown = elapsed.saturating_mul(2);

            let _ = state.metrics.record_event("deadline");

            for matching_lane in pool
                .load()
                .lanes()
                .values()
                // no need to bench fully excluded lanes
                // .filter(|&x| !excluded.contains(&x.into()))
                .filter(|&x| x.model == lane.model && x.provider == lane.provider)
            {
                bench_lane(
                    &state,
                    matching_lane,
                    StatusCode::GATEWAY_TIMEOUT,
                    Some(cooldown),
                    &client,
                    &session_id,
                );
            }
        }

        let Some(upstream) = upstream else {
            continue 'attempt;
        };

        let upstream = match upstream {
            Ok(response) => response,
            Err(e) => {
                bench_lane(
                    &state,
                    lane,
                    StatusCode::BAD_GATEWAY,
                    Some(DEFAULT_BENCH_ON_ERROR),
                    &client,
                    &session_id,
                );

                state.events.send(
                    session_id.clone(),
                    crate::events::SessionEvent::UpstreamError {
                        client: client.clone(),
                        error: e.to_string(),
                    },
                );
                continue 'attempt;
            }
        };

        let status = upstream.status();
        let headers = upstream.headers().to_owned();

        let upstream_is_sse = status == StatusCode::OK
            && headers
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.trim().starts_with("text/event-stream"));

        state.events.send(
            session_id.clone(),
            crate::events::SessionEvent::ResponseHeaders {
                client: client.clone(),
                status: status.into(),
                mode: if upstream_is_sse { "SSE" } else { "Buffered" }.to_owned(),
            },
        );

        let maybe_retry_after = retry_after_from_headers(&headers);

        // status and headers from the SSE initial 200 response aren't useful for further
        // forensics, discard them
        let status = (!upstream_is_sse).then_some(status);
        let headers = (!upstream_is_sse).then_some(headers);

        // The main read starts here.
        //
        // boilerplate for the SSE path
        let payload: Result<Bytes, Option<serde_json::Value>> = if upstream_is_sse {
            use tokio_stream::StreamExt;

            let raw_sse_stream = upstream
                .bytes_stream()
                .timeout(Duration::from_mins(2))
                .inspect_err(|_| {
                    state.events.send(
                        session_id.clone(),
                        crate::events::SessionEvent::StreamDry {
                            client: client.clone(),
                        },
                    );
                })
                .map_while(core::result::Result::ok);
            tokio::pin!(raw_sse_stream);

            let first_token_time = OnceCell::new();
            let mut last_retry_after = DEFAULT_BENCH_ON_ERROR;
            let mut sse_events = sse_stream::SseStream::from_bytes_stream(raw_sse_stream);

            let mut buffer = BytesMut::new();

            loop {
                match sse_events.next().await {
                    None => break Err(None),
                    Some(Err(err)) => {
                        state.events.send(
                            session_id.clone(),
                            crate::events::SessionEvent::StreamError {
                                client: client.clone(),
                                error: err.to_string(),
                            },
                        );

                        bench_lane(
                            &state,
                            lane,
                            StatusCode::BAD_GATEWAY,
                            Some(
                                last_retry_after
                                    .clamp(Duration::from_mins(2), Duration::from_hours(24)),
                            ),
                            &client,
                            &session_id,
                        );

                        continue 'attempt;
                    }
                    Some(Ok(event)) => {
                        if let Some(retry) = event.retry {
                            last_retry_after = Duration::from_millis(retry);
                        }
                        if let Some(data) = event.data.clone() {
                            let maybe_json = LazyCell::new(|| {
                                serde_json::from_str::<serde_json::Value>(&data).ok()
                            });

                            let _ = first_token_time.set(Instant::now());

                            buffer.put(event.encode().expect(
                                "Failed to re-encode just-decoded SSE event. \
                                This should never happen.",
                            ));

                            // eprintln!(
                            //     "[{client}] Received and stored {} SSE bytes total",
                            //     buffer.len()
                            // );

                            // API signaled that we're successfully done
                            if (lane.protocol.is_openai_compatible() && data == "[DONE]")
                                || (lane.protocol == Protocol::OpenAiGemini
                                    && maybe_json
                                        .as_ref()
                                        .and_then(|x| x.pointer("/candidates/0/finishReason"))
                                        .is_some_and(|x| !x.is_null()))
                                || (lane.protocol == Protocol::Anthropic
                                    && maybe_json
                                        .as_ref()
                                        .and_then(|x| x.pointer("/type"))
                                        .is_some_and(|x| *x == json!("message_stop")))
                            {
                                if let Some(first_token_time) = first_token_time.get() {
                                    let _ = state.metrics.record_ttft(
                                        &virtual_model,
                                        u64::try_from(
                                            first_token_time
                                                .saturating_duration_since(upstream_at)
                                                .as_millis(),
                                        )
                                        .unwrap_or(u64::MAX),
                                    );
                                }

                                break Ok(buffer.freeze());
                            // Mid-stream error
                            } else if (lane.protocol.is_openai_compatible()
                                && maybe_json
                                    .as_ref()
                                    .and_then(|x| x.pointer("/error"))
                                    .is_some_and(|x| !x.is_null()))
                                || (lane.protocol == Protocol::Anthropic
                                    && maybe_json
                                        .as_ref()
                                        .and_then(|x| x.pointer("/type"))
                                        .is_some_and(|x| *x == json!("error")))
                            {
                                break Err(maybe_json.to_owned());
                            }
                        }
                    }
                }
            }
        // boilerplate for the buffered path
        } else {
            let payload = with_deadline(deadline, upstream.bytes()).await;

            let elapsed = Instant::now().saturating_duration_since(upstream_at);

            if elapsed.as_secs() > 7 * 60 {
                let cooldown = elapsed.saturating_mul(2);

                let _ = state.metrics.record_event("deadline");

                for matching_lane in pool
                    .load()
                    .lanes()
                    .values()
                    // no need to bench fully excluded lanes
                    // .filter(|&x| !excluded.contains(&x.into()))
                    .filter(|&x| x.model == lane.model && x.provider == lane.provider)
                {
                    bench_lane(
                        &state,
                        matching_lane,
                        StatusCode::GATEWAY_TIMEOUT,
                        Some(cooldown),
                        &client,
                        &session_id,
                    );
                }
            }

            let Some(payload) = payload else {
                continue 'attempt;
            };

            match payload {
                Ok(payload) => {
                    let maybe_json = serde_json::from_slice::<serde_json::Value>(&payload);

                    if let Ok(parsed_payload) = maybe_json {
                        if status == Some(StatusCode::OK) {
                            let is_embeddings = path.ends_with("/embeddings")
                                || path.contains(":embedContent")
                                || path.contains(":batchEmbedContents");
                            if is_empty_completion(&parsed_payload, is_embeddings) {
                                state.events.send(
                                    session_id.clone(),
                                    crate::events::SessionEvent::EmptyCompletion {
                                        client: client.clone(),
                                    },
                                );

                                bench_lane(
                                    &state,
                                    lane,
                                    StatusCode::BAD_GATEWAY,
                                    Some(DEFAULT_BENCH_ON_ERROR),
                                    &client,
                                    &session_id,
                                );

                                continue 'attempt;
                            }

                            // On a buffered call the server generates the whole answer before
                            // it sends anything, so "time to first byte" and "total time" are
                            // the same number and there is no separate generation window.
                            // Recording it as TTFT is still true — it is when the client
                            // could first have seen anything — but the speed calculation has
                            // to span the whole upstream exchange, not the part after
                            // headers, which is why that column read zero.
                            let _ = state.metrics.record_ttft(
                                &virtual_model,
                                u64::try_from(
                                    Instant::now()
                                        .saturating_duration_since(upstream_at)
                                        .as_millis(),
                                )
                                .unwrap_or(u64::MAX),
                            );

                            Ok(payload)
                        } else {
                            Err(Some(parsed_payload))
                        }
                    } else {
                        if status == Some(StatusCode::OK) {
                            state.events.send(
                                session_id.clone(),
                                crate::events::SessionEvent::InvalidJson {
                                    client: client.clone(),
                                },
                            );
                        }
                        Err(None)
                    }
                }
                Err(err) => {
                    state.events.send(
                        session_id.clone(),
                        crate::events::SessionEvent::PayloadError {
                            client: client.clone(),
                            error: format!("{err:?}"),
                        },
                    );

                    Err(None)
                }
            }
        };

        // now we make decisions based on the path-unified data

        match payload {
            // All is well, forward to the client
            Ok(payload) => {
                let payload = if lane.protocol == Protocol::OpenAiGemini
                    || lane.protocol == Protocol::Gemini
                {
                    if upstream_is_sse {
                        state
                            .thought_signatures
                            .capture_sse_response(&payload, &session_id)
                            .await;
                    } else if let Ok(response) =
                        serde_json::from_slice::<serde_json::Value>(&payload)
                    {
                        state
                            .thought_signatures
                            .capture_json_response(&response, &session_id)
                            .await;
                    }

                    let converted = if upstream_is_sse {
                        crate::gemini_openai::convert_sse(&payload)
                    } else {
                        crate::gemini_openai::convert_buffered(&payload)
                    };
                    if upstream_is_sse {
                        state
                            .thought_signatures
                            .capture_sse_response(&converted, &session_id)
                            .await;
                    } else if let Ok(response) =
                        serde_json::from_slice::<serde_json::Value>(&converted)
                    {
                        state
                            .thought_signatures
                            .capture_json_response(&response, &session_id)
                            .await;
                    }
                    converted
                } else {
                    payload
                };

                if upstream_is_sse && is_empty_sse_completion(&payload, lane.protocol) {
                    state.events.send(
                        session_id.clone(),
                        crate::events::SessionEvent::EmptyCompletion {
                            client: client.clone(),
                        },
                    );

                    bench_lane(
                        &state,
                        lane,
                        StatusCode::BAD_GATEWAY,
                        Some(DEFAULT_BENCH_ON_ERROR),
                        &client,
                        &session_id,
                    );

                    continue 'attempt;
                }
                let gen_ms = u64::try_from(
                    Instant::now()
                        .saturating_duration_since(upstream_at)
                        .as_millis(),
                )
                .unwrap_or(u64::MAX);
                let _ = state.metrics.record_latency(&virtual_model, gen_ms);

                if upstream_is_sse {
                    for line in String::from_utf8_lossy(&payload).lines() {
                        let Some(rest) = line.strip_prefix("data:") else {
                            continue;
                        };
                        let rest = rest.trim();
                        if rest == "[DONE]" || rest.is_empty() {
                            continue;
                        }
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(rest) {
                            harvest(&state.metrics, &virtual_model, gen_ms, &v);
                        }
                    }
                } else if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&payload) {
                    harvest(&state.metrics, &virtual_model, gen_ms, &v);
                }

                let _ = state.metrics.record_lane(&permit.provider);

                record(
                    &state,
                    RecordArgs {
                        session_id: session_id.clone(),
                        client: client.clone(),
                        virtual_model,
                        path,
                        status: StatusCode::OK,
                        lane: Some((lane).into()),
                        started: request_started,
                    },
                );

                if client_is_sse != upstream_is_sse {
                    state.events.send(
                        session_id,
                        crate::events::SessionEvent::SseMismatch {
                            client,
                            client_is_sse,
                            upstream_is_sse,
                        },
                    );
                }

                break (StatusCode::OK, headers, payload);
            }

            // Something went wrong, retry, but take action accordingly first
            Err(maybe_error_json) => {
                let json_status = match lane.protocol {
                    Protocol::OpenAi | Protocol::OpenAiGemini | Protocol::Gemini => {
                        maybe_error_json
                            .as_ref()
                            .and_then(|x| x.pointer("/error/code").or_else(|| x.pointer("/code")))
                            .and_then(serde_json::Value::as_u64)
                    }

                    Protocol::Anthropic => match maybe_error_json
                        .as_ref()
                        .and_then(|x| x.pointer("/error/type"))
                        .and_then(serde_json::Value::as_str)
                    {
                        Some("overloaded_error") => Some(529),
                        Some("rate_limit_error") => Some(429),
                        Some("api_error") => Some(500),
                        Some("timeout_error") => Some(504),
                        Some("authentication_error") => Some(401),
                        Some("permission_error") => Some(403),
                        Some("not_found_error") => Some(404),
                        Some("invalid_request_error") => Some(400),
                        Some("request_too_large") => Some(413),
                        _ => None, // Unknown
                    },
                };

                let json_retry_after = match lane.protocol {
                    Protocol::OpenAi | Protocol::OpenAiGemini | Protocol::Gemini => {
                        maybe_error_json
                            .as_ref()
                            .and_then(|x| {
                                x.pointer("/error/details")
                                    .or_else(|| x.pointer("/0/error/details"))
                            })
                            .and_then(serde_json::Value::as_array)
                            .iter()
                            .flat_map(|x| x.iter())
                            .find_map(|x| x.pointer("/retryDelay"))
                            .and_then(serde_json::Value::as_str)
                            // .inspect(|unparsed_retry_after_from_json| {
                            //     eprintln!("[{client}] Unparsed retry-after from JSON: {unparsed_retry_after_from_json}");
                            // })
                            .and_then(|x| x.strip_suffix("s"))
                            .map(str::parse)
                            .and_then(Result::ok)
                            .map(Duration::from_secs_f64)
                    }
                    Protocol::Anthropic => None,
                };

                // json status takes precedence, then the one from non-sse headers, then default error
                let status = json_status
                    .map(u16::try_from)
                    .and_then(Result::ok)
                    .map(StatusCode::from_u16)
                    .and_then(Result::ok)
                    .or(status)
                    .unwrap_or(StatusCode::BAD_GATEWAY);

                if status == StatusCode::BAD_REQUEST && did_inject_usage {
                    skip_usage_injection = true;
                    continue 'attempt;
                }

                // json retry-after takes precedence, then from any headers, then default
                let cooldown = json_retry_after
                    .or(maybe_retry_after)
                    .unwrap_or(DEFAULT_BENCH_ON_ERROR);

                if is_retryable(status.into()) {
                    // Bench the lane on retryable.
                    bench_lane(&state, lane, status, Some(cooldown), &client, &session_id);

                    if status == StatusCode::SERVICE_UNAVAILABLE {
                        // if the model is currently overloaded, bench all other lanes with
                        // the same model and provider
                        for matching_lane in pool
                            .load()
                            .lanes()
                            .values()
                            // do not bench the exact same lane we're on (and already benched a couple of lines above) again
                            .filter(|&x| !core::ptr::eq(Arc::as_ptr(x), Arc::as_ptr(lane)))
                            // no need to bench fully excluded lanes
                            // .filter(|&x| !excluded.contains(&x.into()))
                            .filter(|&x| x.model == lane.model && x.provider == lane.provider)
                        {
                            bench_lane(
                                &state,
                                matching_lane,
                                status,
                                Some(cooldown),
                                &client,
                                &session_id,
                            );
                        }
                    }
                } else {
                    // On unrecoverable statuses, take the lane completely out of rotation
                    state.events.send(
                        session_id.clone(),
                        crate::events::SessionEvent::LaneSoftExcluded {
                            client: client.clone(),
                            lane: lane.to_string_brief(),
                            status: status.into(),
                        },
                    );

                    if let Some(error_json) = maybe_error_json {
                        eprintln!("{error_json}");
                    }

                    bench_lane(
                        &state,
                        lane,
                        status,
                        Some(Duration::from_hours(48)),
                        &client,
                        &session_id,
                    );
                }

                state
                    .governor
                    .note_rebuff(&lane.model, &lane.key, Instant::now());
            }
        }

        // let payload = resp.bytes().await.unwrap_or_default();
        // if matches!(status, 200..300) // reportedly successful
        //     && serde_json::from_slice::<serde_json::Value>(
        //         &payload,
        //     ).as_ref().is_ok_and(is_empty_completion)
        // {
        //     bench_lane(&state, lane, 502, Some(DEFAULT_BENCH_ON_ERROR)).await;

        //     eprintln!("[{client}] ⚠️ Empty completion");
        //     continue 'attempt;
        // }
    }
}

// Did upstream answer `200 OK` with a completion containing nothing?
///
/// Providers like NVIDIA, `OpenRouter`, `vLLM`, Anthropic, or custom gateways may
/// return `200 OK` with empty completions (e.g. `choices: []`, `content: []`, or
/// empty/null message content without tool calls) when input + `max_tokens`
/// exceeds context limits or when an upstream model yields no tokens.
/// Relaying an empty completion hands the client a success carrying no answer,
/// which surfaces in agent harnesses as an internal error pointing nowhere near the cause.
///
/// Streaming chunks legitimately carry partial or empty frames, so chunk objects are excluded.
fn is_json_content_non_empty(val: &serde_json::Value) -> bool {
    match val {
        serde_json::Value::String(s) => !s.trim().is_empty(),
        serde_json::Value::Array(arr) => arr.iter().any(|item| {
            if let Some(s) = item.as_str() {
                !s.trim().is_empty()
            } else if let Some(obj) = item.as_object() {
                if let Some(t) = obj.get("text").and_then(|t| t.as_str())
                    && !t.trim().is_empty()
                {
                    return true;
                }
                if let Some(type_str) = obj.get("type").and_then(|t| t.as_str())
                    && type_str != "text"
                {
                    return true;
                }
                false
            } else {
                false
            }
        }),
        _ => false,
    }
}

fn is_choice_non_empty(ch: &serde_json::Value) -> bool {
    let Some(ch) = ch.as_object() else {
        return false;
    };

    if let Some(msg_obj) = ch
        .get("message")
        .or_else(|| ch.get("delta"))
        .and_then(|m| m.as_object())
    {
        if let Some(tool_calls) = msg_obj.get("tool_calls").and_then(|t| t.as_array())
            && !tool_calls.is_empty()
        {
            return true;
        }
        if let Some(func_call) = msg_obj.get("function_call").and_then(|f| f.as_object())
            && !func_call.is_empty()
        {
            return true;
        }
        if let Some(refusal) = msg_obj.get("refusal").and_then(|r| r.as_str())
            && !refusal.trim().is_empty()
        {
            return true;
        }
        if ["reasoning_content", "reasoning", "thinking", "thought"]
            .iter()
            .filter_map(|field| msg_obj.get(*field).and_then(|value| value.as_str()))
            .any(|text| !text.trim().is_empty())
        {
            return true;
        }
        if let Some(content) = msg_obj.get("content")
            && is_json_content_non_empty(content)
        {
            return true;
        }
    }

    if let Some(text) = ch.get("text")
        && is_json_content_non_empty(text)
    {
        return true;
    }

    false
}

fn is_anthropic_block_non_empty(block: &serde_json::Value) -> bool {
    if let Some(s) = block.as_str() {
        return !s.trim().is_empty();
    }
    if let Some(obj) = block.as_object() {
        let block_type = obj.get("type").and_then(|t| t.as_str()).unwrap_or("text");
        match block_type {
            "text" => obj
                .get("text")
                .and_then(|t| t.as_str())
                .is_some_and(|s| !s.trim().is_empty()),
            "thinking" => obj
                .get("thinking")
                .and_then(|t| t.as_str())
                .is_some_and(|s| !s.trim().is_empty()),
            "tool_use" | "tool_calls" => true,
            _ => {
                if let Some(t) = obj.get("text").and_then(|t| t.as_str()) {
                    !t.trim().is_empty()
                } else {
                    true
                }
            }
        }
    } else {
        false
    }
}

fn is_empty_sse_completion(payload: &Bytes, protocol: Protocol) -> bool {
    let text = String::from_utf8_lossy(payload);

    !text
        .split("\n\n")
        .filter_map(|event| {
            let data = event
                .lines()
                .filter_map(|line| {
                    line.strip_suffix('\r')
                        .unwrap_or(line)
                        .strip_prefix("data:")
                        .map(str::trim_start)
                })
                .collect::<Vec<_>>()
                .join("\n");
            (!data.is_empty() && data != "[DONE]").then_some(data)
        })
        .filter_map(|data| serde_json::from_str::<serde_json::Value>(&data).ok())
        .any(|value| is_sse_json_visible(&value, protocol))
}

fn is_sse_json_visible(value: &serde_json::Value, protocol: Protocol) -> bool {
    if let Some(choices) = value.get("choices").and_then(serde_json::Value::as_array) {
        return choices.iter().any(|choice| {
            is_choice_non_empty(choice)
                || choice
                    .get("delta")
                    .and_then(serde_json::Value::as_object)
                    .and_then(|delta| delta.get("tool_calls"))
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|calls| !calls.is_empty())
        });
    }
    if let Some(candidates) = value
        .get("candidates")
        .and_then(serde_json::Value::as_array)
    {
        return candidates.iter().any(|candidate| {
            candidate
                .get("content")
                .and_then(|content| content.get("parts"))
                .and_then(serde_json::Value::as_array)
                .is_some_and(|parts| parts.iter().any(is_gemini_part_non_empty))
        });
    }
    if value
        .get("text")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|text| !text.trim().is_empty())
    {
        return true;
    }
    protocol == Protocol::Anthropic && is_anthropic_sse_visible(value)
}

fn is_anthropic_sse_visible(value: &serde_json::Value) -> bool {
    value
        .pointer("/delta/text")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|text| !text.trim().is_empty())
        || value
            .pointer("/delta/thinking")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        || value
            .pointer("/delta/type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|kind| matches!(kind, "text_delta" | "thinking_delta"))
            && (value
                .pointer("/delta/text")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|text| !text.trim().is_empty())
                || value
                    .pointer("/delta/thinking")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|text| !text.trim().is_empty()))
        || value
            .pointer("/content_block/delta/text")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        || value
            .pointer("/content_block/thinking")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        || value
            .pointer("/content_block/text")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        || value.get("content").is_some_and(is_json_content_non_empty)
        || value
            .get("content_block")
            .and_then(serde_json::Value::as_object)
            .is_some_and(|block| {
                matches!(
                    block.get("type").and_then(|kind| kind.as_str()),
                    Some("tool_use")
                )
            })
}

fn is_empty_embedding(obj: &serde_json::Map<String, serde_json::Value>) -> bool {
    // OpenAI format: {"data": [{"embedding": [...], "index": 0}]}
    if let Some(data) = obj.get("data").and_then(serde_json::Value::as_array) {
        return data.is_empty()
            || data.iter().any(|item| {
                item.get("embedding")
                    .and_then(serde_json::Value::as_array)
                    .is_none_or(Vec::is_empty)
                    || item.get("index").is_none()
            });
    }
    // Gemini format: {"embedding": {"values": [...]}} or {"embeddings": [...]}
    if let Some(emb) = obj.get("embedding").and_then(serde_json::Value::as_object) {
        return emb
            .get("values")
            .and_then(serde_json::Value::as_array)
            .is_none_or(Vec::is_empty);
    }
    if let Some(embs) = obj.get("embeddings").and_then(serde_json::Value::as_array) {
        return embs.is_empty()
            || embs.iter().any(|emb| {
                emb.get("values")
                    .and_then(serde_json::Value::as_array)
                    .is_none_or(Vec::is_empty)
            });
    }
    true
}

fn is_empty_completion(v: &serde_json::Value, is_embeddings: bool) -> bool {
    let Some(obj) = v.as_object() else {
        return false;
    };

    if obj.contains_key("error") {
        return false;
    }

    if is_embeddings {
        return is_empty_embedding(obj);
    }

    let object_type = obj.get("object").and_then(|o| o.as_str());
    if matches!(
        object_type,
        Some("chat.completion.chunk" | "text_completion.chunk")
    ) {
        return false;
    }

    let msg_type = obj.get("type").and_then(|t| t.as_str());
    if matches!(
        msg_type,
        Some("message_delta" | "content_block_delta" | "message_start" | "content_block_start")
    ) {
        return false;
    }

    if obj.contains_key("data") {
        return false;
    }

    // Anthropic API format
    if msg_type == Some("message")
        || (obj.get("role").and_then(|r| r.as_str()) == Some("assistant")
            && !obj.contains_key("choices"))
    {
        let Some(content) = obj.get("content") else {
            return true;
        };
        if content.is_null() {
            return true;
        }
        if let Some(arr) = content.as_array() {
            if arr.is_empty() {
                return true;
            }
            return !arr.iter().any(is_anthropic_block_non_empty);
        }
        if let Some(s) = content.as_str() {
            return s.trim().is_empty();
        }
        return false;
    }

    // OpenAI API format
    let is_completion_object = matches!(
        object_type,
        Some("chat.completion" | "chat_completion" | "text_completion" | "completion")
    );

    if obj.contains_key("choices") || is_completion_object {
        let Some(choices) = obj.get("choices") else {
            return true;
        };
        if choices.is_null() {
            return true;
        }
        let Some(arr) = choices.as_array() else {
            return true;
        };
        if arr.is_empty() {
            return true;
        }
        return !arr.iter().any(is_choice_non_empty);
    }

    // Gemini API format
    if obj.contains_key("candidates") {
        let Some(candidates) = obj.get("candidates") else {
            return true;
        };
        if candidates.is_null() {
            return true;
        }
        let Some(arr) = candidates.as_array() else {
            return true;
        };
        if arr.is_empty() {
            return true;
        }
        return !arr.iter().any(|cand| {
            cand.as_object()
                .and_then(|c| c.get("content"))
                .and_then(|c| c.get("parts"))
                .and_then(|p| p.as_array())
                .is_some_and(|parts| parts.iter().any(is_gemini_part_non_empty))
        });
    }

    false
}

fn is_gemini_part_non_empty(part: &serde_json::Value) -> bool {
    if is_json_content_non_empty(part) {
        return true;
    }
    ["functionCall", "inlineData", "fileData", "executableCode"]
        .iter()
        .any(|field| {
            part.get(*field)
                .and_then(serde_json::Value::as_object)
                .is_some_and(|object| !object.is_empty())
        })
        || part
            .get("codeExecutionResult")
            .and_then(serde_json::Value::as_object)
            .is_some_and(|object| {
                object
                    .get("output")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|output| !output.trim().is_empty())
                    || object.contains_key("outcome")
            })
        || part.as_object().is_some_and(|object| {
            object.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "thoughtSignature" | "thought_signature" | "thought"
                )
            })
        })
}

// /// Relay a buffered upstream response back to the client, recording token usage
// /// (content-blind — only the counts from the `usage` object, never the text).
// async fn relay(
//     state: &Arc<AppState>,
//     model: &str,
//     gen_start: Instant,
//     (status, headers, payload): (u16, HeaderMap, Bytes),
// ) -> Response {
//     let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
//     let mut out = HeaderMap::new();
//     if let Some(ct) = headers.get(reqwest::header::CONTENT_TYPE)
//         && let Ok(v) = HeaderValue::from_bytes(ct.as_bytes())
//     {
//         out.insert(header::CONTENT_TYPE, v);
//     }
//     let gen_ms = gen_start.elapsed().as_millis() as u64;
//     // A refusal for being too long is the only place the real context window is
//     // ever stated. Catch it in passing so the catalog can publish it afterwards.
//     if !status.is_success()
//         && let Some(n) = std::str::from_utf8(&payload)
//             .ok()
//             .and_then(parse_context_limit)
//     {
//         state.context_limits.learn(model, n);
//     }
//     if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&payload) {
//         if status.is_success() && is_empty_completion(&v, false) {
//             return err(
//                 StatusCode::BAD_REQUEST,
//                 "empty_completion",
//                 "upstream returned a completion with no choices, which it does when \
//                  input plus max_tokens exceeds the model's context window — reduce \
//                  either and retry",
//             );
//         }
//         harvest(&state.metrics, model, gen_ms, &v).await;
//     }
//     (status, out, payload).into_response()
// }

/// Pull every measurement a response carries about itself, in either protocol.
///
/// Content-blind throughout: counts, reasons and durations, never a byte of the
/// message. The stop reason matters more than it looks — `length`/`max_tokens`
/// means the answer was cut off at the output cap, which reads as a stupid model
/// until you can see it was truncated.
///
/// Called once per buffered response, and once per `data:` frame of a stream.
/// Anthropic splits its accounting over two frames — `message_start` nests usage
/// under `message`, `message_delta` nests the stop reason under `delta` — so both
/// nestings are checked, or a streamed Anthropic request records its output and
/// none of its input.
fn harvest(metrics: &crate::metrics::Metrics, model: &str, gen_ms: u64, v: &serde_json::Value) {
    let nested_usage = v.get("message").and_then(|m| m.get("usage"));
    if let Some(u) = v.get("usage").or(nested_usage) {
        let n = |k: &str| u.get(k).and_then(serde_json::Value::as_u64).unwrap_or(0);
        // OpenAI names these prompt/completion; Anthropic names them
        // input/output. Same two numbers, so read whichever is present rather
        // than carrying the protocol down here.
        let (p, c) = match (n("prompt_tokens"), n("completion_tokens")) {
            (0, 0) => (n("input_tokens"), n("output_tokens")),
            pair => pair,
        };
        if p > 0 || c > 0 {
            let _ = metrics.record_tokens(model, p, c);
        }
        // A frame that reports no output tokens says nothing about speed;
        // recording it would average a real rate against a zero.
        if c > 0 {
            let _ = metrics.record_speed(model, c, gen_ms);
        }
        let reasoning = u
            .get("completion_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        if reasoning > 0 {
            let _ = metrics.record_extras(model, 0, reasoning);
        }
    }
    // Anthropic states how a generation ended at the top level when buffered, and
    // inside `delta` when streamed. Tool calls are blocks within `content` rather
    // than a field beside the message.
    if let Some(reason) = v
        .get("stop_reason")
        .or_else(|| v.get("delta").and_then(|d| d.get("stop_reason")))
        .and_then(|r| r.as_str())
    {
        let _ = metrics.record_finish(model, reason);
    }
    if let Some(blocks) = v.get("content").and_then(|c| c.as_array()) {
        let calls = blocks
            .iter()
            .filter(|b| b.get("type").and_then(|t| t.as_str()) == Some("tool_use"))
            .count() as u64;
        if calls > 0 {
            let _ = metrics.record_extras(model, calls, 0);
        }
    }
    if let Some(choices) = v.get("choices").and_then(|c| c.as_array()) {
        for ch in choices {
            if let Some(r) = ch.get("finish_reason").and_then(|r| r.as_str()) {
                let _ = metrics.record_finish(model, r);
            }
            let calls = ch
                .get("message")
                .and_then(|m| m.get("tool_calls"))
                .and_then(|t| t.as_array())
                .map_or(0, |a| a.len() as u64);
            if calls > 0 {
                let _ = metrics.record_extras(model, calls, 0);
            }
        }
    }
}

// --- Streaming path ----------------------------------------------------------

/// True if the client asked for a streamed response (`"stream": true`).
fn wants_stream(body: &serde_json::Value) -> bool {
    body.get("stream")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

const HEARTBEAT_FRAME: Result<Bytes, std::io::Error> =
    Ok(Bytes::from_static(": 💓\n\n".as_bytes()));

fn sse_error(code: u16) -> Bytes {
    Bytes::from(format!(
        "event: error\ndata: {{\"error\":{{\"code\":\"{code}\"}}}}\n\n"
    ))
}

// /// Acquire a slot for `provider` while emitting heartbeats so the committed stream
// /// stays alive. `Ok(None)` = no eligible lane; `Err(())` = deadline or client gone.
// #[allow(clippy::too_many_arguments)]
// async fn acquire_for_heartbeating(
//     state: &Arc<AppState>,
//     provider: Option<&str>,
//     excluded: &[usize],
//     session: Option<u64>,
//     wire: Protocol,
//     deadline: Option<Instant>,
//     tx: &Tx,
// ) -> Result<Option<Permit>, ()> {
//     let acq = state
//         .dispatch
//         .acquire_for(provider, excluded, session, Some(wire));
//     tokio::pin!(acq);
//     loop {
//         let beat = tokio::time::sleep(HEARTBEAT);
//         tokio::pin!(beat);
//         if let Some(d) = deadline {
//             let dl = tokio::time::sleep(d.saturating_duration_since(Instant::now()));
//             tokio::pin!(dl);
//             tokio::select! {
//                 r = &mut acq => return Ok(r),
//                 _ = &mut dl => return Err(()),
//                 _ = &mut beat => {
//                     if tx.send(heartbeat_frame()).await.is_err() { return Err(()); }
//                 }
//             }
//         } else {
//             tokio::select! {
//                 r = &mut acq => return Ok(r),
//                 _ = &mut beat => {
//                     if tx.send(heartbeat_frame()).await.is_err() { return Err(()); }
//                 }
//             }
//         }
//     }
// }

// /// Worker behind a committed `text/event-stream`: walk the plan (heartbeating while
// /// it paces/retries), then relay the upstream stream; terminal issues become SSE errors.
// #[allow(clippy::too_many_arguments)]
// async fn stream_proxy<'a>(
//     state: Arc<AppState>,
//     rq_method: reqwest::Method,
//     path_query: String,
//     fwd_headers: Vec<(String, String)>,
//     mut body: Bytes,
//     // The client's original body, kept only while we have added `stream_options`
//     // to it, so the addition can be undone if this model rejects the field.
//     mut fallback: Option<Bytes>,
//     deadline: Option<Instant>,
//     aliases: Vec<Alias>,
//     client: String,
//     requested: Option<String>,
//     session: Option<u64>,
//     wire: Protocol,
//     // Held for the life of the stream so `max_inflight` bounds live streams too,
//     // not just the brief window before the response is committed.
//     _inflight: InflightGuard,
//     tx: Tx,
// ) {
//     let t0 = Instant::now();
//     // let model = requested.clone().unwrap_or_else(|| "unknown".to_string());

//     let lane_pool = state.pool.read().await;
//     let lanes = lane_pool.lanes();

//     // Immediate heartbeat so the client sees the stream is live right away.
//     if tx.send(heartbeat_frame()).await.is_err() {
//         return;
//     }
//     let pool_len = state.pool.read().await.len();
//     // let offering = state.catalog.providers_offering(&lane.model);
//     // let plan = resolve_plan(requested.as_deref(), &aliases, pool_len, &offering);
//     // let last = plan.len().saturating_sub(1);
//     let mut excluded: Vec<usize> = Vec::new();
//     let mut retried_plain = false;

//     loop {
//         tokio::task::yield_now().await;

//         let lane_pool = state.pool.read().await;
//         let lanes = lane_pool.lanes();

//         let Some((lane, cooldown_until)) = select_best_lane(lanes, Instant::now()).await else {
//             // avoid spinlocking if somehow no models with cooldowns are available.
//             tokio::time::sleep(Duration::from_secs(10)).await;
//             continue;
//         };

//         if let Some(time) = cooldown_until.and_then(|t| t.checked_add(Duration::from_secs(1))) {
//             eprintln!(
//                 "\n[{client}] 💤 Sleeping for {} until the closest model-key-provider combination ({}) is available again",
//                 time.checked_duration_since(Instant::now())
//                     .map(|x| humantime::format_duration(x).to_string().as_str())
//                     .unwrap_or("None"),
//                 lane.to_string_brief()
//             );

//             tokio::time::sleep_until(time.into()).await;
//             eprintln!("[{client}] ☕☀️ Done sleeping");
//         }

//         print!("\nrs");

//         let queued_at = Instant::now();
//         let rate_slot = with_deadline(
//             deadline,
//             state.dispatch.acquire_for(
//                 Some(lane.provider.as_str()),
//                 &excluded,
//                 session,
//                 Some(wire),
//             ),
//         )
//         .await;
//         // Distinguishes "our pool is the bottleneck" from "the provider is
//         // slow" — end to end they look identical.
//         state
//             .metrics
//             .record_queue_wait(queued_at.elapsed().as_millis() as u64)
//             .await;

//         print!("✔️");
//         print!("   p");

//         for (i, step) in plan.iter().enumerate() {
//             let is_last = i == last;
//             // Heartbeat while waiting on model pressure: the 200 is already committed,
//             // so a silent wait here would look like a hung stream to the client.
//             let step_model = step.model.as_deref().unwrap_or(&model);

//             eprintln!("[{client}] Trying model {step_model}.");

//             let beat = || tx.try_send(heartbeat_frame()).is_ok() || !tx.is_closed();

//             let Some(_model_permit) = admit_model(&state, step_model, deadline, beat).await else {
//                 state.metrics.record_event("deadline").await;
//                 record(
//                     &state,
//                     RecordArgs {
//                         client: &client,
//                         virtual_model: &model,
//                         actual_model: Some(step_model),
//                         path: &path_query,
//                         status: "504",
//                         lane: None,
//                         started: t0,
//                     },
//                 )
//                 .await;

//                 let _ = tx.send(sse_error("deadline_exceeded")).await;
//                 return;
//             };

//             let queued_at = Instant::now();
//             let permit = match acquire_for_heartbeating(
//                 &state,
//                 step.provider.as_deref(),
//                 &excluded,
//                 session,
//                 wire,
//                 deadline,
//                 &tx,
//             )
//             .await
//             {
//                 Ok(Some(p)) => {
//                     state
//                         .metrics
//                         .record_queue_wait(queued_at.elapsed().as_millis() as u64)
//                         .await;
//                     p
//                 }
//                 Ok(None) => continue,
//                 Err(()) => {
//                     state.metrics.record_event("deadline").await;
//                     record(
//                         &state,
//                         RecordArgs {
//                             client: &client,
//                             virtual_model: &model,
//                             actual_model: Some(step_model),
//                             path: &path_query,
//                             status: "504",
//                             lane: None,
//                             started: t0,
//                         },
//                     )
//                     .await;
//                     let _ = tx.send(sse_error("deadline_exceeded")).await;
//                     return;
//                 }
//             };
//             // The send time comes back with the response so time-to-first-token is
//             // measured from the attempt that actually produced it, not from the
//             // first attempt of a step that retried.
//             let (sent, upstream_at) = loop {
//                 let attempt_at = Instant::now();
//                 let out_body = rewrite_model(&body, step.model.as_deref());
//                 let send = build_request(
//                     &state,
//                     &permit,
//                     &rq_method,
//                     &path_query,
//                     &fwd_headers,
//                     out_body,
//                 )
//                 .send();
//                 let sent = match with_deadline(deadline, send).await {
//                     Some(r) => r,
//                     None => {
//                         state.metrics.record_event("deadline").await;
//                         record(
//                             &state,
//                             RecordArgs {
//                                 client: &client,
//                                 virtual_model: &model,
//                                 actual_model: Some(step_model),
//                                 path: &path_query,
//                                 status: "504",
//                                 lane: None,
//                                 started: t0,
//                             },
//                         )
//                         .await;
//                         let _ = tx.send(sse_error("deadline_exceeded")).await;
//                         return;
//                     }
//                 };
//                 // A 400 right after we added `stream_options` points at this model
//                 // rejecting the field. Retry this same step with the client's original
//                 // body — a rejection we caused must not become the client's error.
//                 if matches!(&sent, Ok(r) if r.status() == reqwest::StatusCode::BAD_REQUEST)
//                     && fallback.is_some()
//                 {
//                     body = fallback.take().expect("checked above");
//                     retried_plain = true;
//                     continue;
//                 }
//                 break (sent, attempt_at);
//             };
//             match sent {
//                 Ok(resp) => {
//                     if is_retryable(resp.status().as_u16()) {
//                         bench_lane(
//                             &state,
//                             lane,
//                             resp.status().as_u16(),
//                             retry_after(resp.headers()),
//                         )
//                         .await;
//                         state
//                             .governor
//                             .note_rebuff(step_model, permit.lane_idx, Instant::now())
//                             .await;
//                         if !is_last {
//                             excluded.push(permit.lane_idx);
//                             continue;
//                         }
//                     }
//                     // Only learn from a retry that actually worked. Recording the model
//                     // on the 400 alone would blame our injection for a body the client
//                     // simply got wrong, and permanently give up exact token counts.
//                     if retried_plain && resp.status().is_success() {
//                         state.no_inject.lock().await.insert(model.clone());
//                     }
//                     record(
//                         &state,
//                         RecordArgs {
//                             client: &client,
//                             virtual_model: &model,
//                             actual_model: Some(step_model),
//                             path: &path_query,
//                             status: resp.status().as_str(),
//                             lane: Some(lane),
//                             started: t0,
//                         },
//                     )
//                     .await;
//                     state.metrics.record_lane(&permit.provider).await;
//                     stream_body(&state, &model, upstream_at, resp, deadline, &tx).await;
//                     return;
//                 }
//                 Err(_) => {
//                     if !is_last {
//                         excluded.push(lane);
//                         continue;
//                     }
//                     record(
//                         &state,
//                         RecordArgs {
//                             client: &client,
//                             virtual_model: &model,
//                             actual_model: Some(step_model),
//                             path: &path_query,
//                             status: "502",
//                             lane: Some(lane),
//                             started: t0,
//                         },
//                     )
//                     .await;
//                     let _ = tx.send(sse_error("upstream_error")).await;
//                     return;
//                 }
//             }
//         }

//         eprintln!("[{client}] Ran out of steps. Starting over in 61 seconds.");
//         tokio::time::sleep(Duration::from_secs(61)).await;
//     }
//     // record(
//     //     &state,
//     //     RecordArgs {
//     //         client: &client,
//     //         virtual_model: &model,
//     //         actual_model: None,
//     //         path: &path_query,
//     //         status: "503",
//     //         lane: None,
//     //         started: t0,
//     //     },
//     // );
//     // eprintln!("[{client}] no provider lane available for the requested model");
//     // let _ = tx.send(sse_error("no_capacity")).await;
// }

// /// Forward the upstream response body chunk-by-chunk into the client stream,
// /// measuring it on the way past.
// ///
// /// This is where time-to-first-token is a real measurement rather than an
// /// approximation: the gap to the first chunk is exactly what a user experiences
// /// as "did it hear me". Everything after that is generation speed. The final
// /// SSE frame carries usage when `stream_options` was accepted, which is what
// /// the injection exists to obtain.
// async fn stream_body(
//     state: &Arc<AppState>,
//     model: &str,
//     sent_at: Instant,
//     resp: reqwest::Response,
//     deadline: Option<Instant>,
//     tx: &Tx,
// ) {
//     use futures_util::StreamExt;
//     let mut stream = Box::pin(resp.bytes_stream());
//     let mut first_seen: Option<Instant> = None;
//     let mut tail = String::new();
//     loop {
//         match with_deadline(deadline, stream.next()).await {
//             None => {
//                 state.metrics.record_event("deadline").await;
//                 let _ = tx.send(sse_error("deadline_exceeded")).await;
//                 return;
//             }
//             Some(None) => {
//                 // Usage and finish_reason arrive in the last frames, so they are
//                 // only readable once the stream has ended.
//                 if let Some(started) = first_seen {
//                     let gen_ms = started.elapsed().as_millis() as u64;
//                     for line in tail.lines() {
//                         let Some(rest) = line.strip_prefix("data: ") else {
//                             continue;
//                         };
//                         if rest.trim() == "[DONE]" {
//                             continue;
//                         }
//                         if let Ok(v) = serde_json::from_str::<serde_json::Value>(rest) {
//                             harvest(&state.metrics, model, gen_ms, &v).await;
//                         }
//                     }
//                 }
//                 return;
//             }
//             Some(Some(Ok(chunk))) => {
//                 if first_seen.is_none() {
//                     first_seen = Some(Instant::now());
//                     state
//                         .metrics
//                         .record_ttft(model, sent_at.elapsed().as_millis() as u64)
//                         .await;
//                 }
//                 // Keep only a trailing window: usage rides in the last frames and
//                 // buffering a whole generation to find it would defeat streaming.
//                 tail.push_str(&String::from_utf8_lossy(&chunk));
//                 if tail.len() > 8192 {
//                     tail = tail.split_off(tail.len() - 4096);
//                 }
//                 if tx.send(Ok(chunk)).await.is_err() {
//                     state.metrics.record_event("client_disconnect").await;
//                     return; // client hung up
//                 }
//             }
//             Some(Some(Err(_))) => {
//                 state.metrics.record_event("stream_error").await;
//                 let _ = tx.send(sse_error("stream_error")).await;
//                 return;
//             }
//         }
//     }
// }

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::any;

    // fn with_retry_after(v: &str) -> HeaderMap {
    //     let mut h = HeaderMap::new();
    //     h.insert(header::RETRY_AFTER, HeaderValue::from_str(v).unwrap());
    //     h
    // }

    #[test]
    fn admission_stops_at_the_cap_and_frees_on_drop() {
        let counter = Arc::new(AtomicUsize::new(0));
        let first = try_admit(&counter, 2).expect("first admitted");
        let second = try_admit(&counter, 2).expect("second admitted");
        assert!(try_admit(&counter, 2).is_none(), "third exceeds the cap");
        drop(first);
        assert!(try_admit(&counter, 2).is_some(), "a freed slot is reusable");
        drop(second);
    }

    /// The counter is claimed before the cap is checked, so a refusal has to put
    /// it back — otherwise every shed permanently shrinks the pool by one and the
    /// proxy strangles itself under exactly the load the cap exists to survive.
    #[test]
    fn refused_admissions_do_not_leak_slots() {
        let counter = Arc::new(AtomicUsize::new(0));
        let _held = try_admit(&counter, 1).expect("first admitted");
        for _ in 0..5 {
            assert!(try_admit(&counter, 1).is_none());
        }
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    // /// The single most common harness misconfiguration. Two conventions disagree
    // /// about who owns the `/v1`: some SDKs want it in the base URL, others prepend
    // /// it themselves. Set both and the client sends `/v1/v1/chat/completions`,
    // /// which forwards to a provider route that does not exist and returns a bare
    // /// "404 page not found" naming nothing and pointing at nothing.
    // /// Observed in production: NVIDIA answered 529 "Service temporarily
    // /// overloaded" and it reached the client verbatim, because 529 is not in any
    // /// RFC and was not in the list. It means retry, so it must be retried.
    /// Everything an OpenAI-shaped answer reports about itself has to reach the
    /// metrics. Verified here rather than against a provider, because the
    /// provider being unavailable is exactly when these numbers matter and
    /// exactly when a live check cannot run.
    #[test]
    fn harvest_reads_usage_finish_reason_and_tool_calls() {
        let metrics = crate::metrics::Metrics::default();
        let body = serde_json::json!({
            "choices": [{
                "finish_reason": "length",
                "message": { "tool_calls": [{"id": "a"}, {"id": "b"}] }
            }],
            "usage": {
                "prompt_tokens": 100,
                "completion_tokens": 250,
                "completion_tokens_details": { "reasoning_tokens": 40 }
            }
        });
        // 250 completion tokens in 5s = 50/sec.
        harvest(&metrics, "m", 5000, &body);
        let _ = metrics.record_request("c", "m", 200);

        let stats = metrics.stats().unwrap();
        let m = &stats.models[0];
        assert_eq!(m.completion_tokens, 250, "tokens");
        assert_eq!(m.avg_tokens_per_sec, 50, "speed");
        assert_eq!(m.truncated, 1, "finish_reason=length is truncation");
        assert_eq!(m.tool_calls, 2, "tool calls");
        assert_eq!(m.reasoning_tokens, 40, "reasoning tokens");
    }

    #[test]
    fn a_success_carrying_no_choices_is_not_a_success() {
        // NVIDIA answers an over-long request with 200 OK and this exact shape:
        // no choices, null usage, no error anywhere. Verified against the
        // provider directly, with the proxy out of the path.
        let overflowed = json(
            r#"{"id":"","choices":[],"created":0,"model":"","object":"chat.completion","usage":null}"#,
        );
        assert!(
            is_empty_completion(&overflowed, false),
            "an empty choices array is never a valid completion"
        );

        // Choices empty without object: "chat.completion"
        assert!(is_empty_completion(
            &json(r#"{"id":"1","choices":[]}"#),
            false
        ));

        // Choices with empty, null, or whitespace content and no tool calls
        assert!(is_empty_completion(
            &json(r#"{"choices":[{"message":{"role":"assistant","content":""}}]}"#),
            false
        ));
        assert!(is_empty_completion(
            &json(r#"{"choices":[{"message":{"role":"assistant","content":"  \n\t"}}]}"#),
            false
        ));
        assert!(is_empty_completion(
            &json(r#"{"choices":[{"message":{"role":"assistant","content":null}}]}"#),
            false
        ));
        assert!(is_empty_completion(
            &json(r#"{"choices":[{"message":{"role":"assistant"}}]}"#),
            false
        ));

        // Anthropic format empty completions
        assert!(is_empty_completion(
            &json(r#"{"type":"message","role":"assistant","content":[]}"#),
            false
        ));
        assert!(is_empty_completion(
            &json(r#"{"type":"message","role":"assistant","content":[{"type":"text","text":""}]}"#),
            false
        ));

        // A real answer, a streaming chunk, tool calls, and an unrelated 200 must all pass.
        assert!(!is_empty_completion(
            &json(r#"{"object":"chat.completion","choices":[{"message":{"content":"hi"}}]}"#),
            false
        ));
        assert!(!is_empty_completion(
            &json(r#"{"object":"chat.completion.chunk","choices":[]}"#),
            false
        ));
        assert!(!is_empty_completion(
            &json(r#"{"data":[{"id":"m"}]}"#),
            false
        ));

        // Tool calls are valid completions, not empty
        assert!(!is_empty_completion(
            &json(
                r#"{"choices":[{"message":{"content":"","tool_calls":[{"id":"call_1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}"#
            ),
            false
        ));
        assert!(!is_empty_completion(
            &json(
                r#"{"choices":[{"message":{"content":null,"reasoning_content":"thinking only"}}]}"#
            ),
            false
        ));
        assert!(!is_empty_completion(
            &json(
                r#"{"type":"message","role":"assistant","content":[{"type":"tool_use","id":"1","name":"f","input":{}}]}"#
            ),
            false
        ));
        // Thinking blocks in Anthropic format are valid completions
        assert!(!is_empty_completion(
            &json(
                r#"{"type":"message","role":"assistant","content":[{"type":"thinking","thinking":"let me think..."}]}"#
            ),
            false
        ));
        assert!(!is_empty_completion(
            &json(
                r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"lookup","args":{"q":"x"}}}]}}]}"#
            ),
            false
        ));
        assert!(!is_empty_completion(
            &json(
                r#"{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"aW1n"}}]}}]}"#
            ),
            false
        ));
        assert!(!is_empty_completion(
            &json(r#"{"candidates":[{"content":{"parts":[{"customBlock":{"opaque":true}}]}}]}"#),
            false
        ));
        assert!(is_empty_completion(
            &json(r#"{"candidates":[{"content":{"parts":[{"thoughtSignature":"opaque"}]}}]}"#),
            false
        ));
    }

    #[test]
    fn embedding_responses_require_content_and_index() {
        assert!(is_empty_completion(&json(r#"{"data":[]}"#), true));
        assert!(is_empty_completion(
            &json(r#"{"data":[{"embedding":[]}]}"#),
            true
        ));
        assert!(is_empty_completion(
            &json(r#"{"data":[{"embedding":[0.1]}]}"#),
            true
        ));
        assert!(!is_empty_completion(
            &json(r#"{"data":[{"embedding":[0.1],"index":0}]}"#),
            true
        ));
        assert!(is_empty_completion(
            &json(r#"{"embedding":{"values":[]}}"#),
            true
        ));
        assert!(!is_empty_completion(
            &json(r#"{"embedding":{"values":[0.1]}}"#),
            true
        ));
        assert!(is_empty_completion(&json(r#"{"embeddings":[]}"#), true));
        assert!(is_empty_completion(
            &json(r#"{"embeddings":[{"values":[]}]}"#),
            true
        ));
        assert!(!is_empty_completion(
            &json(r#"{"embeddings":[{"values":[0.1]}]}"#),
            true
        ));
    }

    #[test]
    fn sse_completion_requires_visible_output() {
        assert!(
            is_empty_sse_completion(&Bytes::from("data: [DONE]\n\n"), Protocol::OpenAi,),
            "a [DONE]-only stream has no visible completion"
        );
        assert!(
            is_empty_sse_completion(
                &Bytes::from(
                    "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
                ),
                Protocol::OpenAi,
            ),
            "role and finish-only SSE frames must be empty"
        );
        assert!(
            !is_empty_sse_completion(
                &Bytes::from(
                    "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n",
                ),
                Protocol::OpenAiGemini,
            ),
            "reasoning or answer text keeps an SSE stream alive"
        );
        assert!(
            !is_empty_sse_completion(
                &Bytes::from(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-1\"}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n",
                ),
                Protocol::OpenAiGemini,
            ),
            "tool-call-only SSE frames are valid completions"
        );
        assert!(
            !is_empty_sse_completion(
                &Bytes::from(
                    "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"answer\"}}\n\n",
                ),
                Protocol::Anthropic,
            ),
            "Anthropic text deltas keep the stream alive"
        );
        assert!(
            !is_empty_sse_completion(
                &Bytes::from("data: {\"text\":\"answer\"}\n\n"),
                Protocol::OpenAi,
            ),
            "OpenAI text-completion SSE text keeps the stream alive"
        );
        assert!(
            !is_empty_sse_completion(
                &Bytes::from(
                    "data: {\"type\":\"content_block_start\",\"content_block\":{\"type\":\"text\",\"text\":\"answer\"}}\n\n",
                ),
                Protocol::Anthropic,
            ),
            "Anthropic text block starts keep the stream alive"
        );
    }

    // #[test]
    // fn a_context_ceiling_is_learned_from_the_providers_complaint() {
    //     // The exact body NVIDIA returns, captured from a real overflow.
    //     let nvidia = r#"{"message":"This model's maximum context length is 202752 tokens. However, your messages resulted in 249928 tokens. Please reduce the length of the messages.","type":"Bad Request","code":400}"#;
    //     assert_eq!(parse_context_limit(nvidia), Some(202_752));

    //     // OpenAI phrases the same complaint with a comma and lowercase however.
    //     let openai = "This model's maximum context length is 8192 tokens, however you requested 9000 tokens.";
    //     assert_eq!(parse_context_limit(openai), Some(8192));

    //     // Anything else must teach us nothing rather than a wrong number.
    //     assert_eq!(
    //         parse_context_limit(r#"{"message":"invalid api key"}"#),
    //         None
    //     );
    //     assert_eq!(parse_context_limit("maximum context length is soon"), None);
    //     assert_eq!(parse_context_limit(""), None);
    // }

    #[test]
    fn overload_and_timeout_statuses_are_retried() {
        for status in [408, 429, 500, 502, 503, 504, 529] {
            assert!(is_retryable(status), "{status} should be retried");
        }
        for status in [200, 400, 401, 403, 404, 422] {
            assert!(!is_retryable(status), "{status} must not be retried");
        }
    }

    #[test]
    fn a_doubled_version_prefix_is_collapsed() {
        assert_eq!(
            normalize_path("/v1/v1/chat/completions"),
            "/v1/chat/completions"
        );
        assert_eq!(normalize_path("/v1/v1/v1/models"), "/v1/models");
    }

    #[test]
    fn a_correct_path_is_left_alone() {
        assert_eq!(
            normalize_path("/v1/chat/completions"),
            "/v1/chat/completions"
        );
        assert_eq!(normalize_path("/v1/models"), "/v1/models");
    }

    #[test]
    fn collapsing_preserves_the_query_string() {
        assert_eq!(
            normalize_path("/v1/v1/models?limit=5"),
            "/v1/models?limit=5"
        );
    }

    /// Only a whole `/v1` segment counts — a path that merely starts with those
    /// characters is a different route.
    #[test]
    fn a_similar_looking_segment_is_not_treated_as_a_duplicate() {
        assert_eq!(normalize_path("/v1/v1beta/x"), "/v1/v1beta/x");
    }

    // fn providers_of(plan: &[PlanStep]) -> Vec<Option<&str>> {
    //     plan.iter().map(|s| s.provider.as_deref()).collect()
    // }

    // #[test]
    // fn a_plain_model_prefers_providers_that_actually_list_it() {
    //     let plan = resolve_plan(Some("m"), &[], 4, &["together".to_string()]);
    //     assert_eq!(providers_of(&plan)[0], Some("together"));
    //     assert!(
    //         plan.iter().any(|s| s.provider.is_none()),
    //         "a stale catalog must not strand the request"
    //     );
    // }

    // #[test]
    // fn with_no_catalog_knowledge_every_step_is_unrestricted() {
    //     let plan = resolve_plan(Some("m"), &[], 3, &[]);
    //     assert_eq!(providers_of(&plan), vec![None, None, None]);
    // }

    // /// An alias is an explicit instruction about where to route; catalog contents
    // /// are an inference. The explicit one wins.
    // #[test]
    // fn an_alias_still_overrides_catalog_preference() {
    //     let alias = Alias {
    //         name: "virtual".into(),
    //         targets: vec![crate::config::AliasTarget {
    //             provider: "chosen".into(),
    //             model: "real".into(),
    //         }],
    //     };
    //     let plan = resolve_plan(Some("virtual"), &[alias], 4, &["other".to_string()]);
    //     assert_eq!(providers_of(&plan), vec![Some("chosen")]);
    // }

    fn json(raw: &str) -> serde_json::Value {
        serde_json::from_str(raw).expect("test fixture is valid json")
    }

    #[test]
    fn usage_injection_adds_include_usage() {
        let out = inject_usage(&json(r#"{"model":"m","stream":true}"#)).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["stream_options"]["include_usage"], true);
        assert_eq!(v["model"], "m", "the rest of the body is untouched");
    }

    /// A client that set `stream_options` itself meant it. Our token accounting
    /// is not a good enough reason to overwrite what they asked for.
    #[test]
    fn usage_injection_leaves_a_clients_own_stream_options_alone() {
        let body = json(r#"{"model":"m","stream_options":{"include_usage":false}}"#);
        assert!(inject_usage(&body).is_none());
    }

    #[test]
    fn usage_injection_declines_a_body_that_is_not_an_object() {
        assert!(inject_usage(&json("[1,2,3]")).is_none());
        assert!(inject_usage(&serde_json::Value::Null).is_none());
    }

    /// The parse happens once, at the edge. A body that isn't JSON yields no
    /// model, no session and no stream flag, and is forwarded untouched.
    #[test]
    fn a_non_json_body_is_simply_opaque() {
        let parsed: Option<serde_json::Value> = serde_json::from_slice(b"not json").ok();
        assert!(parsed.is_none());
        assert!(parsed.as_ref().and_then(requested_model).is_none());
        assert!(parsed.as_ref().and_then(session_key).is_none());
        assert!(!parsed.as_ref().is_some_and(wants_stream));
    }

    // --- properties over untrusted input ---------------------------------
    //
    // These parsers read bytes chosen by someone else — a client's path and
    // body, an upstream's headers. The property that matters most is the dull
    // one: whatever arrives, they return a value and never panic. A panic in an
    // axum handler kills that request, and a panic reachable by any caller is a
    // denial of service with no authentication needed.

    proptest::proptest! {
        /*
        #[test]
        fn normalize_path_never_panics_and_stays_a_path(raw in ".*") {
            let out = normalize_path(&raw);
            // Collapsing only ever removes whole "/v1" segments, so the result
            // cannot grow and cannot invent a prefix the caller never sent.
            proptest::prop_assert!(out.len() <= raw.len());
            if raw.starts_with('/') {
                proptest::prop_assert!(out.starts_with('/'));
            }
            // Idempotent: normalizing an already-normal path changes nothing.
            proptest::prop_assert_eq!(normalize_path(&out), out.clone());
        }
        */

        #[test]
        fn normalize_path_leaves_no_doubled_prefix(depth in 0usize..12, tail in "[a-z/]{0,20}") {
            let raw = format!("{}{tail}", "/v1".repeat(depth));
            let out = normalize_path(&raw);
            proptest::prop_assert!(!out.starts_with("/v1/v1/"), "left a doubled prefix: {}", out);
        }

        // #[test]
        // fn retry_after_never_panics(raw in ".*") {
        //     let mut h = HeaderMap::new();
        //     if let Ok(v) = HeaderValue::from_str(&raw) {
        //         h.insert(header::RETRY_AFTER, v);
        //     }
        //     let _ = retry_after_from_headers(&h);
        // }

        /// A body is attacker-controlled and arbitrary bytes are not JSON. Every
        /// helper has to shrug rather than fall over.
        #[test]
        fn body_helpers_survive_arbitrary_bytes(raw in proptest::collection::vec(any::<u8>(), 0..512)) {
            let parsed: Option<serde_json::Value> = serde_json::from_slice(&raw).ok();
            let _ = parsed.as_ref().and_then(requested_model);
            let _ = parsed.as_ref().and_then(session_key);
            let _ = parsed.as_ref().is_some_and(wants_stream);
            // let _ = parsed.as_ref().and_then(inject_usage);
            let _ = rewrite_model(&Bytes::from(raw), Some("m"));
        }

        fn session_key_ignores_everything_after_the_opening(
            head in "[a-z ]{1,40}", tail in proptest::collection::vec("[a-z ]{0,20}", 0..8)
        ) {
            let opening = serde_json::json!([
                {"role": "system", "content": head.clone()},
                {"role": "user", "content": "hello"}
            ]);
            let mut grown = opening.as_array().unwrap().clone();
            for (i, t) in tail.iter().enumerate() {
                grown.push(serde_json::json!({
                    "role": if i % 2 == 0 { "assistant" } else { "user" }, "content": t
                }));
            }
            let first = session_key(&serde_json::json!({"model": "m", "messages": opening}));
            let later = session_key(&serde_json::json!({"model": "m", "messages": grown}));
            proptest::prop_assert_eq!(first, later);
        }
    }

    #[test]
    fn first_turn_and_grown_transcript_share_the_session_key() {
        let first = session_key(&json(
            r#"{"model":"m","messages":[{"role":"user","content":"look this up"}]}"#,
        ));
        let later = session_key(&json(
            r#"{"model":"m","messages":[{"role":"user","content":"look this up"},{"role":"assistant","tool_calls":[{"id":"call-1","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":"call-1","content":"result"}] }"#,
        ));
        assert_eq!(first, later);
    }

    // #[test]
    // fn retry_after_reads_delta_seconds() {
    //     assert_eq!(
    //         retry_after_from_headers(&with_retry_after("5")),
    //         Some(Duration::from_secs(5))
    //     );
    // }

    #[test]
    fn retry_after_is_none_without_the_header() {
        assert_eq!(retry_after_from_headers(&HeaderMap::new()), None);
    }

    // #[test]
    // fn retry_after_ignores_values_it_cannot_read() {
    //     // The HTTP-date form is valid per RFC 9110 but unsupported here. It has to
    //     // read as "no guidance" so the caller uses its own backoff, never as zero.
    //     assert_eq!(
    //         retry_after_from_headers(&with_retry_after("Wed, 21 Oct 2026 07:28:00 GMT")),
    //         None
    //     );
    //     assert_eq!(retry_after_from_headers(&with_retry_after("soon")), None);
    // }

    // #[test]
    // fn retry_after_parses_seconds() {
    //     assert_eq!(
    //         retry_after_from_headers(&with_retry_after("86400")),
    //         Some(Duration::from_secs(86400))
    //     );
    // }
}

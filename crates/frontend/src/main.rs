pub mod types;

use futures::StreamExt;
use gloo_net::eventsource::futures::EventSource;
use leptos::prelude::*;
use types::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tab {
    Overview,
    Sessions,
    Models,
    Savings,
    Clients,
    Capacity,
    Reliability,
    Settings,
}

#[derive(Debug, Clone)]
pub struct TurnState {
    pub id: usize,
    pub model: String,
    pub path: String,
    pub ts: u64,
    pub is_open: RwSignal<bool>,
    pub status: RwSignal<Option<String>>,
    pub status_class: RwSignal<String>,
    pub attempts: RwSignal<Vec<AttemptState>>,
}

#[derive(Debug, Clone)]
pub struct AttemptState {
    pub num: usize,
    pub status: RwSignal<String>,
    pub status_class: RwSignal<String>,
    pub logs: RwSignal<Vec<(String, String)>>, // (log text, class: info/ok/warn/err)
    pub is_open: RwSignal<bool>,
}

#[derive(Debug, Clone)]
pub struct SessionState {
    pub id: String,
    pub client: RwSignal<String>,
    pub model: RwSignal<String>,
    pub turns: RwSignal<Vec<TurnState>>,
    pub is_active: RwSignal<bool>,
    pub status_chip: RwSignal<String>,
    pub in_flight: RwSignal<usize>,
}

#[component]
fn App() -> impl IntoView {
    let active_tab = RwSignal::new(Tab::Sessions);
    let sessions = RwSignal::new(Vec::<SessionState>::new());
    let sse_connected = RwSignal::new(false);
    let config = RwSignal::new(DashConfig::default());
    let stats = RwSignal::new(Stats::default());
    let savings = RwSignal::new(SavingsResponse::default());
    let pressure = RwSignal::new(Vec::<serde_json::Value>::new());

    // Polling setup for global metrics
    Effect::new(move |_| {
        leptos::task::spawn_local(async move {
            if let Ok(c) = gloo_net::http::Request::get("/dash/config.json")
                .send()
                .await
                && let Ok(cfg) = c.json::<DashConfig>().await
            {
                config.set(cfg);
            }

            if let Ok(s) = gloo_net::http::Request::get("/api/stats").send().await
                && let Ok(st) = s.json::<Stats>().await
            {
                stats.set(st);
            }

            if let Ok(sv) = gloo_net::http::Request::get("/api/savings").send().await
                && let Ok(svg) = sv.json::<SavingsResponse>().await
            {
                savings.set(svg);
            }

            if let Ok(pr) = gloo_net::http::Request::get("/api/pressure").send().await
                && let Ok(val) = pr.json::<serde_json::Value>().await
                && let Some(arr) = val.get("pressured").and_then(|v| v.as_array())
            {
                pressure.set(arr.clone());
            }
        });
    });

    // SSE connection for live events
    Effect::new(move |_| {
        let mut es = match EventSource::new("/api/events") {
            Ok(es) => es,
            Err(_) => return,
        };
        let mut stream = match es.subscribe("message") {
            Ok(s) => s,
            Err(_) => return,
        };
        sse_connected.set(true);

        leptos::task::spawn_local(async move {
            while let Some(msg_res) = stream.next().await {
                if let Ok((_, msg)) = msg_res
                    && let Some(text) = msg.data().as_string()
                    && let Ok(env) = serde_json::from_str::<EventEnvelope>(&text)
                {
                    handle_event(sessions, env);
                }
            }
            sse_connected.set(false);
        });
    });

    view! {
        <div class="wrap">
            <header>
                <div class="logo-group">
                    <div class="logo-mark">"▍llm-rate-limit-proxy"</div>
                    <div class="logo-badge">"console"</div>
                </div>
                <div class="header-status-strip" id="strip">
                    <div class="status-chip">
                        <div class="pulse-dot"></div>
                        <span>"live"</span>
                    </div>
                    <div class="status-chip">
                        <span>"lanes: "</span>
                        <b>{move || config.get().lanes.unwrap_or(0)}</b>
                    </div>
                    <div class="status-chip">
                        <span>"capacity: "</span>
                        <b>{move || format!("{} rpm", config.get().capacity_rpm.unwrap_or(0))}</b>
                    </div>
                    <div class="status-chip">
                        <span>"active: "</span>
                        <b>{move || stats.get().active}</b>
                    </div>
                </div>
            </header>

            <nav class="tab-nav" id="tabs">
                <button
                    class:active=move || active_tab.get() == Tab::Overview
                    on:click=move |_| active_tab.set(Tab::Overview)>"Overview"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Sessions
                    on:click=move |_| active_tab.set(Tab::Sessions)>"Sessions"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Models
                    on:click=move |_| active_tab.set(Tab::Models)>"Models"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Savings
                    on:click=move |_| active_tab.set(Tab::Savings)>"Savings"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Clients
                    on:click=move |_| active_tab.set(Tab::Clients)>"Clients"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Capacity
                    on:click=move |_| active_tab.set(Tab::Capacity)>"Capacity"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Reliability
                    on:click=move |_| active_tab.set(Tab::Reliability)>"Reliability"</button>
                <button
                    class:active=move || active_tab.get() == Tab::Settings
                    on:click=move |_| active_tab.set(Tab::Settings)>"Settings"</button>
            </nav>

            <Show when=move || !pressure.get().is_empty()>
                <div id="pressure-banner" class="card-panel" style="border-color: var(--warn); margin-bottom: 16px;">
                    <div class="card-panel-body" style="color: var(--warn);">
                        {move || format!("Model pressure active on {} model(s)", pressure.get().len())}
                    </div>
                </div>
            </Show>

            <main>
                {move || match active_tab.get() {
                    Tab::Overview => view! { <OverviewView stats=stats /> }.into_any(),
                    Tab::Sessions => view! { <SessionsView sessions=sessions sse_connected=sse_connected /> }.into_any(),
                    Tab::Models => view! { <ModelsView stats=stats /> }.into_any(),
                    Tab::Savings => view! { <SavingsView savings=savings /> }.into_any(),
                    Tab::Clients => view! { <ClientsView stats=stats /> }.into_any(),
                    Tab::Capacity => view! { <CapacityView stats=stats /> }.into_any(),
                    Tab::Reliability => view! { <ReliabilityView stats=stats /> }.into_any(),
                    Tab::Settings => view! { <SettingsView stats=stats config=config /> }.into_any(),
                }}
            </main>
        </div>
    }
}

#[component]
fn SessionsView(
    sessions: RwSignal<Vec<SessionState>>,
    sse_connected: RwSignal<bool>,
) -> impl IntoView {
    view! {
        <div class="sessions-view">
            <div class="sessions-toolbar">
                <div class="sessions-toolbar-left">
                    <span class="mono" style="color: var(--ink-secondary);">
                        {move || format!("Live Sessions ({})", sessions.get().len())}
                    </span>
                    <span class="status-chip">
                        <span>"SSE: "</span>
                        <b style=move || if sse_connected.get() { "color: var(--ok);" } else { "color: var(--err);" }>
                            {move || if sse_connected.get() { "connected" } else { "disconnected" }}
                        </b>
                    </span>
                </div>
                <div>
                    <button class="btn btn-sm btn-danger" on:click=move |_| sessions.set(Vec::new())>
                        "Clear completed"
                    </button>
                </div>
            </div>

            <div class="sessions-grid">
                <For
                    each=move || sessions.get()
                    key=|s| s.id.clone()
                    children=move |s| view! { <SessionCard session=s /> }
                />
            </div>
        </div>
    }
}

#[component]
fn SessionCard(session: SessionState) -> impl IntoView {
    view! {
        <div class="session-card" class:is-active=move || session.is_active.get()>
            <div class="session-head">
                <div>
                    <span class="session-id">{session.id.clone()}</span>
                    <span class="session-meta" style="margin-left: 10px;">
                        {move || format!("{} · {}", session.client.get(), session.model.get())}
                    </span>
                </div>
                <span class="turn-status-badge" class:active=move || session.is_active.get()>
                    {move || session.status_chip.get()}
                </span>
            </div>
            <div class="session-body">
                <For
                    each=move || session.turns.get()
                    key=|t| t.id
                    children=move |t| view! { <TurnAccordion turn=t /> }
                />
            </div>
        </div>
    }
}

#[component]
fn TurnAccordion(turn: TurnState) -> impl IntoView {
    view! {
        <details
            class="turn-accordion"
            class:is-active=move || turn.is_open.get()
            open=move || turn.is_open.get()
            on:toggle=move |ev| {
                let open = event_target::<web_sys::HtmlDetailsElement>(&ev).open();
                turn.is_open.set(open);
            }
        >
            <summary class="turn-summary">
                <span class="turn-chevron">"▶"</span>
                <span class="turn-pill">{format!("Turn #{}", turn.id)}</span>
                <span class="turn-model-path">{format!("{} ({})", turn.model, turn.path)}</span>
                <span class=move || format!("turn-status-badge {}", turn.status_class.get())>
                    {move || turn.status.get().unwrap_or_else(|| "in progress".to_string())}
                </span>
                <span class="turn-time">{fmt_time(turn.ts)}</span>
            </summary>
            <div class="turn-content">
                <For
                    each=move || turn.attempts.get()
                    key=|a| a.num
                    children=move |a| view! { <AttemptBlock attempt=a /> }
                />
            </div>
        </details>
    }
}

#[component]
fn AttemptBlock(attempt: AttemptState) -> impl IntoView {
    view! {
        <details
            class=move || format!("attempt-disclosure {}", attempt.status_class.get())
            open=move || attempt.is_open.get()
            on:toggle=move |ev| {
                let open = event_target::<web_sys::HtmlDetailsElement>(&ev).open();
                attempt.is_open.set(open);
            }
        >
            <summary>
                <span>{move || format!("Attempt #{} · {}", attempt.num, attempt.status.get())}</span>
            </summary>
            <div class="attempt-logs">
                <For
                    each=move || attempt.logs.get()
                    key=|(l, _)| l.clone()
                    children=move |(line, cls)| view! {
                        <div class=format!("ev-line {}", cls)>{line}</div>
                    }
                />
            </div>
        </details>
    }
}

#[component]
fn OverviewView(stats: RwSignal<Stats>) -> impl IntoView {
    view! {
        <div>
            <div class="tiles-grid">
                <div class="metric-card">
                    <div class="metric-label">"Total Requests"</div>
                    <div class="metric-value">{move || stats.get().total}</div>
                    <div class="metric-sub">{move || format!("{} active now", stats.get().active)}</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">"Streamed Traffic"</div>
                    <div class="metric-value">{move || stats.get().streamed}</div>
                    <div class="metric-sub">{move || format!("{} buffered", stats.get().buffered)}</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">"Unique Models"</div>
                    <div class="metric-value">{move || stats.get().models.len()}</div>
                    <div class="metric-sub">"Across active providers"</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">"Clients"</div>
                    <div class="metric-value">{move || stats.get().clients.len()}</div>
                    <div class="metric-sub">"Authenticated harnesses"</div>
                </div>
            </div>

            <div class="card-panel">
                <div class="card-panel-head">
                    <div class="card-panel-title">"Top Models by Volume"</div>
                </div>
                <table class="data-table">
                    <thead>
                        <tr>
                            <th>"Model"</th>
                            <th class="num">"Requests"</th>
                            <th class="num">"Avg Latency (ms)"</th>
                            <th class="num">"Prompt Tok"</th>
                            <th class="num">"Comp Tok"</th>
                        </tr>
                    </thead>
                    <tbody>
                        <For
                            each=move || stats.get().models
                            key=|m| m.model.clone()
                            children=move |m| view! {
                                <tr>
                                    <td class="mono" style="font-weight: 600; color: var(--ink);">{m.model}</td>
                                    <td class="num">{m.requests}</td>
                                    <td class="num">{m.avg_latency_ms}</td>
                                    <td class="num">{m.prompt_tokens}</td>
                                    <td class="num">{m.completion_tokens}</td>
                                </tr>
                            }
                        />
                    </tbody>
                </table>
            </div>
        </div>
    }
}

#[component]
fn ModelsView(stats: RwSignal<Stats>) -> impl IntoView {
    view! {
        <div class="card-panel">
            <div class="card-panel-head">
                <div class="card-panel-title">"Models Telemetry"</div>
            </div>
            <table class="data-table">
                <thead>
                    <tr>
                        <th>"Model"</th>
                        <th class="num">"Requests"</th>
                        <th class="num">"Latency"</th>
                        <th class="num">"Avg TTFT"</th>
                        <th class="num">"Max TTFT"</th>
                        <th class="num">"Tok / Sec"</th>
                        <th class="num">"Truncated"</th>
                    </tr>
                </thead>
                <tbody>
                    <For
                        each=move || stats.get().models
                        key=|m| m.model.clone()
                        children=move |m| {
                            let trunc_style = if m.truncated > 0 { "color: var(--warn);" } else { "" };
                            view! {
                                <tr>
                                    <td class="mono">{m.model}</td>
                                    <td class="num">{m.requests}</td>
                                    <td class="num">{format!("{} ms", m.avg_latency_ms)}</td>
                                    <td class="num">{format!("{} ms", m.avg_ttft_ms)}</td>
                                    <td class="num">{format!("{} ms", m.max_ttft_ms)}</td>
                                    <td class="num">{m.avg_tokens_per_sec}</td>
                                    <td class="num" style=trunc_style>{m.truncated}</td>
                                </tr>
                            }
                        }
                    />
                </tbody>
            </table>
        </div>
    }
}

#[component]
fn SavingsView(savings: RwSignal<SavingsResponse>) -> impl IntoView {
    view! {
        <div class="card-panel">
            <div class="card-panel-head">
                <div class="card-panel-title">"Lifetime Avoided Spend"</div>
            </div>
            <table class="data-table">
                <thead>
                    <tr>
                        <th>"Model"</th>
                        <th class="num">"Requests"</th>
                        <th class="num">"Prompt Tokens"</th>
                        <th class="num">"Completion Tokens"</th>
                        <th class="num">"Calculated USD"</th>
                    </tr>
                </thead>
                <tbody>
                    <For
                        each=move || savings.get().rows
                        key=|r| r.model.clone()
                        children=move |r| view! {
                            <tr>
                                <td class="mono">{r.model}</td>
                                <td class="num">{r.requests}</td>
                                <td class="num">{r.prompt_tokens}</td>
                                <td class="num">{r.completion_tokens}</td>
                                <td class="num" style="color: var(--ok); font-weight: 600;">{format!("${:.2}", r.usd)}</td>
                            </tr>
                        }
                    />
                </tbody>
            </table>
        </div>
    }
}

#[component]
fn ClientsView(stats: RwSignal<Stats>) -> impl IntoView {
    view! {
        <div class="card-panel">
            <div class="card-panel-head">
                <div class="card-panel-title">"Active Client Harnesses"</div>
            </div>
            <table class="data-table">
                <thead>
                    <tr>
                        <th>"Client Identity"</th>
                        <th class="num">"Total Requests"</th>
                    </tr>
                </thead>
                <tbody>
                    <For
                        each=move || stats.get().clients
                        key=|c| c.client.clone()
                        children=move |c| view! {
                            <tr>
                                <td class="mono" style="font-weight: 600;">{c.client}</td>
                                <td class="num">{c.requests}</td>
                            </tr>
                        }
                    />
                </tbody>
            </table>
        </div>
    }
}

#[component]
fn CapacityView(stats: RwSignal<Stats>) -> impl IntoView {
    view! {
        <div class="card-panel">
            <div class="card-panel-head">
                <div class="card-panel-title">"Provider Capacity & Lane Distribution"</div>
            </div>
            <table class="data-table">
                <thead>
                    <tr>
                        <th>"Provider"</th>
                        <th class="num">"Requests Served"</th>
                    </tr>
                </thead>
                <tbody>
                    <For
                        each=move || stats.get().lanes
                        key=|l| l.provider.clone()
                        children=move |l| view! {
                            <tr>
                                <td class="mono">{l.provider}</td>
                                <td class="num">{l.requests}</td>
                            </tr>
                        }
                    />
                </tbody>
            </table>
        </div>
    }
}

#[component]
fn ReliabilityView(stats: RwSignal<Stats>) -> impl IntoView {
    view! {
        <div class="grid-2col">
            <div class="card-panel">
                <div class="card-panel-head">
                    <div class="card-panel-title">"Status Code Breakdown"</div>
                </div>
                <table class="data-table">
                    <thead>
                        <tr>
                            <th>"HTTP Status"</th>
                            <th class="num">"Count"</th>
                        </tr>
                    </thead>
                    <tbody>
                        <For
                            each=move || stats.get().statuses
                            key=|s| s.status.clone()
                            children=move |s| view! {
                                <tr>
                                    <td class="mono">{s.status}</td>
                                    <td class="num">{s.count}</td>
                                </tr>
                            }
                        />
                    </tbody>
                </table>
            </div>

            <div class="card-panel">
                <div class="card-panel-head">
                    <div class="card-panel-title">"Proxy Events & Exceptions"</div>
                </div>
                <table class="data-table">
                    <thead>
                        <tr>
                            <th>"Event Type"</th>
                            <th class="num">"Occurrences"</th>
                        </tr>
                    </thead>
                    <tbody>
                        <For
                            each=move || stats.get().events
                            key=|e| e.kind.clone()
                            children=move |e| view! {
                                <tr>
                                    <td class="mono">{e.kind}</td>
                                    <td class="num">{e.count}</td>
                                </tr>
                            }
                        />
                    </tbody>
                </table>
            </div>
        </div>
    }
}

#[component]
fn SettingsView(stats: RwSignal<Stats>, config: RwSignal<DashConfig>) -> impl IntoView {
    let controller = SettingsController {
        data: RwSignal::new(None),
        load_error: RwSignal::new(Option::<String>::None),
        notice: RwSignal::new(String::new()),
        notice_is_error: RwSignal::new(false),
        pending: RwSignal::new(false),
        minted_key: RwSignal::new(Option::<String>::None),
        stats,
        config,
    };

    let initial_controller = controller;
    Effect::new(move |_| {
        leptos::task::spawn_local(async move {
            if let Err(error) = reload_settings(initial_controller).await {
                initial_controller.load_error.set(Some(error));
            }
        });
    });

    view! {
        <div class="settings-page">
            <div class="settings-toolbar">
                <div>
                    <h2>"Settings"</h2>
                    <span class="mono">"Changes apply immediately"</span>
                </div>
                <button class="btn btn-sm" type="button"
                    prop:disabled=move || controller.pending.get()
                    on:click=move |_| {
                        let current = controller;
                        leptos::task::spawn_local(async move {
                            if let Err(error) = reload_settings(current).await {
                                set_settings_notice(current, error, true);
                            } else {
                                set_settings_notice(current, "Settings refreshed".to_string(), false);
                            }
                        });
                    }>
                    "Refresh"
                </button>
            </div>

            <div class="settings-notice"
                class:error=move || controller.notice_is_error.get()
                hidden=move || controller.notice.get().is_empty()>
                {move || controller.notice.get()}
            </div>
            <div class="settings-secret" hidden=move || controller.minted_key.get().is_none()>
                <span>"New client key. Copy it now; it cannot be shown again: "</span>
                <code>{move || controller.minted_key.get().unwrap_or_default()}</code>
            </div>

            {move || match controller.data.get() {
                Some(data) => {
                    let is_admin = data.get("is_admin").and_then(serde_json::Value::as_bool)
                        .unwrap_or(false);
                    view! {
                        <div class="settings-grid">
                            <ProviderSettings data=data.clone() controller=controller />
                            <ProviderKeySettings data=data.clone() controller=controller />
                            <ClientKeySettings data=data.clone() controller=controller />
                            <AliasSettings data=data.clone() controller=controller />
                            {if is_admin {
                                view! {
                                    <UserSettings data=data.clone() controller=controller />
                                    <LimitSettings data=data.clone() controller=controller />
                                }.into_any()
                            } else {
                                ().into_any()
                            }}
                        </div>
                    }.into_any()
                }
                None => view! {
                    <div class="card-panel">
                        <div class="card-panel-body">
                            {move || controller.load_error.get()
                                .unwrap_or_else(|| "Loading settings…".to_string())}
                        </div>
                    </div>
                }.into_any(),
            }}
        </div>
    }
}

#[derive(Clone, Copy)]
struct SettingsController {
    data: RwSignal<Option<serde_json::Value>>,
    load_error: RwSignal<Option<String>>,
    notice: RwSignal<String>,
    notice_is_error: RwSignal<bool>,
    pending: RwSignal<bool>,
    minted_key: RwSignal<Option<String>>,
    stats: RwSignal<Stats>,
    config: RwSignal<DashConfig>,
}

async fn reload_settings(controller: SettingsController) -> Result<(), String> {
    let settings = fetch_json("/api/settings").await?;
    controller.data.set(Some(settings));
    controller.load_error.set(None);

    if let Ok(value) = fetch_json("/api/stats").await
        && let Ok(stats) = serde_json::from_value::<Stats>(value)
    {
        controller.stats.set(stats);
    }
    if let Ok(value) = fetch_json("/dash/config.json").await
        && let Ok(config) = serde_json::from_value::<DashConfig>(value)
    {
        controller.config.set(config);
    }
    Ok(())
}

async fn fetch_json(path: &str) -> Result<serde_json::Value, String> {
    let response = gloo_net::http::Request::get(path)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(format!("Request failed (HTTP {})", response.status()));
    }
    response
        .json::<serde_json::Value>()
        .await
        .map_err(|error| error.to_string())
}

fn submit_settings(
    controller: SettingsController,
    endpoint: &'static str,
    payload: serde_json::Value,
    success_message: String,
) {
    if controller.pending.get_untracked() {
        return;
    }
    controller.pending.set(true);
    set_settings_notice(controller, "Saving…".to_string(), false);

    leptos::task::spawn_local(async move {
        let request = gloo_net::http::Request::post(endpoint)
            .header("content-type", "application/json")
            .body(payload.to_string());
        let result = match request {
            Ok(request) => request.send().await.map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        };

        match result {
            Ok(response) => {
                let status = response.status();
                let body = response
                    .json::<serde_json::Value>()
                    .await
                    .unwrap_or(serde_json::Value::Null);
                if (200..300).contains(&status) {
                    if let Some(key) = body.get("key").and_then(serde_json::Value::as_str) {
                        controller.minted_key.set(Some(key.to_string()));
                    }
                    match reload_settings(controller).await {
                        Ok(()) => set_settings_notice(controller, success_message, false),
                        Err(error) => set_settings_notice(
                            controller,
                            format!("Saved, but refresh failed: {error}"),
                            true,
                        ),
                    }
                } else {
                    let message = body
                        .pointer("/error/message")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("Request failed (HTTP {status})"));
                    set_settings_notice(controller, message, true);
                }
            }
            Err(error) => set_settings_notice(controller, error, true),
        }
        controller.pending.set(false);
    });
}

fn set_settings_notice(controller: SettingsController, message: String, is_error: bool) {
    controller.notice.set(message);
    controller.notice_is_error.set(is_error);
}

fn form_data(form: &web_sys::HtmlFormElement) -> Option<web_sys::FormData> {
    web_sys::FormData::new_with_form(form).ok()
}

fn form_value(data: &web_sys::FormData, name: &str) -> String {
    data.get(name).as_string().unwrap_or_default()
}

fn parse_alias_target(raw: &str) -> Result<serde_json::Value, String> {
    let Some((provider, model)) = raw.trim().split_once(':') else {
        return Err("Enter each target as provider:model".to_string());
    };
    let provider = provider.trim();
    let model = model.trim();
    if provider.is_empty() || model.is_empty() {
        return Err("Both provider and model are required for each target".to_string());
    }
    Ok(serde_json::json!({"provider": provider, "model": model}))
}

fn parse_alias_targets(raw: &str) -> Result<Vec<serde_json::Value>, String> {
    raw.split(',')
        .filter(|target| !target.trim().is_empty())
        .map(parse_alias_target)
        .collect()
}

fn settings_panel(title: &'static str, body: impl IntoView) -> impl IntoView {
    view! {
        <section class="card-panel settings-panel">
            <div class="card-panel-head"><div class="card-panel-title">{title}</div></div>
            <div class="card-panel-body">{body}</div>
        </section>
    }
}

#[component]
fn ProviderSettings(data: serde_json::Value, controller: SettingsController) -> impl IntoView {
    let providers = data
        .get("providers")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    view! {
        {settings_panel("Providers", view! {
            <form class="settings-form" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else {
                    set_settings_notice(controller, "Could not read provider form".to_string(), true);
                    return;
                };
                let name = form_value(&fields, "name");
                let success_message = format!("Provider {name} added");
                let payload = serde_json::json!({
                    "action": "add",
                    "name": name.clone(),
                    "base_url": form_value(&fields, "base_url"),
                    "key": form_value(&fields, "key"),
                    "rpm": form_value(&fields, "rpm").parse::<usize>().ok(),
                    "protocol": form_value(&fields, "protocol"),
                    "no_v1": form_value(&fields, "no_v1") == "true",
                });
                submit_settings(controller, "/api/settings/providers", payload,
                    success_message);
            }>
                <input name="name" placeholder="Provider name" required />
                <input name="base_url" type="url" placeholder="https://api.example.com" required />
                <input name="key" type="password" placeholder="Initial provider key" required />
                <input name="rpm" type="number" min="1" max="10000" value="40" title="Requests per minute" required />
                <select name="protocol" aria-label="Protocol">
                    <option value="openai">"OpenAI compatible"</option>
                    <option value="openai-gemini">"OpenAI Gemini"</option>
                    <option value="anthropic">"Anthropic"</option>
                    <option value="gemini">"Gemini"</option>
                </select>
                <label class="settings-check"><input name="no_v1" type="checkbox" value="true" /> "Do not add /v1"</label>
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Add provider"</button>
            </form>
            <div class="settings-table-scroll">
                <table class="data-table">
                    <thead><tr><th>"Provider"</th><th>"Base URL"</th><th>"Protocol / prefix"</th><th>"Keys"</th><th></th></tr></thead>
                    <tbody>
                        <For each=move || providers.clone()
                            key=|provider| setting_text(provider.get("name"))
                            children=move |provider| {
                                let name = setting_text(provider.get("name"));
                                let base_url = setting_text(provider.get("base_url"));
                                let protocol = setting_text(provider.get("protocol"));
                                let no_v1 = provider.get("no_v1").and_then(serde_json::Value::as_bool) == Some(true);
                                let key_count = provider.get("keys").and_then(serde_json::Value::as_array)
                                    .map_or(0, Vec::len);
                                let update_name = name.clone();
                                let remove_name = name.clone();
                                view! {
                                    <tr>
                                        <td class="mono">{name.clone()}</td>
                                        <td>
                                            <form class="settings-inline-form" on:submit=move |event| {
                                                event.prevent_default();
                                                let form = event_target::<web_sys::HtmlFormElement>(&event);
                                                if let Some(fields) = form_data(&form) {
                                                    let url = form_value(&fields, "base_url");
                                                    submit_settings(controller, "/api/settings/providers",
                                                        serde_json::json!({"action":"set_base_url", "name":update_name, "base_url":url}),
                                                        format!("Base URL updated for {}", update_name));
                                                }
                                            }>
                                                <input name="base_url" type="url" value=base_url required />
                                                <button class="btn btn-sm" type="submit"
                                                    prop:disabled=move || controller.pending.get()>"Save"</button>
                                            </form>
                                        </td>
                                        <td>{format!("{} · /v1 {}", protocol, if no_v1 {"omitted"} else {"included"})}</td>
                                        <td>{key_count}</td>
                                        <td><button class="btn btn-sm btn-danger" type="button"
                                            prop:disabled=move || controller.pending.get()
                                            on:click=move |_| submit_settings(controller, "/api/settings/providers",
                                                serde_json::json!({"action":"remove", "name":remove_name}),
                                                format!("Provider {} removed", remove_name))>"Remove"</button></td>
                                    </tr>
                                }
                            } />
                    </tbody>
                </table>
            </div>
        })}
    }
}

#[component]
fn ProviderKeySettings(data: serde_json::Value, controller: SettingsController) -> impl IntoView {
    let providers = data
        .get("providers")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let rows = providers
        .iter()
        .flat_map(|provider| {
            let provider_name = setting_text(provider.get("name"));
            provider
                .get("keys")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
                .map(move |(index, key)| (provider_name.clone(), index, key.clone()))
        })
        .collect::<Vec<_>>();

    view! {
        {settings_panel("Provider Keys", view! {
            <form class="settings-form" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else { return; };
                let provider = form_value(&fields, "provider");
                let success_message = format!("Key added to {provider}");
                submit_settings(controller, "/api/settings/provider-keys", serde_json::json!({
                    "action":"add", "provider":provider.clone(), "key":form_value(&fields, "key"),
                    "rpm":form_value(&fields, "rpm").parse::<usize>().ok(),
                }), success_message);
            }>
                <select name="provider" required aria-label="Provider">
                    {provider_options(providers.clone())}
                </select>
                <input name="key" type="password" placeholder="Provider key" required />
                <input name="rpm" type="number" min="1" max="10000" value="40" required />
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Add key"</button>
            </form>
            <div class="settings-table-scroll">
                <table class="data-table">
                    <thead><tr><th>"Provider"</th><th>"Key"</th><th>"RPM"</th><th>"State"</th><th></th></tr></thead>
                    <tbody>
                        <For each=move || rows.clone()
                            key=|(provider, index, _)| format!("{provider}:{index}")
                            children=move |(provider, index, key)| {
                                let last4 = setting_text(key.get("last4"));
                                let rpm = setting_text(key.get("rpm"));
                                let enabled = key.get("enabled").and_then(serde_json::Value::as_bool) == Some(true);
                                let shown_provider = provider.clone();
                                let rpm_provider = provider.clone();
                                let state_provider = provider.clone();
                                let remove_provider = provider.clone();
                                view! {
                                    <tr>
                                        <td>{shown_provider}</td><td class="mono">{format!("…{last4}")}</td>
                                        <td>
                                            <form class="settings-inline-form" on:submit=move |event| {
                                                event.prevent_default();
                                                let form = event_target::<web_sys::HtmlFormElement>(&event);
                                                if let Some(fields) = form_data(&form) {
                                                    let value = form_value(&fields, "rpm").parse::<usize>().ok();
                                                    submit_settings(controller, "/api/settings/provider-keys",
                                                        serde_json::json!({"action":"update", "provider":rpm_provider,
                                                            "index":index, "rpm":value}),
                                                        "Provider key RPM updated".to_string());
                                                }
                                            }>
                                                <input name="rpm" type="number" min="1" max="10000" value=rpm required />
                                                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Save"</button>
                                            </form>
                                        </td>
                                        <td><label class="settings-check"><input type="checkbox" prop:checked=enabled
                                            prop:disabled=move || controller.pending.get()
                                            on:change=move |event| {
                                                let input = event_target::<web_sys::HtmlInputElement>(&event);
                                                submit_settings(controller, "/api/settings/provider-keys",
                                                    serde_json::json!({"action":"update", "provider":state_provider,
                                                        "index":index, "enabled":input.checked()}),
                                                    "Provider key state updated".to_string());
                                            } />{if enabled {"Enabled"} else {"Disabled"}}</label></td>
                                        <td><button class="btn btn-sm btn-danger" type="button"
                                            prop:disabled=move || controller.pending.get()
                                            on:click=move |_| submit_settings(controller, "/api/settings/provider-keys",
                                                serde_json::json!({"action":"remove", "provider":remove_provider, "index":index}),
                                                format!("Key …{last4} removed"))>"Remove"</button></td>
                                    </tr>
                                }
                            } />
                    </tbody>
                </table>
            </div>
        })}
    }
}

fn provider_options(providers: Vec<serde_json::Value>) -> impl IntoView {
    providers
        .into_iter()
        .map(|provider| setting_text(provider.get("name")))
        .map(|name| {
            let value = name.clone();
            view! { <option value=value>{name}</option> }
        })
        .collect_view()
}

#[component]
fn ClientKeySettings(data: serde_json::Value, controller: SettingsController) -> impl IntoView {
    let clients = data
        .get("clients")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();

    view! {
        {settings_panel("Client Keys", view! {
            <form class="settings-form" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else { return; };
                let label = form_value(&fields, "label");
                submit_settings(controller, "/api/settings/clients",
                    serde_json::json!({"action":"mint", "label":label}),
                    "Client key minted. Copy it now; it is shown only once.".to_string());
            }>
                <input name="label" placeholder="Key label" required />
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Mint key"</button>
            </form>
            <div class="settings-table-scroll">
                <table class="data-table">
                    <thead><tr><th>"Label"</th><th>"Key"</th><th>"Owner"</th><th></th></tr></thead>
                    <tbody>
                        <For each=move || clients.clone()
                            key=|client| setting_text(client.get("last4"))
                            children=move |client| {
                                let label = setting_text(client.get("label"));
                                let last4 = setting_text(client.get("last4"));
                                let owner = setting_text(client.get("owner"));
                                view! {
                                    <tr><td>{label}</td><td class="mono">{format!("…{last4}")}</td><td>{owner}</td>
                                        <td><button class="btn btn-sm btn-danger" type="button"
                                            prop:disabled=move || controller.pending.get()
                                            on:click=move |_| submit_settings(controller, "/api/settings/clients",
                                                serde_json::json!({"action":"revoke", "last4":last4}),
                                                format!("Client key …{last4} revoked"))>"Revoke"</button></td></tr>
                                }
                            } />
                    </tbody>
                </table>
            </div>
        })}
    }
}

#[component]
fn AliasSettings(data: serde_json::Value, controller: SettingsController) -> impl IntoView {
    let aliases = data
        .get("aliases")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();

    view! {
        {settings_panel("Model Aliases", view! {
            <form class="settings-form" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else { return; };
                let name = form_value(&fields, "name");
                let targets = match parse_alias_targets(&form_value(&fields, "targets")) {
                    Ok(targets) if !targets.is_empty() => targets,
                    Ok(_) => { set_settings_notice(controller, "Add at least one target".to_string(), true); return; }
                    Err(error) => { set_settings_notice(controller, error, true); return; }
                };
                submit_settings(controller, "/api/settings/aliases",
                    serde_json::json!({"action":"upsert", "name":name, "targets":targets}),
                    format!("Alias {name} saved"));
            }>
                <input name="name" placeholder="Alias name" required />
                <input name="targets" placeholder="provider:model, provider:model" required />
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Save alias"</button>
            </form>
            <div class="settings-table-scroll">
                <table class="data-table">
                    <thead><tr><th>"Alias / ordered targets"</th><th>"Add target"</th><th></th></tr></thead>
                    <tbody>
                        <For each=move || aliases.clone()
                            key=|alias| setting_text(alias.get("name"))
                            children=move |alias| {
                                let name = setting_text(alias.get("name"));
                                let targets = alias.get("targets").and_then(serde_json::Value::as_array)
                                    .cloned().unwrap_or_default();
                                let target_count = targets.len();
                                let add_targets = targets.clone();
                                let target_name = name.clone();
                                view! {
                                    <tr>
                                        <td>
                                            <strong>{name.clone()}</strong>
                                            <ol class="settings-targets">
                                                {targets.iter().enumerate().map(|(index, target)| {
                                                    let provider = setting_text(target.get("provider"));
                                                    let model = setting_text(target.get("model"));
                                                    let mut up = targets.clone();
                                                    let up_name = name.clone();
                                                    let mut down = targets.clone();
                                                    let down_name = name.clone();
                                                    let mut remove = targets.clone();
                                                    let remove_name = name.clone();
                                                    view! {
                                                        <li>
                                                            <span>{format!("{provider}:{model}")}</span>
                                                            <button class="btn btn-sm" type="button" title="Move target up"
                                                                prop:disabled=move || controller.pending.get() || index == 0
                                                                on:click=move |_| {
                                                                    up.swap(index, index - 1);
                                                                    submit_settings(controller, "/api/settings/aliases",
                                                                        serde_json::json!({"action":"upsert", "name":up_name,
                                                                            "targets":up}), "Target order updated".to_string());
                                                                }>
                                                                "↑"
                                                            </button>
                                                            <button class="btn btn-sm" type="button" title="Move target down"
                                                                prop:disabled=move || controller.pending.get() || (index + 1 >= target_count)
                                                                on:click=move |_| {
                                                                    down.swap(index, index + 1);
                                                                    submit_settings(controller, "/api/settings/aliases",
                                                                        serde_json::json!({"action":"upsert", "name":down_name,
                                                                            "targets":down}), "Target order updated".to_string());
                                                                }>
                                                                "↓"
                                                            </button>
                                                            <button class="btn btn-sm btn-danger" type="button" title="Remove target"
                                                                prop:disabled=move || controller.pending.get() || target_count <= 1
                                                                on:click=move |_| {
                                                                    remove.remove(index);
                                                                    submit_settings(controller, "/api/settings/aliases",
                                                                        serde_json::json!({"action":"upsert", "name":remove_name,
                                                                            "targets":remove}), "Target removed".to_string());
                                                                }>
                                                                "×"
                                                            </button>
                                                        </li>
                                                    }
                                                }).collect_view()}
                                            </ol>
                                        </td>
                                        <td>
                                            <form class="settings-inline-form" on:submit=move |event| {
                                                event.prevent_default();
                                                let form = event_target::<web_sys::HtmlFormElement>(&event);
                                                let Some(fields) = form_data(&form) else { return; };
                                                let target = match parse_alias_target(&form_value(&fields, "target")) {
                                                    Ok(target) => target,
                                                    Err(error) => { set_settings_notice(controller, error, true); return; }
                                                };
                                                let mut next = add_targets.clone();
                                                next.push(target);
                                                submit_settings(controller, "/api/settings/aliases",
                                                    serde_json::json!({"action":"upsert", "name":target_name,
                                                        "targets":next}), "Target added".to_string());
                                            }>
                                                <input name="target" placeholder="provider:model" required />
                                                <button class="btn btn-sm" type="submit"
                                                    prop:disabled=move || controller.pending.get()>"Add"</button>
                                            </form>
                                        </td>
                                        <td><button class="btn btn-sm btn-danger" type="button"
                                            prop:disabled=move || controller.pending.get()
                                            on:click=move |_| submit_settings(controller, "/api/settings/aliases",
                                                serde_json::json!({"action":"remove", "name":name}),
                                                format!("Alias {} removed", name))>"Remove alias"</button></td>
                                    </tr>
                                }
                            } />
                    </tbody>
                </table>
            </div>
        })}
    }
}

#[component]
fn UserSettings(data: serde_json::Value, controller: SettingsController) -> impl IntoView {
    let users = data
        .get("users")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();

    view! {
        {settings_panel("Operators", view! {
            <form class="settings-form" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else { return; };
                let username = form_value(&fields, "username");
                submit_settings(controller, "/api/settings/users", serde_json::json!({
                    "action":"add", "username":username,
                    "password":form_value(&fields, "password"),
                    "admin":form_value(&fields, "admin") == "true",
                }), format!("Operator {username} added"));
            }>
                <input name="username" placeholder="Username" required />
                <input name="password" type="password" minlength="10" autocomplete="new-password" placeholder="Password (10+ characters)" required />
                <label class="settings-check"><input name="admin" type="checkbox" value="true" /> "Administrator"</label>
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Add operator"</button>
            </form>
            <div class="settings-table-scroll">
                <table class="data-table">
                    <thead><tr><th>"Username"</th><th>"Role"</th><th>"Reset password"</th><th></th></tr></thead>
                    <tbody>
                        <For each=move || users.clone()
                            key=|user| setting_text(user.get("username"))
                            children=move |user| {
                                let username = setting_text(user.get("username"));
                                let role = setting_text(user.get("role"));
                                let is_superuser = role == "superuser";
                                let reset_name = username.clone();
                                view! {
                                    <tr>
                                        <td>{username.clone()}</td><td>{role}</td>
                                        <td><form class="settings-inline-form" on:submit=move |event| {
                                            event.prevent_default();
                                            let form = event_target::<web_sys::HtmlFormElement>(&event);
                                            if let Some(fields) = form_data(&form) {
                                                let password = form_value(&fields, "password");
                                                submit_settings(controller, "/api/settings/users",
                                                    serde_json::json!({"action":"set_password", "username":reset_name,
                                                        "password":password}),
                                                    format!("Password updated for {reset_name}"));
                                            }
                                        }>
                                            <input name="password" type="password" minlength="10" autocomplete="new-password"
                                                placeholder="New password" required />
                                            <button class="btn btn-sm" type="submit"
                                                prop:disabled=move || controller.pending.get()>"Set"</button>
                                        </form></td>
                                        <td>{if is_superuser {
                                            view! { <span class="mono">"Protected"</span> }.into_any()
                                        } else {
                                            view! { <button class="btn btn-sm btn-danger" type="button"
                                                prop:disabled=move || controller.pending.get()
                                                on:click=move |_| submit_settings(controller, "/api/settings/users",
                                                    serde_json::json!({"action":"remove", "username":username}),
                                                    format!("Operator {} removed", username))>"Remove"</button> }.into_any()
                                        }}</td>
                                    </tr>
                                }
                            } />
                    </tbody>
                </table>
            </div>
        })}
    }
}

#[component]
fn LimitSettings(data: serde_json::Value, controller: SettingsController) -> impl IntoView {
    let settings = data
        .get("settings")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let max_inflight = setting_text(settings.get("max_inflight"));
    let models_ttl_secs = setting_text(settings.get("models_ttl_secs"));
    let history_days = setting_text(settings.get("history_days"));
    let allow_from = settings
        .get("allow_from")
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(serde_json::Value::as_str)
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let rates = settings
        .get("model_rates")
        .and_then(serde_json::Value::as_object)
        .map(|rates| {
            rates
                .iter()
                .map(|(name, rate)| (name.clone(), rate.clone()))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    view! {
        {settings_panel("Runtime Settings", view! {
            <form class="settings-form settings-limits-form" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else { return; };
                let mut payload = serde_json::Map::new();
                for field in ["max_inflight", "models_ttl_secs", "history_days"] {
                    let value = form_value(&fields, field);
                    if !value.is_empty() {
                        if let Ok(number) = value.parse::<u64>() {
                            payload.insert(field.to_string(), serde_json::json!(number));
                        } else {
                            set_settings_notice(controller, format!("{field} must be a whole number"), true);
                            return;
                        }
                    }
                }
                if payload.is_empty() {
                    set_settings_notice(controller, "Enter at least one limit to save".to_string(), true);
                    return;
                }
                submit_settings(controller, "/api/settings/limits", serde_json::Value::Object(payload),
                    "Runtime limits saved".to_string());
            }>
                <label>"Max in-flight"<input name="max_inflight" type="number" min="1" value=max_inflight /></label>
                <label>"Catalog TTL (seconds)"<input name="models_ttl_secs" type="number" min="0" value=models_ttl_secs /></label>
                <label>"History retention (days)"<input name="history_days" type="number" min="0" value=history_days /></label>
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Save limits"</button>
            </form>

            <form class="settings-form settings-form-stacked" on:submit=move |event| {
                event.prevent_default();
                let form = event_target::<web_sys::HtmlFormElement>(&event);
                let Some(fields) = form_data(&form) else { return; };
                let allow_from = form_value(&fields, "allow_from").split(['\n', ','])
                    .map(str::trim).filter(|entry| !entry.is_empty()).map(str::to_string).collect::<Vec<_>>();
                submit_settings(controller, "/api/settings/limits", serde_json::json!({"allow_from":allow_from}),
                    "IP allowlist saved".to_string());
            }>
                <label>"IP allowlist"<textarea name="allow_from" rows="3"
                    placeholder="One address or CIDR per line; empty allows all">{allow_from}</textarea></label>
                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Save allowlist"</button>
            </form>

            <div class="settings-subsection">
                <h3>"Model pricing ($ per million tokens)"</h3>
                <form class="settings-form" on:submit=move |event| {
                    event.prevent_default();
                    let form = event_target::<web_sys::HtmlFormElement>(&event);
                    let Some(fields) = form_data(&form) else { return; };
                    let model = form_value(&fields, "model").trim().to_string();
                    let input_rate = form_value(&fields, "input_per_mtok").parse::<f64>();
                    let output_rate = form_value(&fields, "output_per_mtok").parse::<f64>();
                    let (Ok(input_rate), Ok(output_rate)) = (input_rate, output_rate) else {
                        set_settings_notice(controller, "Enter valid numeric rates".to_string(), true);
                        return;
                    };
                    let mut rates = current_rates(controller);
                    rates.insert(model.clone(), serde_json::json!({
                        "input_per_mtok":input_rate, "output_per_mtok":output_rate
                    }));
                    submit_settings(controller, "/api/settings/limits", serde_json::json!({"model_rates":rates}),
                        format!("Pricing saved for {model}"));
                }>
                    <input name="model" placeholder="Model name" required />
                    <input name="input_per_mtok" type="number" min="0" step="0.01" placeholder="Input rate" required />
                    <input name="output_per_mtok" type="number" min="0" step="0.01" placeholder="Output rate" required />
                    <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Save rate"</button>
                </form>
                <div class="settings-table-scroll">
                    <table class="data-table">
                        <thead><tr><th>"Model"</th><th>"Input"</th><th>"Output"</th><th></th><th></th></tr></thead>
                        <tbody>
                            <For each=move || rates.clone()
                                key=|(name, _)| name.clone()
                                children=move |(name, rate)| {
                                    let input_rate = setting_text(rate.get("input_per_mtok"));
                                    let output_rate = setting_text(rate.get("output_per_mtok"));
                                    let edit_name = name.clone();
                                    let remove_name = name.clone();
                                    view! {
                                        <tr><td>{name.clone()}</td>
                                            <td colspan="3"><form class="settings-inline-form" on:submit=move |event| {
                                                event.prevent_default();
                                                let form = event_target::<web_sys::HtmlFormElement>(&event);
                                                let Some(fields) = form_data(&form) else { return; };
                                                let input_rate = form_value(&fields, "input_per_mtok").parse::<f64>();
                                                let output_rate = form_value(&fields, "output_per_mtok").parse::<f64>();
                                                let (Ok(input_rate), Ok(output_rate)) = (input_rate, output_rate) else {
                                                    set_settings_notice(controller, "Enter valid numeric rates".to_string(), true);
                                                    return;
                                                };
                                                let mut current = current_rates(controller);
                                                current.insert(edit_name.clone(), serde_json::json!({
                                                    "input_per_mtok":input_rate, "output_per_mtok":output_rate
                                                }));
                                                submit_settings(controller, "/api/settings/limits",
                                                    serde_json::json!({"model_rates":current}),
                                                    format!("Pricing saved for {edit_name}"));
                                            }>
                                                <input name="input_per_mtok" type="number" min="0" step="0.01" value=input_rate required />
                                                <input name="output_per_mtok" type="number" min="0" step="0.01" value=output_rate required />
                                                <button class="btn btn-sm" type="submit" prop:disabled=move || controller.pending.get()>"Save"</button>
                                            </form></td>
                                            <td><button class="btn btn-sm btn-danger" type="button"
                                                prop:disabled=move || controller.pending.get()
                                                on:click=move |_| {
                                                    let mut current = current_rates(controller);
                                                    current.remove(&remove_name);
                                                    submit_settings(controller, "/api/settings/limits",
                                                        serde_json::json!({"model_rates":current}),
                                                        format!("Pricing removed for {remove_name}"));
                                                }>"Remove"</button></td>
                                        </tr>
                                    }
                                } />
                        </tbody>
                    </table>
                </div>
            </div>
        })}
    }
}

fn current_rates(controller: SettingsController) -> serde_json::Map<String, serde_json::Value> {
    controller
        .data
        .get_untracked()
        .and_then(|data| {
            data.get("settings")?
                .get("model_rates")?
                .as_object()
                .cloned()
        })
        .unwrap_or_default()
}

fn setting_text(value: Option<&serde_json::Value>) -> String {
    value
        .map(|value| match value {
            serde_json::Value::Null => "".to_string(),
            serde_json::Value::String(text) => text.clone(),
            _ => value.to_string(),
        })
        .unwrap_or_default()
}

fn fmt_time(ts: u64) -> String {
    let secs = ts / 1000;
    let s = secs % 60;
    let m = (secs / 60) % 60;
    let h = (secs / 3600) % 24;
    format!("{h:02}:{m:02}:{s:02}")
}

fn handle_event(sessions: RwSignal<Vec<SessionState>>, env: EventEnvelope) {
    let mut list = sessions.get_untracked();
    let session = if let Some(s) = list.iter().find(|s| s.id == env.session_id) {
        s.clone()
    } else {
        let s = SessionState {
            id: env.session_id.clone(),
            client: RwSignal::new(String::new()),
            model: RwSignal::new(String::new()),
            turns: RwSignal::new(Vec::new()),
            is_active: RwSignal::new(true),
            status_chip: RwSignal::new("active".to_string()),
            in_flight: RwSignal::new(0),
        };
        list.push(s.clone());
        sessions.set(list);
        s
    };

    let t = fmt_time(env.ts);

    match env.event {
        SessionEvent::RequestStarted {
            client,
            model,
            path,
            stream,
        } => {
            session.client.set(client);
            session.model.set(model.clone());
            session.is_active.set(true);
            session.in_flight.update(|n| *n += 1);
            session.status_chip.set(if stream {
                "streaming".to_string()
            } else {
                "active".to_string()
            });

            let mut turns = session.turns.get_untracked();

            // KEY REQUIREMENT: Automatically collapse previous turn when a new turn starts!
            for prev_turn in &turns {
                prev_turn.is_open.set(false);
            }

            let new_turn = TurnState {
                id: turns.len() + 1,
                model,
                path,
                ts: env.ts,
                is_open: RwSignal::new(true), // active turn is open
                status: RwSignal::new(Some("in progress".to_string())),
                status_class: RwSignal::new("active".to_string()),
                attempts: RwSignal::new(Vec::new()),
            };
            turns.push(new_turn);
            session.turns.set(turns);
        }
        SessionEvent::AttemptStarted { attempt, .. } => {
            let turns = session.turns.get_untracked();
            if let Some(turn) = turns.last() {
                let mut attempts = turn.attempts.get_untracked();
                // Fold prior attempt
                for prev_att in &attempts {
                    prev_att.is_open.set(false);
                }
                let new_att = AttemptState {
                    num: attempt,
                    status: RwSignal::new("in progress".to_string()),
                    status_class: RwSignal::new("active".to_string()),
                    logs: RwSignal::new(Vec::new()),
                    is_open: RwSignal::new(true),
                };
                attempts.push(new_att);
                turn.attempts.set(attempts);
            }
        }
        SessionEvent::TryingLane { lane, .. } => {
            append_log(&session, format!("[{t}] trying {lane}"), "info");
        }
        SessionEvent::WaitingForSlot { model, .. } => {
            append_log(
                &session,
                format!("[{t}] waiting for rate slot ({model})"),
                "info",
            );
        }
        SessionEvent::Sleeping { lane, duration, .. } => {
            append_log(
                &session,
                format!("[{t}] sleeping {duration} for {lane}"),
                "warn",
            );
        }
        SessionEvent::WokeUp { .. } => {
            append_log(&session, format!("[{t}] woke up from cooldown"), "info");
        }
        SessionEvent::SendingUpstream { .. } => {
            append_log(&session, format!("[{t}] sending request upstream"), "");
        }
        SessionEvent::ResponseHeaders { status, mode, .. } => {
            let cls = if status < 400 { "ok" } else { "warn" };
            append_log(&session, format!("[{t}] response {status} ({mode})"), cls);
        }
        SessionEvent::UpstreamError { error, .. } => {
            append_log(&session, format!("[{t}] upstream error: {error}"), "err");
        }
        SessionEvent::StreamDry { .. } => {
            append_log(
                &session,
                format!("[{t}] SSE stream went dry (2m timeout)"),
                "err",
            );
        }
        SessionEvent::StreamError { error, .. } => {
            append_log(&session, format!("[{t}] stream error: {error}"), "err");
        }
        SessionEvent::ThoughtSignatureLookup {
            found, not_found, ..
        } => {
            append_log(
                &session,
                format!("[{t}] found {found} matching thought signatures, didn't find {not_found}"),
                if not_found > 0 { "warn" } else { "info" },
            );
        }
        SessionEvent::ThoughtSignatureFallbackUsed {
            lane,
            provider,
            model,
            tool_call_id,
            reason,
            ..
        } => {
            let call = tool_call_id
                .as_deref()
                .map_or("unavailable".to_owned(), |id| format!("tool_call_id={id}"));
            append_log(
                &session,
                format!(
                    "[{t}] thought-signature fallback used for {lane} ({provider}/{model}); prior reasoning context may be degraded ({call}, reason={reason})"
                ),
                "warn",
            );
        }
        SessionEvent::LaneBenched {
            lane,
            duration,
            status,
            ..
        } => {
            append_log(
                &session,
                format!("[{t}] benched {lane} for {duration} (status {status})"),
                "warn",
            );
        }
        SessionEvent::LaneSoftExcluded { lane, status, .. } => {
            append_log(
                &session,
                format!("[{t}] soft-excluded {lane} (status {status})"),
                "err",
            );
        }
        SessionEvent::UnknownModel { model, .. } => {
            append_log(
                &session,
                format!("[{t}] virtual model not found: {model}"),
                "err",
            );
            session.in_flight.update(|n| *n = n.saturating_sub(1));
            session.status_chip.set("404".to_string());
            if session.in_flight.get_untracked() == 0 {
                session.is_active.set(false);
            }
            let turns = session.turns.get_untracked();
            if let Some(turn) = turns.last() {
                turn.status.set(Some("404".to_string()));
                turn.status_class.set("err".to_string());
                let attempts = turn.attempts.get_untracked();
                if let Some(att) = attempts.last() {
                    att.status.set("404 unknown model".to_string());
                    att.status_class.set("err".to_string());
                    att.is_open.set(false);
                }
            }
        }
        SessionEvent::RequestCompleted {
            status,
            duration,
            model,
            target_model,
            ..
        } => {
            let ok = status < 400;
            let target = target_model.map(|t| format!(" -> {t}")).unwrap_or_default();
            append_log(
                &session,
                format!("[{t}] completed {status} · {model}{target} ({duration})"),
                if ok { "ok" } else { "err" },
            );

            session.in_flight.update(|n| *n = n.saturating_sub(1));
            session.status_chip.set(format!("{status} · {duration}"));
            if session.in_flight.get_untracked() == 0 {
                session.is_active.set(false);
            }

            let turns = session.turns.get_untracked();
            if let Some(turn) = turns.last() {
                turn.status.set(Some(format!("{status} · {duration}")));
                turn.status_class.set(if ok {
                    "ok".to_string()
                } else {
                    "err".to_string()
                });
                let attempts = turn.attempts.get_untracked();
                if let Some(att) = attempts.last() {
                    att.status.set(format!("{status} ({duration})"));
                    att.status_class.set(if ok {
                        "ok".to_string()
                    } else {
                        "err".to_string()
                    });
                    att.is_open.set(false);
                }
            }
        }
        _ => {}
    }
}

fn append_log(session: &SessionState, text: String, cls: &str) {
    let turns = session.turns.get_untracked();
    if let Some(turn) = turns.last() {
        let attempts = turn.attempts.get_untracked();
        if let Some(att) = attempts.last() {
            let mut logs = att.logs.get_untracked();
            logs.push((text, cls.to_string()));
            att.logs.set(logs);
        }
    }
}

fn main() {
    mount_to_body(App);
}

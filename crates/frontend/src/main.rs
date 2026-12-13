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
                    Tab::Settings => view! { <SettingsView /> }.into_any(),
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
fn SettingsView() -> impl IntoView {
    let settings_data = RwSignal::new(Option::<serde_json::Value>::None);
    let load_error = RwSignal::new(Option::<String>::None);

    Effect::new(move |_| {
        leptos::task::spawn_local(async move {
            match gloo_net::http::Request::get("/api/settings").send().await {
                Ok(resp) if resp.ok() => match resp.json::<serde_json::Value>().await {
                    Ok(val) => settings_data.set(Some(val)),
                    Err(err) => load_error.set(Some(format!("Could not read settings: {err}"))),
                },
                Ok(resp) => load_error.set(Some(format!(
                    "Could not load settings (HTTP {})",
                    resp.status()
                ))),
                Err(err) => load_error.set(Some(format!("Could not load settings: {err}"))),
            }
        });
    });

    view! {
        {move || match settings_data.get() {
            Some(data) => {
                let providers = data.get("providers").and_then(serde_json::Value::as_array)
                    .cloned().unwrap_or_default();
                let provider_rows = providers.iter().map(|provider| vec![
                    setting_text(provider.get("name")),
                    setting_text(provider.get("base_url")),
                    setting_text(provider.get("protocol")),
                    provider.get("keys").and_then(serde_json::Value::as_array)
                        .map_or_else(|| "0".to_string(), |keys| keys.len().to_string()),
                    if provider.get("no_v1").and_then(serde_json::Value::as_bool) == Some(true) {
                        "No".to_string()
                    } else {
                        "Yes".to_string()
                    },
                ]).collect::<Vec<_>>();
                let key_rows = providers.iter().flat_map(|provider| {
                    let name = setting_text(provider.get("name"));
                    provider.get("keys").and_then(serde_json::Value::as_array)
                        .into_iter().flatten().map(move |key| vec![
                            name.clone(),
                            format!("…{}", setting_text(key.get("last4"))),
                            setting_text(key.get("rpm")),
                            if key.get("enabled").and_then(serde_json::Value::as_bool) == Some(true) {
                                "Enabled".to_string()
                            } else {
                                "Disabled".to_string()
                            },
                        ])
                }).collect::<Vec<_>>();
                let client_rows = setting_object_rows(&data, "clients", &["label", "last4", "owner"]);
                let alias_rows = data.get("aliases").and_then(serde_json::Value::as_array)
                    .into_iter().flatten().map(|alias| vec![
                        setting_text(alias.get("name")),
                        alias.get("targets").and_then(serde_json::Value::as_array)
                            .map(|targets| targets.iter().map(|target| format!(
                                "{}:{}", setting_text(target.get("provider")),
                                setting_text(target.get("model"))
                            )).collect::<Vec<_>>().join(", "))
                            .unwrap_or_default(),
                    ]).collect::<Vec<_>>();
                let user_rows = setting_object_rows(&data, "users", &["username", "role"]);
                let limit_rows = data.get("settings").and_then(serde_json::Value::as_object)
                    .map(|settings| settings.iter().map(|(name, value)| vec![
                        name.clone(), setting_value_text(value)
                    ]).collect::<Vec<_>>()).unwrap_or_default();

                view! {
                    <div class="settings-grid">
                        <SettingsTable title="Providers" columns=vec!["Name", "Base URL", "Protocol", "Keys", "/v1 prefix"]
                            rows=provider_rows empty_message="No providers configured" />
                        <SettingsTable title="Provider Keys" columns=vec!["Provider", "Key", "RPM", "Status"]
                            rows=key_rows empty_message="No provider keys configured" />
                        <SettingsTable title="Client Keys" columns=vec!["Label", "Key", "Owner"]
                            rows=client_rows empty_message="No client keys configured" />
                        <SettingsTable title="Model Aliases" columns=vec!["Alias", "Targets"]
                            rows=alias_rows empty_message="No model aliases configured" />
                        <SettingsTable title="Users" columns=vec!["Username", "Role"]
                            rows=user_rows empty_message="No users to display" />
                        <SettingsTable title="Runtime Settings" columns=vec!["Setting", "Value"]
                            rows=limit_rows empty_message="No runtime settings available" />
                    </div>
                }.into_any()
            }
            None => view! {
                <div class="card-panel">
                    <div class="card-panel-body">
                        {move || load_error.get().unwrap_or_else(|| "Loading settings…".to_string())}
                    </div>
                </div>
            }.into_any(),
        }}
    }
}

#[component]
fn SettingsTable(
    title: &'static str,
    columns: Vec<&'static str>,
    rows: Vec<Vec<String>>,
    empty_message: &'static str,
) -> impl IntoView {
    let column_count = columns.len();
    let body = if rows.is_empty() {
        view! {
            <tbody><tr><td colspan=column_count>{empty_message}</td></tr></tbody>
        }
        .into_any()
    } else {
        view! {
            <tbody>
                <For
                    each=move || rows.clone()
                    key=|row| row.join("\u{1f}")
                    children=move |row| view! {
                        <tr>
                            {row.into_iter().map(|value| view! { <td>{value}</td> }).collect_view()}
                        </tr>
                    }
                />
            </tbody>
        }
        .into_any()
    };

    view! {
        <div class="card-panel">
            <div class="card-panel-head">
                <div class="card-panel-title">{title}</div>
            </div>
            <div class="settings-table-scroll">
                <table class="data-table">
                    <thead><tr>{columns.into_iter().map(|column| view! { <th>{column}</th> }).collect_view()}</tr></thead>
                    {body}
                </table>
            </div>
        </div>
    }
}

fn setting_object_rows(data: &serde_json::Value, key: &str, fields: &[&str]) -> Vec<Vec<String>> {
    data.get(key)
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .map(|item| {
            fields
                .iter()
                .map(|field| setting_text(item.get(*field)))
                .collect()
        })
        .collect()
}

fn setting_text(value: Option<&serde_json::Value>) -> String {
    value
        .map(setting_value_text)
        .unwrap_or_else(|| "—".to_string())
}

fn setting_value_text(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "—".to_string(),
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(items) => items
            .iter()
            .map(setting_value_text)
            .collect::<Vec<_>>()
            .join(", "),
        serde_json::Value::Object(items) => items
            .iter()
            .map(|(key, value)| format!("{key}: {}", setting_value_text(value)))
            .collect::<Vec<_>>()
            .join(", "),
        _ => value.to_string(),
    }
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

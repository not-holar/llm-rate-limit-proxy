use core::pin::Pin;
use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{RwLock, mpsc, oneshot};

use bytes::Bytes;
use serde::Deserialize;
use serde_json::{Value, json};

const RETENTION_SECS: u64 = 7 * 24 * 60 * 60;
const MAX_SESSIONS: usize = 10_000;
const SKIP_VALIDATOR: &str = "skip_thought_signature_validator";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct SessionEntry {
    last_updated: u64,
    signatures: HashMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PrepareResult {
    pub(crate) body: Bytes,
    pub(crate) fallback_used: bool,
    pub(crate) tool_call_id: Option<String>,
    pub(crate) found: usize,
    pub(crate) not_found: usize,
}

#[derive(Deserialize)]
struct LegacySignatureKey {
    #[serde(default)]
    session: String,
    tool_call_id: String,
}

#[derive(Deserialize)]
struct LegacySignatureEntry {
    key: LegacySignatureKey,
    signature: String,
    stored_at: u64,
}

type LoadFuture<'a> = Pin<
    Box<dyn core::future::Future<Output = io::Result<HashMap<String, SessionEntry>>> + Send + 'a>,
>;
type RememberFuture<'a> = Pin<Box<dyn core::future::Future<Output = io::Result<()>> + Send + 'a>>;
type PruneFuture<'a> = Pin<Box<dyn core::future::Future<Output = io::Result<()>> + Send + 'a>>;

trait SignatureStore: core::fmt::Debug + Send + Sync {
    fn load(&self) -> LoadFuture<'_>;
    fn remember(
        &self,
        session: &str,
        tool_call_id: &str,
        signature: &str,
        now: u64,
    ) -> RememberFuture<'_>;
    fn prune(&self, cutoff: u64, max_sessions: usize) -> PruneFuture<'_>;
}

#[derive(Debug)]
struct SqliteSignatureStore {
    tx: mpsc::UnboundedSender<DbMessage>,
}

enum DbMessage {
    Load(oneshot::Sender<io::Result<HashMap<String, SessionEntry>>>),
    Remember {
        session: String,
        tool_call_id: String,
        signature: String,
        now: u64,
        reply: oneshot::Sender<io::Result<()>>,
    },
    Prune {
        cutoff: u64,
        max_sessions: usize,
        reply: oneshot::Sender<io::Result<()>>,
    },
}

impl SqliteSignatureStore {
    #[allow(clippy::too_many_lines)]
    async fn new(path: Option<PathBuf>) -> io::Result<Self> {
        let (tx, mut rx) = mpsc::unbounded_channel::<DbMessage>();
        let (init_tx, init_rx) = oneshot::channel();

        tokio::task::spawn_blocking(move || {
            let mut conn = match (|| {
                let (mut conn, jsonl_migration_path) = match path {
                    Some(path) => {
                        if let Some(parent) = path.parent() {
                            let _ = std::fs::create_dir_all(parent);
                        }
                        let (jsonl_path, db_path) =
                            if path.extension().and_then(|ext| ext.to_str()) == Some("jsonl") {
                                (Some(path.clone()), path.with_extension("db"))
                            } else {
                                let jsonl_candidate = path.with_extension("jsonl");
                                let jsonl_path = if jsonl_candidate.exists() {
                                    Some(jsonl_candidate)
                                } else {
                                    None
                                };
                                (jsonl_path, path)
                            };
                        let conn =
                            rusqlite::Connection::open(&db_path).map_err(io::Error::other)?;
                        #[cfg(unix)]
                        {
                            use std::os::unix::fs::PermissionsExt;
                            let _ = std::fs::set_permissions(
                                &db_path,
                                std::fs::Permissions::from_mode(0o600),
                            );
                        }
                        (conn, jsonl_path)
                    }
                    None => (
                        rusqlite::Connection::open_in_memory().map_err(io::Error::other)?,
                        None,
                    ),
                };

                conn.execute_batch(
                    "PRAGMA journal_mode = WAL;
                           PRAGMA synchronous = NORMAL;
                           PRAGMA foreign_keys = ON;",
                )
                .map_err(io::Error::other)?;

                Self::init_tables(&mut conn)?;

                if let Some(jsonl_path) = jsonl_migration_path
                    && jsonl_path.exists()
                    && let Ok(contents) = std::fs::read_to_string(&jsonl_path)
                    && let Ok(tx) = conn.transaction()
                {
                    {
                        if let (Ok(mut session_stmt), Ok(mut sig_stmt)) = (
                            tx.prepare(
                                "INSERT INTO sessions (session_id, last_updated) VALUES (?1, ?2)
                                       ON CONFLICT(session_id) DO UPDATE SET last_updated = MAX(last_updated, excluded.last_updated)
                                       RETURNING id",
                            ),
                            tx.prepare(
                                "INSERT OR REPLACE INTO thought_signatures (session_pk, tool_call_id, signature)
                                       VALUES (?1, ?2, ?3)",
                            ),
                        ) {
                            for line in contents.lines() {
                                if let Ok(entry) = serde_json::from_str::<LegacySignatureEntry>(line) {
                                    let stored_at_i64 =
                                        i64::try_from(entry.stored_at).unwrap_or(i64::MAX);
                                    if let Ok(session_pk) = session_stmt.query_row(
                                        rusqlite::params![entry.key.session, stored_at_i64],
                                        |row| row.get::<_, i64>(0),
                                    ) {
                                        let _ = sig_stmt.execute(rusqlite::params![
                                            session_pk,
                                            entry.key.tool_call_id,
                                            entry.signature,
                                        ]);
                                    }
                                }
                            }
                        }
                    }
                    let _ = tx.commit();
                    let _ = std::fs::remove_file(jsonl_path);
                }
                Ok::<_, io::Error>(conn)
            })() {
                Ok(conn) => {
                    let _ = init_tx.send(Ok(()));
                    conn
                }
                Err(err) => {
                    let _ = init_tx.send(Err(err));
                    return;
                }
            };

            while let Some(msg) = rx.blocking_recv() {
                match msg {
                    DbMessage::Load(reply) => {
                        let res = (|| {
                            let mut stmt = conn
                                .prepare(
                                    "SELECT s.session_id, s.last_updated, ts.tool_call_id, ts.signature
                                           FROM sessions s
                                           JOIN thought_signatures ts ON s.id = ts.session_pk",
                                )
                                .map_err(io::Error::other)?;
                            let rows = stmt
                                .query_map([], |row| {
                                    let session_id: String = row.get(0)?;
                                    let last_updated_raw: i64 = row.get(1)?;
                                    let tool_call_id: String = row.get(2)?;
                                    let signature: String = row.get(3)?;
                                    let last_updated = u64::try_from(last_updated_raw).unwrap_or(0);
                                    Ok((session_id, last_updated, tool_call_id, signature))
                                })
                                .map_err(io::Error::other)?;

                            let mut sessions = HashMap::<String, SessionEntry>::new();
                            for row in rows.flatten() {
                                let (session_id, last_updated, tool_call_id, signature) = row;
                                let entry = sessions.entry(session_id).or_default();
                                entry.last_updated = entry.last_updated.max(last_updated);
                                entry.signatures.insert(tool_call_id, signature);
                            }
                            Ok(sessions)
                        })();
                        let _ = reply.send(res);
                    }
                    DbMessage::Remember {
                        session,
                        tool_call_id,
                        signature,
                        now,
                        reply,
                    } => {
                        let res = (|| {
                            let tx = conn.transaction().map_err(io::Error::other)?;
                            let now_i64 = i64::try_from(now).unwrap_or(i64::MAX);
                            let session_pk: i64 = tx
                                .query_row(
                                    "INSERT INTO sessions (session_id, last_updated) VALUES (?1, ?2)
                                           ON CONFLICT(session_id) DO UPDATE SET last_updated = excluded.last_updated
                                           RETURNING id",
                                    rusqlite::params![session, now_i64],
                                    |row| row.get(0),
                                )
                                .map_err(io::Error::other)?;

                            tx.execute(
                                "INSERT INTO thought_signatures (session_pk, tool_call_id, signature)
                                         VALUES (?1, ?2, ?3)
                                         ON CONFLICT(session_pk, tool_call_id) DO UPDATE SET signature = excluded.signature",
                                rusqlite::params![session_pk, tool_call_id, signature],
                            )
                            .map_err(io::Error::other)?;

                            tx.commit().map_err(io::Error::other)?;
                            Ok(())
                        })();
                        let _ = reply.send(res);
                    }
                    DbMessage::Prune {
                        cutoff,
                        max_sessions,
                        reply,
                    } => {
                        let res = (|| {
                            let cutoff_i64 = i64::try_from(cutoff).unwrap_or(i64::MAX);
                            conn.execute(
                                "DELETE FROM sessions WHERE last_updated < ?1",
                                rusqlite::params![cutoff_i64],
                            )
                            .map_err(io::Error::other)?;

                            let count_i64: i64 = conn
                                .query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get(0))
                                .unwrap_or(0);
                            let count = usize::try_from(count_i64.max(0)).unwrap_or(0);

                            if count > max_sessions {
                                let excess = count - max_sessions;
                                let excess_i64 = i64::try_from(excess).unwrap_or(i64::MAX);
                                conn.execute(
                                    "DELETE FROM sessions WHERE id IN (
                                                 SELECT id FROM sessions ORDER BY last_updated ASC LIMIT ?1
                                             )",
                                    rusqlite::params![excess_i64],
                                )
                                .map_err(io::Error::other)?;
                            }
                            Ok(())
                        })();
                        let _ = reply.send(res);
                    }
                }
            }
        });

        init_rx
            .await
            .map_err(|_| io::Error::other("DB init died"))??;
        Ok(Self { tx })
    }

    fn init_tables(conn: &mut rusqlite::Connection) -> io::Result<()> {
        let has_old_table: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('thought_signatures') WHERE name = 'session'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .is_ok_and(|count| count > 0);

        if has_old_table {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS sessions (
                           id INTEGER PRIMARY KEY AUTOINCREMENT,
                           session_id TEXT NOT NULL UNIQUE,
                           last_updated INTEGER NOT NULL
                       );
                       CREATE INDEX IF NOT EXISTS idx_sessions_last_updated ON sessions (last_updated);

                       INSERT OR IGNORE INTO sessions (session_id, last_updated)
                       SELECT session, MAX(stored_at) FROM thought_signatures GROUP BY session;

                       CREATE TABLE new_thought_signatures (
                           session_pk INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
                           tool_call_id TEXT NOT NULL,
                           signature TEXT NOT NULL,
                           PRIMARY KEY (session_pk, tool_call_id)
                       ) WITHOUT ROWID;

                       INSERT OR REPLACE INTO new_thought_signatures (session_pk, tool_call_id, signature)
                       SELECT s.id, ts.tool_call_id, ts.signature
                       FROM thought_signatures ts
                       JOIN sessions s ON s.session_id = ts.session;

                       DROP TABLE thought_signatures;
                       ALTER TABLE new_thought_signatures RENAME TO thought_signatures;",
            )
            .map_err(io::Error::other)?;
        } else {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS sessions (
                           id INTEGER PRIMARY KEY AUTOINCREMENT,
                           session_id TEXT NOT NULL UNIQUE,
                           last_updated INTEGER NOT NULL
                       );
                       CREATE INDEX IF NOT EXISTS idx_sessions_last_updated ON sessions (last_updated);

                       CREATE TABLE IF NOT EXISTS thought_signatures (
                           session_pk INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
                           tool_call_id TEXT NOT NULL,
                           signature TEXT NOT NULL,
                           PRIMARY KEY (session_pk, tool_call_id)
                       ) WITHOUT ROWID;",
            )
            .map_err(io::Error::other)?;
        }
        Ok(())
    }
}

impl SignatureStore for SqliteSignatureStore {
    fn load(&self) -> LoadFuture<'_> {
        let tx = self.tx.clone();
        Box::pin(async move {
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(DbMessage::Load(reply_tx))
                .map_err(|_| io::Error::other("DB worker died"))?;
            reply_rx
                .await
                .map_err(|_| io::Error::other("DB worker died"))?
        })
    }

    fn remember(
        &self,
        session: &str,
        tool_call_id: &str,
        signature: &str,
        now: u64,
    ) -> RememberFuture<'_> {
        let tx = self.tx.clone();
        let session = session.to_owned();
        let tool_call_id = tool_call_id.to_owned();
        let signature = signature.to_owned();
        Box::pin(async move {
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(DbMessage::Remember {
                session,
                tool_call_id,
                signature,
                now,
                reply: reply_tx,
            })
            .map_err(|_| io::Error::other("DB worker died"))?;
            reply_rx
                .await
                .map_err(|_| io::Error::other("DB worker died"))?
        })
    }

    fn prune(&self, cutoff: u64, max_sessions: usize) -> PruneFuture<'_> {
        let tx = self.tx.clone();
        Box::pin(async move {
            let (reply_tx, reply_rx) = oneshot::channel();
            tx.send(DbMessage::Prune {
                cutoff,
                max_sessions,
                reply: reply_tx,
            })
            .map_err(|_| io::Error::other("DB worker died"))?;
            reply_rx
                .await
                .map_err(|_| io::Error::other("DB worker died"))?
        })
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
struct MemorySignatureStore {
    sessions: RwLock<HashMap<String, SessionEntry>>,
}

#[cfg(test)]
impl SignatureStore for MemorySignatureStore {
    fn load(&self) -> LoadFuture<'_> {
        Box::pin(async move { Ok(self.sessions.read().await.clone()) })
    }

    fn remember(
        &self,
        session: &str,
        tool_call_id: &str,
        signature: &str,
        now: u64,
    ) -> RememberFuture<'_> {
        let session = session.to_owned();
        let tool_call_id = tool_call_id.to_owned();
        let signature = signature.to_owned();
        Box::pin(async move {
            let mut sessions = self.sessions.write().await;
            let entry = sessions.entry(session).or_default();
            entry.last_updated = now;
            entry.signatures.insert(tool_call_id, signature);
            Ok(())
        })
    }

    fn prune(&self, cutoff: u64, max_sessions: usize) -> PruneFuture<'_> {
        Box::pin(async move {
            let mut sessions = self.sessions.write().await;
            sessions.retain(|_, entry| entry.last_updated >= cutoff);
            if sessions.len() > max_sessions {
                let excess = sessions.len() - max_sessions;
                let mut oldest: Vec<_> = sessions
                    .iter()
                    .map(|(session, entry)| (entry.last_updated, session.clone()))
                    .collect();
                oldest.select_nth_unstable_by_key(excess - 1, |(last_updated, _)| *last_updated);
                for (_, session) in &oldest[..excess] {
                    sessions.remove(session);
                }
            }
            Ok(())
        })
    }
}

#[derive(Debug)]
pub(crate) struct ThoughtSignatures {
    store: alloc::sync::Arc<dyn SignatureStore>,
    sessions: RwLock<HashMap<String, SessionEntry>>,
}

impl ThoughtSignatures {
    pub(crate) async fn load(path: Option<PathBuf>) -> Self {
        let store = match SqliteSignatureStore::new(path).await {
            Ok(store) => alloc::sync::Arc::new(store),
            Err(err) => {
                eprintln!("failed to initialize SQLite thought signature store: {err}");
                alloc::sync::Arc::new(SqliteSignatureStore::new(None).await.unwrap())
            }
        };
        Self::with_store(store).await
    }

    async fn with_store(store: alloc::sync::Arc<dyn SignatureStore>) -> Self {
        let stored = store.load().await.unwrap_or_default();
        let mut sessions = stored;
        let now = now_secs();
        let pruned = prune_sessions(&mut sessions, now);
        let cache = Self {
            store,
            sessions: RwLock::new(sessions),
        };
        if pruned {
            let cutoff = now.saturating_sub(RETENTION_SECS);
            let _ = cache.store.prune(cutoff, MAX_SESSIONS).await;
        }
        cache
    }

    #[must_use]
    pub(crate) async fn get(&self, session: &str, tool_call_id: &str) -> Option<String> {
        let sessions = self.sessions.read().await;
        let entry = sessions.get(session)?;
        if now_secs().saturating_sub(entry.last_updated) <= RETENTION_SECS {
            entry.signatures.get(tool_call_id).cloned()
        } else {
            None
        }
    }

    pub(crate) async fn remember(
        &self,
        session: &str,
        tool_call_id: &str,
        signature: &str,
    ) -> io::Result<()> {
        if tool_call_id.is_empty() || signature.is_empty() {
            return Ok(());
        }

        let now = now_secs();
        {
            let mut sessions = self.sessions.write().await;
            let entry = sessions.entry(session.to_owned()).or_default();
            entry.last_updated = now;
            entry
                .signatures
                .insert(tool_call_id.to_owned(), signature.to_owned());
            prune_sessions(&mut sessions, now);
        }

        self.store
            .remember(session, tool_call_id, signature, now)
            .await?;
        let cutoff = now.saturating_sub(RETENTION_SECS);
        self.store.prune(cutoff, MAX_SESSIONS).await
    }

    #[must_use]
    pub(crate) async fn prepare_request(&self, body: &Bytes, session: &str) -> PrepareResult {
        let Ok(mut request) = serde_json::from_slice::<Value>(body) else {
            return PrepareResult {
                body: body.clone(),
                fallback_used: false,
                tool_call_id: None,
                found: 0,
                not_found: 0,
            };
        };
        let Some(messages) = request
            .as_object_mut()
            .and_then(|object| object.get_mut("messages"))
            .and_then(Value::as_array_mut)
        else {
            return PrepareResult {
                body: body.clone(),
                fallback_used: false,
                tool_call_id: None,
                found: 0,
                not_found: 0,
            };
        };

        let mut changed = false;
        let mut fallback_used = false;
        let mut fallback_tool_call_id = None;
        let mut found = 0usize;
        let mut not_found = 0usize;
        for message in messages {
            if message.pointer("/role").and_then(Value::as_str) != Some("assistant")
                || signature(message).is_some()
            {
                continue;
            }
            let Some(tool_calls) = message
                .as_object_mut()
                .and_then(|object| object.get_mut("tool_calls"))
                .and_then(Value::as_array_mut)
            else {
                continue;
            };

            let mut message_has_signature = false;
            for tool_call in tool_calls {
                if signature(tool_call).is_some() {
                    message_has_signature = true;
                    continue;
                }
                if message_has_signature {
                    continue;
                }
                let id = tool_call.pointer("/id").and_then(Value::as_str);
                let resolved = match id {
                    Some(id) => self.get(session, id).await,
                    None => None,
                };
                if resolved.is_some() {
                    found += 1;
                } else {
                    not_found += 1;
                }
                let fallback_used_for_call = resolved.is_none();
                let signature = resolved
                    .clone()
                    .unwrap_or_else(|| SKIP_VALIDATOR.to_owned());
                if fallback_used_for_call {
                    fallback_used = true;
                    if fallback_tool_call_id.is_none() {
                        fallback_tool_call_id = id.map(str::to_owned);
                    }
                }
                if attach_signature(tool_call, &signature) {
                    changed = true;
                    message_has_signature = true;
                }
            }
        }

        if changed {
            let body = serde_json::to_vec(&request).map_or_else(|_| body.clone(), Bytes::from);
            PrepareResult {
                body,
                fallback_used,
                tool_call_id: fallback_tool_call_id,
                found,
                not_found,
            }
        } else {
            PrepareResult {
                body: body.clone(),
                fallback_used,
                tool_call_id: fallback_tool_call_id,
                found,
                not_found,
            }
        }
    }

    pub(crate) async fn capture_json_response(&self, response: &Value, session: &str) {
        let mut collector = SignatureCollector::default();
        collector.observe(response);
        collector.observe_native(response);
        collector.store(self, session).await;
    }

    pub(crate) async fn capture_sse_response(&self, response: &Bytes, session: &str) {
        let mut collector = SignatureCollector::default();
        let text = String::from_utf8_lossy(response);
        for event in text.split("\n\n") {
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
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            if let Ok(value) = serde_json::from_str::<Value>(&data) {
                collector.observe(&value);
                collector.observe_native(&value);
            }
        }
        collector.store(self, session).await;
    }
}

#[derive(Default)]
struct StreamCall {
    id: Option<String>,
    signature: Option<String>,
}

#[derive(Default)]
struct SignatureCollector {
    calls: HashMap<(usize, usize), StreamCall>,
    message_signatures: HashMap<usize, String>,
}

impl SignatureCollector {
    fn observe_native(&mut self, response: &Value) {
        let Some(candidates) = response.get("candidates").and_then(Value::as_array) else {
            return;
        };
        for (candidate_position, candidate) in candidates.iter().enumerate() {
            let choice_index = candidate
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|index| usize::try_from(index).ok())
                .unwrap_or(candidate_position);
            let candidate_signature = candidate
                .get("thoughtSignature")
                .or_else(|| candidate.get("thought_signature"))
                .and_then(Value::as_str)
                .or_else(|| {
                    candidate
                        .pointer("/content/thoughtSignature")
                        .or_else(|| candidate.pointer("/content/thought_signature"))
                        .and_then(Value::as_str)
                });

            let Some(parts) = candidate
                .pointer("/content/parts")
                .and_then(Value::as_array)
            else {
                continue;
            };
            for (call_position, part) in parts.iter().enumerate() {
                let Some(function_call) = part
                    .get("functionCall")
                    .or_else(|| part.get("function_call"))
                else {
                    continue;
                };
                let call_index = call_position;
                let call = self.calls.entry((choice_index, call_index)).or_default();

                let id = part
                    .get("id")
                    .and_then(Value::as_str)
                    .or_else(|| function_call.get("id").and_then(Value::as_str));
                if let Some(id) = id {
                    call.id = Some(id.to_owned());
                }

                let part_signature = part
                    .get("thoughtSignature")
                    .or_else(|| part.get("thought_signature"))
                    .or_else(|| function_call.get("thoughtSignature"))
                    .or_else(|| function_call.get("thought_signature"))
                    .and_then(Value::as_str);
                if let Some(part_signature) = part_signature {
                    call.signature = Some(part_signature.to_owned());
                } else if call_position == 0
                    && let Some(candidate_signature) = candidate_signature
                {
                    call.signature = Some(candidate_signature.to_owned());
                }
            }
        }
    }

    fn observe(&mut self, response: &Value) {
        let Some(choices) = response.get("choices").and_then(Value::as_array) else {
            return;
        };
        for (choice_position, choice) in choices.iter().enumerate() {
            let choice_index = choice
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|index| usize::try_from(index).ok())
                .unwrap_or(choice_position);
            let payload = choice
                .get("message")
                .or_else(|| choice.get("delta"))
                .unwrap_or(choice);
            if let Some(signature) = signature(payload) {
                self.message_signatures
                    .entry(choice_index)
                    .or_insert_with(|| signature.to_owned());
            }

            let Some(tool_calls) = payload.get("tool_calls").and_then(Value::as_array) else {
                continue;
            };
            for (call_position, tool_call) in tool_calls.iter().enumerate() {
                let call_index = tool_call
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|index| usize::try_from(index).ok())
                    .unwrap_or(call_position);
                let call = self.calls.entry((choice_index, call_index)).or_default();
                if let Some(id) = tool_call.get("id").and_then(Value::as_str) {
                    call.id = Some(id.to_owned());
                }
                if let Some(signature) = signature(tool_call) {
                    call.signature = Some(signature.to_owned());
                }
            }
        }
    }

    async fn store(self, cache: &ThoughtSignatures, session: &str) {
        let mut first_call_by_choice = HashMap::new();
        for &(choice_index, call_index) in self.calls.keys() {
            first_call_by_choice
                .entry(choice_index)
                .and_modify(|first: &mut usize| *first = (*first).min(call_index))
                .or_insert(call_index);
        }

        for ((choice_index, call_index), call) in self.calls {
            let Some(id) = call.id else {
                continue;
            };
            let signature = call.signature.or_else(|| {
                (first_call_by_choice.get(&choice_index) == Some(&call_index))
                    .then(|| self.message_signatures.get(&choice_index).cloned())
                    .flatten()
            });
            if let Some(signature) = signature
                && let Err(error) = cache.remember(session, &id, &signature).await
            {
                eprintln!("failed to persist Gemini thought signature: {error}");
            }
        }
    }
}

fn signature(value: &Value) -> Option<&str> {
    [
        "/extra_content/google/thought_signature",
        "/extra_content/google/thoughtSignature",
        "/thoughtSignature",
        "/thought_signature",
    ]
    .iter()
    .find_map(|pointer| value.pointer(pointer).and_then(Value::as_str))
    .filter(|value| !value.is_empty())
}

fn attach_signature(tool_call: &mut Value, signature: &str) -> bool {
    let Some(tool_call) = tool_call.as_object_mut() else {
        return false;
    };
    let extra_content = tool_call
        .entry("extra_content")
        .or_insert_with(|| json!({}));
    let Some(extra_content) = extra_content.as_object_mut() else {
        return false;
    };
    let google = extra_content.entry("google").or_insert_with(|| json!({}));
    let Some(google) = google.as_object_mut() else {
        return false;
    };
    google.insert(
        "thought_signature".to_owned(),
        Value::String(signature.to_owned()),
    );
    true
}

fn prune_sessions(sessions: &mut HashMap<String, SessionEntry>, now: u64) -> bool {
    let before = sessions.len();
    let cutoff = now.saturating_sub(RETENTION_SECS);
    sessions.retain(|_, entry| entry.last_updated >= cutoff);

    if sessions.len() > MAX_SESSIONS {
        let excess = sessions.len() - MAX_SESSIONS;
        let mut oldest: Vec<_> = sessions
            .iter()
            .map(|(session, entry)| (entry.last_updated, session.clone()))
            .collect();
        oldest.select_nth_unstable_by_key(excess - 1, |(last_updated, _)| *last_updated);
        for (_, session) in &oldest[..excess] {
            sessions.remove(session);
        }
    }

    sessions.len() != before
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::sync::Arc;

    #[tokio::test]
    async fn remembers_and_reloads_signatures_from_memory_store() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store.clone()).await;
        cache
            .remember("session", "call-1", "opaque-token")
            .await
            .unwrap();

        let reload = ThoughtSignatures::with_store(store).await;
        assert_eq!(
            reload.get("session", "call-1").await.as_deref(),
            Some("opaque-token")
        );
    }

    #[tokio::test]
    async fn remembers_and_reloads_signatures_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thought-signatures.db");
        let cache = ThoughtSignatures::load(Some(path.clone())).await;
        cache
            .remember("session", "call-1", "opaque-token")
            .await
            .unwrap();

        let reload = ThoughtSignatures::load(Some(path)).await;
        assert_eq!(
            reload.get("session", "call-1").await.as_deref(),
            Some("opaque-token")
        );
    }

    #[tokio::test]
    async fn migrates_legacy_jsonl_signatures_to_sqlite() {
        let dir = tempfile::tempdir().unwrap();
        let jsonl_path = dir.path().join("thought-signatures.jsonl");
        let legacy_entry = json!({
            "key": {
                "session": "legacy-session",
                "tool_call_id": "legacy-call"
            },
            "signature": "legacy-sig",
            "stored_at": now_secs()
        });
        tokio::fs::write(
            &jsonl_path,
            format!("{}\n", serde_json::to_string(&legacy_entry).unwrap()),
        )
        .await
        .unwrap();

        let db_path = dir.path().join("thought-signatures.db");
        let cache = ThoughtSignatures::load(Some(db_path)).await;
        assert_eq!(
            cache.get("legacy-session", "legacy-call").await.as_deref(),
            Some("legacy-sig")
        );
        assert!(!jsonl_path.exists());
    }

    #[test]
    fn prunes_expired_sessions_and_enforces_cap() {
        let mut sessions = HashMap::new();
        let mut old_entry = SessionEntry {
            last_updated: 1,
            signatures: HashMap::new(),
        };
        old_entry.signatures.insert("old".into(), "expired".into());
        sessions.insert("old-session".into(), old_entry);

        for index in 0..=MAX_SESSIONS {
            let session_name = format!("session-{index}");
            let mut entry = SessionEntry {
                last_updated: 2,
                signatures: HashMap::new(),
            };
            entry
                .signatures
                .insert(index.to_string(), "signature".into());
            sessions.insert(session_name, entry);
        }

        assert!(prune_sessions(&mut sessions, RETENTION_SECS + 2));
        assert_eq!(sessions.len(), MAX_SESSIONS);
        assert!(!sessions.contains_key("old-session"));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn persisted_cache_is_private() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thought-signatures.db");
        let cache = ThoughtSignatures::load(Some(path.clone())).await;
        cache
            .remember("session", "call-1", "opaque-token")
            .await
            .unwrap();

        let metadata = tokio::fs::metadata(path).await.unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    }

    #[tokio::test]
    async fn restores_cached_signatures_and_uses_fallback_on_miss() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        cache
            .remember("session", "cached", "real-signature")
            .await
            .unwrap();
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"cached"}]},{"role":"assistant","tool_calls":[{"id":"missing"}]}]}"#,
        );

        let prepared = cache.prepare_request(&request, "session").await;
        let value: Value = serde_json::from_slice(&prepared.body).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("real-signature"))
        );
        assert_eq!(
            value.pointer("/messages/1/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!(SKIP_VALIDATOR))
        );
        assert_eq!(prepared.found, 1);
        assert_eq!(prepared.not_found, 1);
    }

    #[tokio::test]
    async fn missing_tool_call_id_uses_skip_validator_and_reports_fallback() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"type":"function","function":{"name":"read_file","arguments":"{}"}}]}]}"#,
        );

        let prepared = cache.prepare_request(&request, "session").await;
        let value: Value = serde_json::from_slice(&prepared.body).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!(SKIP_VALIDATOR))
        );
        assert!(prepared.fallback_used);
        assert_eq!(prepared.tool_call_id, None);
    }

    #[tokio::test]
    async fn exact_signature_is_not_shared_across_sessions() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        cache
            .remember("session-a", "call-1", "opaque-a")
            .await
            .unwrap();

        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"call-1","type":"function","function":{"name":"read_file","arguments":"{}"}}]}]}"#,
        );
        let prepared = cache.prepare_request(&request, "session-b").await;
        let value: Value = serde_json::from_slice(&prepared.body).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!(SKIP_VALIDATOR))
        );
        assert!(prepared.fallback_used);
        assert_eq!(prepared.tool_call_id.as_deref(), Some("call-1"));
    }

    #[tokio::test]
    async fn keeps_existing_signatures_and_only_applies_message_signature_to_first_call() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","thoughtSignature":"provided","tool_calls":[{"id":"one"},{"id":"two"}]},{"role":"assistant","tool_calls":[{"id":"three","extra_content":{"google":{"thought_signature":"already"}}}]}]}"#,
        );
        let prepared = cache.prepare_request(&request, "session").await;
        let value: Value = serde_json::from_slice(&prepared.body).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            None,
            "the message-level signature remains untouched"
        );
        assert_eq!(
            value.pointer("/messages/0/tool_calls/1/extra_content/google/thought_signature"),
            None,
            "a message-level signature is not copied to sibling calls"
        );
        assert_eq!(
            value.pointer("/messages/1/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("already"))
        );
    }

    #[tokio::test]
    async fn adds_only_one_signature_to_a_parallel_tool_call_group() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        cache
            .remember("session", "first", "real-signature")
            .await
            .unwrap();
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"first"},{"id":"second"}]}]}"#,
        );

        let prepared = cache.prepare_request(&request, "session").await;
        let value: Value = serde_json::from_slice(&prepared.body).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("real-signature"))
        );
        assert_eq!(
            value.pointer("/messages/0/tool_calls/1/extra_content/google/thought_signature"),
            None
        );
    }

    #[tokio::test]
    async fn handles_parallel_remember_calls() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = Arc::new(ThoughtSignatures::with_store(store).await);

        let (first, second) = tokio::join!(
            cache.remember("session", "first", "sig-one"),
            cache.remember("session", "second", "sig-two")
        );
        first.unwrap();
        second.unwrap();

        assert_eq!(
            cache.get("session", "first").await.as_deref(),
            Some("sig-one")
        );
        assert_eq!(
            cache.get("session", "second").await.as_deref(),
            Some("sig-two")
        );
    }

    #[tokio::test]
    async fn captures_native_candidate_signature_from_raw_payload() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        let native = json!({
            "candidates": [{
                "index": 0,
                "content": {"parts": [{
                    "id": "call-native",
                    "functionCall": {"name": "read_file", "args": {"path": "x"}},
                    "thoughtSignature": "native-opaque"
                }]}
            }]
        });
        cache.capture_json_response(&native, "session").await;
        assert_eq!(
            cache.get("session", "call-native").await.as_deref(),
            Some("native-opaque")
        );
        assert_eq!(cache.get("other-session", "call-native").await, None);
    }

    #[tokio::test]
    async fn captures_signatures_from_buffered_and_streamed_tool_calls() {
        let store = Arc::new(MemorySignatureStore {
            sessions: RwLock::new(HashMap::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        let buffered = json!({
            "choices": [{
                "message": {
                    "thoughtSignature": "message-signature",
                    "tool_calls": [{"id": "first"}, {"id": "second"}]
                }
            }]
        });
        cache.capture_json_response(&buffered, "session").await;
        assert_eq!(
            cache.get("session", "first").await.as_deref(),
            Some("message-signature")
        );
        assert_eq!(cache.get("session", "second").await, None);

        let streamed = Bytes::from(
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"streamed\"}]}}]}\n\n\
             data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"extra_content\":{\"google\":{\"thought_signature\":\"stream-signature\"}}}]}}]}\n\n\
             data: [DONE]\n\n",
        );
        cache.capture_sse_response(&streamed, "session").await;
        assert_eq!(
            cache.get("session", "streamed").await.as_deref(),
            Some("stream-signature")
        );
    }
}

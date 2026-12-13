use core::pin::Pin;
use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::RwLock;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const RETENTION_SECS: u64 = 7 * 24 * 60 * 60;
const MAX_ENTRIES: usize = 10_000;
const SKIP_VALIDATOR: &str = "skip_thought_signature_validator";

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
struct SignatureKey {
    provider: String,
    model: String,
    #[serde(default)]
    session: String,
    tool_call_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PrepareResult {
    pub(crate) body: Bytes,
    pub(crate) fallback_used: bool,
    pub(crate) tool_call_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct SignatureEntry {
    key: SignatureKey,
    signature: String,
    stored_at: u64,
}

type LoadFuture<'a> =
    Pin<Box<dyn core::future::Future<Output = io::Result<Vec<SignatureEntry>>> + Send + 'a>>;
type PersistFuture<'a> = Pin<Box<dyn core::future::Future<Output = io::Result<()>> + Send + 'a>>;

trait SignatureStore: core::fmt::Debug + Send + Sync {
    fn load(&self) -> LoadFuture<'_>;
    fn persist(&self, entries: &[SignatureEntry]) -> PersistFuture<'_>;
}

#[derive(Debug)]
struct DiskSignatureStore {
    path: Option<PathBuf>,
}

impl SignatureStore for DiskSignatureStore {
    fn load(&self) -> LoadFuture<'_> {
        let path = self.path.clone();
        Box::pin(async move {
            let Some(path) = path else {
                return Ok(Vec::new());
            };
            let contents = match tokio::fs::read_to_string(&path).await {
                Ok(contents) => contents,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(error) => return Err(error),
            };
            Ok(contents
                .lines()
                .filter_map(|line| serde_json::from_str::<SignatureEntry>(line).ok())
                .collect())
        })
    }

    fn persist(&self, entries: &[SignatureEntry]) -> PersistFuture<'_> {
        let path = self.path.clone();
        let entries = entries.to_vec();
        Box::pin(async move {
            let Some(path) = path else {
                return Ok(());
            };
            let mut serialized = String::new();
            for entry in entries {
                serialized.push_str(&serde_json::to_string(&entry).map_err(io::Error::other)?);
                serialized.push('\n');
            }
            let temp = path.with_extension("jsonl.tmp");
            tokio::fs::write(&temp, serialized).await?;
            #[cfg(unix)]
            tokio::fs::set_permissions(&temp, std::os::unix::fs::Permissions::from_mode(0o600))
                .await?;
            tokio::fs::rename(temp, path).await
        })
    }
}

#[cfg(test)]
#[derive(Debug)]
struct MemorySignatureStore {
    entries: RwLock<Vec<SignatureEntry>>,
}

#[cfg(test)]
impl SignatureStore for MemorySignatureStore {
    fn load(&self) -> LoadFuture<'_> {
        Box::pin(async move { Ok(self.entries.read().await.clone()) })
    }

    fn persist(&self, entries: &[SignatureEntry]) -> PersistFuture<'_> {
        let entries = entries.to_vec();
        Box::pin(async move {
            *self.entries.write().await = entries;
            Ok(())
        })
    }
}

#[derive(Debug)]
pub(crate) struct ThoughtSignatures {
    store: alloc::sync::Arc<dyn SignatureStore>,
    entries: RwLock<HashMap<SignatureKey, SignatureEntry>>,
}

impl ThoughtSignatures {
    pub(crate) async fn load(path: Option<PathBuf>) -> Self {
        Self::with_store(alloc::sync::Arc::new(DiskSignatureStore { path })).await
    }

    async fn with_store(store: alloc::sync::Arc<dyn SignatureStore>) -> Self {
        let stored = store.load().await.unwrap_or_default();
        let mut entries = HashMap::new();
        for entry in stored {
            entries.insert(entry.key.clone(), entry);
        }
        let pruned = prune_entries(&mut entries, now_secs());
        let cache = Self {
            store,
            entries: RwLock::new(entries),
        };
        if pruned {
            let _ = cache.persist().await;
        }
        cache
    }

    #[must_use]
    pub(crate) async fn get(
        &self,
        provider: &str,
        model: &str,
        session: &str,
        tool_call_id: &str,
    ) -> Option<String> {
        let key = SignatureKey {
            provider: provider.to_owned(),
            model: model.to_owned(),
            session: session.to_owned(),
            tool_call_id: tool_call_id.to_owned(),
        };
        let entries = self.entries.read().await;
        let entry = entries.get(&key)?;
        (now_secs().saturating_sub(entry.stored_at) <= RETENTION_SECS)
            .then(|| entry.signature.clone())
    }

    pub(crate) async fn remember(
        &self,
        provider: &str,
        model: &str,
        session: &str,
        tool_call_id: &str,
        signature: &str,
    ) -> io::Result<()> {
        if tool_call_id.is_empty() || signature.is_empty() {
            return Ok(());
        }

        let key = SignatureKey {
            provider: provider.to_owned(),
            model: model.to_owned(),
            session: session.to_owned(),
            tool_call_id: tool_call_id.to_owned(),
        };
        let mut entries = self.entries.write().await;
        let now = now_secs();
        prune_entries(&mut entries, now);
        entries.insert(
            key.clone(),
            SignatureEntry {
                key,
                signature: signature.to_owned(),
                stored_at: now,
            },
        );
        prune_entries(&mut entries, now);
        let snapshot = entries.values().cloned().collect::<Vec<_>>();
        drop(entries);
        self.store.persist(&snapshot).await
    }

    #[must_use]
    pub(crate) async fn prepare_request(
        &self,
        body: &Bytes,
        provider: &str,
        model: &str,
        session: &str,
    ) -> PrepareResult {
        let Ok(mut request) = serde_json::from_slice::<Value>(body) else {
            return PrepareResult {
                body: body.clone(),
                fallback_used: false,
                tool_call_id: None,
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
            };
        };

        let mut changed = false;
        let mut fallback_used = false;
        let mut fallback_tool_call_id = None;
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
                    Some(id) => self.get(provider, model, session, id).await,
                    None => None,
                };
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
            }
        } else {
            PrepareResult {
                body: body.clone(),
                fallback_used,
                tool_call_id: fallback_tool_call_id,
            }
        }
    }

    pub(crate) async fn capture_json_response(
        &self,
        response: &Value,
        provider: &str,
        model: &str,
        session: &str,
    ) {
        let mut collector = SignatureCollector::default();
        collector.observe(response);
        collector.observe_native(response);
        collector.store(self, provider, model, session).await;
    }

    pub(crate) async fn capture_sse_response(
        &self,
        response: &Bytes,
        provider: &str,
        model: &str,
        session: &str,
    ) {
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
        collector.store(self, provider, model, session).await;
    }

    async fn persist(&self) -> io::Result<()> {
        let snapshot = {
            let entries = self.entries.read().await;
            entries.values().cloned().collect::<Vec<_>>()
        };
        self.store.persist(&snapshot).await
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

    async fn store(self, cache: &ThoughtSignatures, provider: &str, model: &str, session: &str) {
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
                && let Err(error) = cache
                    .remember(provider, model, session, &id, &signature)
                    .await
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

fn prune_entries(entries: &mut HashMap<SignatureKey, SignatureEntry>, now: u64) -> bool {
    let before = entries.len();
    let cutoff = now.saturating_sub(RETENTION_SECS);
    entries.retain(|_, entry| entry.stored_at >= cutoff);

    if entries.len() > MAX_ENTRIES {
        let mut oldest: Vec<_> = entries
            .values()
            .map(|entry| (entry.stored_at, entry.key.clone()))
            .collect();
        oldest.sort_unstable_by_key(|(stored_at, _)| *stored_at);
        for (_, key) in oldest.into_iter().take(entries.len() - MAX_ENTRIES) {
            entries.remove(&key);
        }
    }

    entries.len() != before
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
            entries: RwLock::new(Vec::new()),
        });
        let cache = ThoughtSignatures::with_store(store.clone()).await;
        cache
            .remember("provider", "model", "session", "call-1", "opaque-token")
            .await
            .unwrap();

        let reload = ThoughtSignatures::with_store(store).await;
        assert_eq!(
            reload
                .get("provider", "model", "session", "call-1")
                .await
                .as_deref(),
            Some("opaque-token")
        );
        assert_eq!(
            reload
                .get("provider", "other-model", "session", "call-1")
                .await,
            None
        );
    }

    #[tokio::test]
    async fn remembers_and_reloads_signatures_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thought-signatures.jsonl");
        let cache = ThoughtSignatures::load(Some(path.clone())).await;
        cache
            .remember("provider", "model", "session", "call-1", "opaque-token")
            .await
            .unwrap();

        let reload = ThoughtSignatures::load(Some(path)).await;
        assert_eq!(
            reload
                .get("provider", "model", "session", "call-1")
                .await
                .as_deref(),
            Some("opaque-token")
        );
    }

    #[test]
    fn prunes_expired_entries_and_enforces_cap() {
        let mut entries = HashMap::new();
        let old_key = SignatureKey {
            provider: "p".into(),
            model: "m".into(),
            session: "session".into(),
            tool_call_id: "old".into(),
        };
        entries.insert(
            old_key.clone(),
            SignatureEntry {
                key: old_key,
                signature: "expired".into(),
                stored_at: 1,
            },
        );
        for index in 0..=MAX_ENTRIES {
            let key = SignatureKey {
                provider: "p".into(),
                model: "m".into(),
                session: "session".into(),
                tool_call_id: index.to_string(),
            };
            entries.insert(
                key.clone(),
                SignatureEntry {
                    key,
                    signature: "signature".into(),
                    stored_at: 2,
                },
            );
        }

        assert!(prune_entries(&mut entries, RETENTION_SECS + 2));
        assert_eq!(entries.len(), MAX_ENTRIES);
        assert!(!entries.contains_key(&SignatureKey {
            provider: "p".into(),
            model: "m".into(),
            session: "session".into(),
            tool_call_id: "old".into(),
        }));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn persisted_cache_is_private() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thought-signatures.jsonl");
        let cache = ThoughtSignatures::load(Some(path.clone())).await;
        cache
            .remember("provider", "model", "session", "call-1", "opaque-token")
            .await
            .unwrap();

        let metadata = tokio::fs::metadata(path).await.unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    }

    #[tokio::test]
    async fn restores_cached_signatures_and_uses_fallback_on_miss() {
        let store = Arc::new(MemorySignatureStore {
            entries: RwLock::new(Vec::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        cache
            .remember("provider", "model", "session", "cached", "real-signature")
            .await
            .unwrap();
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"cached"}]},{"role":"assistant","tool_calls":[{"id":"missing"}]}]}"#,
        );

        let prepared = cache
            .prepare_request(&request, "provider", "model", "session")
            .await;
        let value: Value = serde_json::from_slice(&prepared.body).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("real-signature"))
        );
        assert_eq!(
            value.pointer("/messages/1/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!(SKIP_VALIDATOR))
        );
    }

    #[tokio::test]
    async fn missing_tool_call_id_uses_skip_validator_and_reports_fallback() {
        let store = Arc::new(MemorySignatureStore {
            entries: RwLock::new(Vec::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"type":"function","function":{"name":"read_file","arguments":"{}"}}]}]}"#,
        );

        let prepared = cache
            .prepare_request(&request, "provider", "model", "session")
            .await;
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
            entries: RwLock::new(Vec::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        cache
            .remember("provider", "model", "session-a", "call-1", "opaque-a")
            .await
            .unwrap();

        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"call-1","type":"function","function":{"name":"read_file","arguments":"{}"}}]}]}"#,
        );
        let prepared = cache
            .prepare_request(&request, "provider", "model", "session-b")
            .await;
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
            entries: RwLock::new(Vec::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","thoughtSignature":"provided","tool_calls":[{"id":"one"},{"id":"two"}]},{"role":"assistant","tool_calls":[{"id":"three","extra_content":{"google":{"thought_signature":"already"}}}]}]}"#,
        );
        let prepared = cache
            .prepare_request(&request, "provider", "model", "session")
            .await;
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
            entries: RwLock::new(Vec::new()),
        });
        let cache = ThoughtSignatures::with_store(store).await;
        cache
            .remember("provider", "model", "session", "first", "real-signature")
            .await
            .unwrap();
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"first"},{"id":"second"}]}]}"#,
        );

        let prepared = cache
            .prepare_request(&request, "provider", "model", "session")
            .await;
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
            entries: RwLock::new(Vec::new()),
        });
        let cache = Arc::new(ThoughtSignatures::with_store(store).await);

        let (first, second) = tokio::join!(
            cache.remember("provider", "model", "session", "first", "sig-one"),
            cache.remember("provider", "model", "session", "second", "sig-two")
        );
        first.unwrap();
        second.unwrap();

        assert_eq!(
            cache
                .get("provider", "model", "session", "first")
                .await
                .as_deref(),
            Some("sig-one")
        );
        assert_eq!(
            cache
                .get("provider", "model", "session", "second")
                .await
                .as_deref(),
            Some("sig-two")
        );
    }

    #[tokio::test]
    async fn captures_native_candidate_signature_from_raw_payload() {
        let store = Arc::new(MemorySignatureStore {
            entries: RwLock::new(Vec::new()),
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
        cache
            .capture_json_response(&native, "provider", "model", "session")
            .await;
        assert_eq!(
            cache
                .get("provider", "model", "session", "call-native")
                .await
                .as_deref(),
            Some("native-opaque")
        );
        assert_eq!(
            cache
                .get("provider", "model", "other-session", "call-native")
                .await,
            None
        );
    }

    #[tokio::test]
    async fn captures_signatures_from_buffered_and_streamed_tool_calls() {
        let store = Arc::new(MemorySignatureStore {
            entries: RwLock::new(Vec::new()),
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
        cache
            .capture_json_response(&buffered, "provider", "model", "session")
            .await;
        assert_eq!(
            cache
                .get("provider", "model", "session", "first")
                .await
                .as_deref(),
            Some("message-signature")
        );
        assert_eq!(
            cache.get("provider", "model", "session", "second").await,
            None
        );

        let streamed = Bytes::from(
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"streamed\"}]}}]}\n\n\
             data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"extra_content\":{\"google\":{\"thought_signature\":\"stream-signature\"}}}]}}]}\n\n\
             data: [DONE]\n\n",
        );
        cache
            .capture_sse_response(&streamed, "provider", "model", "session")
            .await;
        assert_eq!(
            cache
                .get("provider", "model", "session", "streamed")
                .await
                .as_deref(),
            Some("stream-signature")
        );
    }
}

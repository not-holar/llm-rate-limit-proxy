use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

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
    tool_call_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct SignatureEntry {
    key: SignatureKey,
    signature: String,
    stored_at: u64,
}

#[derive(Debug)]
pub(crate) struct ThoughtSignatures {
    path: Option<PathBuf>,
    entries: Mutex<HashMap<SignatureKey, SignatureEntry>>,
}

impl ThoughtSignatures {
    #[must_use]
    pub(crate) fn load(path: Option<PathBuf>) -> Self {
        let mut entries = HashMap::new();
        if let Some(path) = &path
            && let Ok(contents) = fs::read_to_string(path)
        {
            for line in contents.lines() {
                if let Ok(entry) = serde_json::from_str::<SignatureEntry>(line) {
                    entries.insert(entry.key.clone(), entry);
                }
            }
        }

        let pruned = prune_entries(&mut entries, now_secs());
        let cache = Self {
            path,
            entries: Mutex::new(entries),
        };
        if pruned {
            let _ = cache.persist();
        }
        cache
    }

    #[must_use]
    pub(crate) fn get(&self, provider: &str, model: &str, tool_call_id: &str) -> Option<String> {
        let key = SignatureKey {
            provider: provider.to_owned(),
            model: model.to_owned(),
            tool_call_id: tool_call_id.to_owned(),
        };
        let entries = self.entries.lock().unwrap();
        let entry = entries.get(&key)?;
        (now_secs().saturating_sub(entry.stored_at) <= RETENTION_SECS)
            .then(|| entry.signature.clone())
    }

    pub(crate) fn remember(
        &self,
        provider: &str,
        model: &str,
        tool_call_id: &str,
        signature: &str,
    ) -> io::Result<()> {
        if tool_call_id.is_empty() || signature.is_empty() {
            return Ok(());
        }

        let key = SignatureKey {
            provider: provider.to_owned(),
            model: model.to_owned(),
            tool_call_id: tool_call_id.to_owned(),
        };
        let mut entries = self.entries.lock().unwrap();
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
        persist_entries(self.path.as_deref(), &entries)
    }

    #[must_use]
    pub(crate) fn prepare_request(&self, body: &Bytes, provider: &str, model: &str) -> Bytes {
        let Ok(mut request) = serde_json::from_slice::<Value>(body) else {
            return body.clone();
        };
        let Some(messages) = request
            .as_object_mut()
            .and_then(|object| object.get_mut("messages"))
            .and_then(Value::as_array_mut)
        else {
            return body.clone();
        };

        let mut changed = false;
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
                let Some(id) = tool_call.pointer("/id").and_then(Value::as_str) else {
                    continue;
                };
                let signature = self
                    .get(provider, model, id)
                    .unwrap_or_else(|| SKIP_VALIDATOR.to_owned());
                if attach_signature(tool_call, &signature) {
                    changed = true;
                    message_has_signature = true;
                }
            }
        }

        if changed {
            serde_json::to_vec(&request).map_or_else(|_| body.clone(), Bytes::from)
        } else {
            body.clone()
        }
    }

    pub(crate) fn capture_json_response(&self, response: &Value, provider: &str, model: &str) {
        let mut collector = SignatureCollector::default();
        collector.observe(response);
        collector.store(self, provider, model);
    }

    pub(crate) fn capture_sse_response(&self, response: &Bytes, provider: &str, model: &str) {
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
            }
        }
        collector.store(self, provider, model);
    }

    fn persist(&self) -> io::Result<()> {
        let entries = self.entries.lock().unwrap();
        persist_entries(self.path.as_deref(), &entries)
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

    fn store(self, cache: &ThoughtSignatures, provider: &str, model: &str) {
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
                && let Err(error) = cache.remember(provider, model, &id, &signature)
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

fn persist_entries(
    path: Option<&std::path::Path>,
    entries: &HashMap<SignatureKey, SignatureEntry>,
) -> io::Result<()> {
    let Some(path) = path else {
        return Ok(());
    };
    let mut serialized: Vec<_> = entries.values().collect();
    serialized.sort_unstable_by(|left, right| {
        left.stored_at
            .cmp(&right.stored_at)
            .then_with(|| left.key.tool_call_id.cmp(&right.key.tool_call_id))
    });

    let mut options = OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        options.mode(0o600);
        let mut file = options.open(path)?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        write_entries(&mut file, serialized)
    }
    #[cfg(not(unix))]
    {
        let mut file = options.open(path)?;
        write_entries(&mut file, serialized)
    }
}

fn write_entries(file: &mut fs::File, entries: Vec<&SignatureEntry>) -> io::Result<()> {
    for entry in entries {
        serde_json::to_writer(&mut *file, entry).map_err(io::Error::other)?;
        file.write_all(b"\n")?;
    }
    file.flush()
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

    #[test]
    fn remembers_and_reloads_signatures() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thought-signatures.jsonl");
        {
            let cache = ThoughtSignatures::load(Some(path.clone()));
            cache
                .remember("provider", "model", "call-1", "opaque-token")
                .unwrap();
        }

        let cache = ThoughtSignatures::load(Some(path));
        assert_eq!(
            cache.get("provider", "model", "call-1").as_deref(),
            Some("opaque-token")
        );
        assert_eq!(cache.get("provider", "other-model", "call-1"), None);
    }

    #[test]
    fn prunes_expired_entries_and_enforces_cap() {
        let mut entries = HashMap::new();
        let old_key = SignatureKey {
            provider: "p".into(),
            model: "m".into(),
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
            tool_call_id: "old".into(),
        }));
    }

    #[test]
    #[cfg(unix)]
    fn persisted_cache_is_private() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thought-signatures.jsonl");
        ThoughtSignatures::load(Some(path.clone()))
            .remember("provider", "model", "call-1", "opaque-token")
            .unwrap();
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn restores_cached_signatures_and_uses_fallback_on_miss() {
        let cache = ThoughtSignatures::load(None);
        cache
            .remember("provider", "model", "cached", "real-signature")
            .unwrap();
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"cached"}]},{"role":"assistant","tool_calls":[{"id":"missing"}]}]}"#,
        );

        let prepared = cache.prepare_request(&request, "provider", "model");
        let value: Value = serde_json::from_slice(&prepared).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("real-signature"))
        );
        assert_eq!(
            value.pointer("/messages/1/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!(SKIP_VALIDATOR))
        );
    }

    #[test]
    fn keeps_existing_signatures_and_only_applies_message_signature_to_first_call() {
        let cache = ThoughtSignatures::load(None);
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","thoughtSignature":"provided","tool_calls":[{"id":"one"},{"id":"two"}]},{"role":"assistant","tool_calls":[{"id":"three","extra_content":{"google":{"thought_signature":"already"}}}]}]}"#,
        );
        let prepared = cache.prepare_request(&request, "provider", "model");
        let value: Value = serde_json::from_slice(&prepared).unwrap();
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

    #[test]
    fn adds_only_one_signature_to_a_parallel_tool_call_group() {
        let cache = ThoughtSignatures::load(None);
        cache
            .remember("provider", "model", "first", "real-signature")
            .unwrap();
        let request = Bytes::from(
            r#"{"messages":[{"role":"assistant","tool_calls":[{"id":"first"},{"id":"second"}]}]}"#,
        );

        let prepared = cache.prepare_request(&request, "provider", "model");
        let value: Value = serde_json::from_slice(&prepared).unwrap();
        assert_eq!(
            value.pointer("/messages/0/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("real-signature"))
        );
        assert_eq!(
            value.pointer("/messages/0/tool_calls/1/extra_content/google/thought_signature"),
            None
        );
    }

    #[test]
    fn captures_signatures_from_buffered_and_streamed_tool_calls() {
        let cache = ThoughtSignatures::load(None);
        let buffered = json!({
            "choices": [{
                "message": {
                    "thoughtSignature": "message-signature",
                    "tool_calls": [{"id": "first"}, {"id": "second"}]
                }
            }]
        });
        cache.capture_json_response(&buffered, "provider", "model");
        assert_eq!(
            cache.get("provider", "model", "first").as_deref(),
            Some("message-signature")
        );
        assert_eq!(cache.get("provider", "model", "second"), None);

        let streamed = Bytes::from(
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"streamed\"}]}}]}\n\n\
             data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"extra_content\":{\"google\":{\"thought_signature\":\"stream-signature\"}}}]}}]}\n\n\
             data: [DONE]\n\n",
        );
        cache.capture_sse_response(&streamed, "provider", "model");
        assert_eq!(
            cache.get("provider", "model", "streamed").as_deref(),
            Some("stream-signature")
        );
    }
}

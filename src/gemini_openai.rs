use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use serde_json::{Map, Value, json};

static NEXT_CALL_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
pub(crate) struct StreamState {
    thought_by_choice: HashMap<usize, bool>,
    native_call_ids: HashMap<(usize, usize), String>,
    native_response_id: Option<String>,
}

pub(crate) fn convert_buffered(body: &Bytes) -> Bytes {
    let Ok(mut response) = serde_json::from_slice::<Value>(body) else {
        return body.clone();
    };
    if response.get("choices").is_some() {
        normalize_openai_response(&mut response);
    } else if response.get("data").is_some()
        && response.get("object").and_then(Value::as_str) == Some("list")
    {
        normalize_openai_embeddings(&mut response);
    } else if response.get("candidates").is_some() {
        response = native_response_to_openai(response);
    } else if response.get("embedding").is_some() || response.get("embeddings").is_some() {
        response = native_embeddings_to_openai(response);
    } else if response.get("messages").is_some() {
        response = openai_to_native(response);
    } else {
        return body.clone();
    }
    serde_json::to_vec(&response).map_or_else(|_| body.clone(), Bytes::from)
}

pub(crate) fn openai_to_native(mut body: Value) -> Value {
    let Some(object) = body.as_object_mut() else {
        return body;
    };
    let messages = object.remove("messages").unwrap_or_default();
    let mut contents = Vec::new();
    if let Some(messages) = messages.as_array() {
        for message in messages {
            let role = message
                .get("role")
                .and_then(Value::as_str)
                .unwrap_or("user");
            let role = match role {
                "assistant" => "model",
                _ => "user",
            };
            let content = message.get("content").cloned().unwrap_or(Value::Null);
            let mut parts = Vec::new();
            match content {
                Value::String(text) => parts.push(json!({"text": text})),
                Value::Array(array) => {
                    for part in array {
                        if let Some(text) = part.get("text").and_then(Value::as_str) {
                            parts.push(json!({"text": text}));
                        } else if let Some(image_url) =
                            part.pointer("/image_url/url").and_then(Value::as_str)
                            && let Some((mime, data)) = parse_data_uri(image_url)
                        {
                            parts.push(json!({"inline_data": {"mime_type": mime, "data": data}}));
                        }
                    }
                }
                _ => {}
            }
            if !parts.is_empty() {
                contents.push(json!({"role": role, "parts": parts}));
            }
        }
    }

    let mut native = json!({ "contents": contents });
    if let Some(native_obj) = native.as_object_mut() {
        if let Some(temp) = object.remove("temperature") {
            native_obj.insert(
                "generationConfig".to_owned(),
                json!({ "temperature": temp }),
            );
        }
        if let Some(max_tokens) = object
            .remove("max_tokens")
            .or_else(|| object.remove("max_completion_tokens"))
        {
            native_obj
                .entry("generationConfig".to_owned())
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .unwrap()
                .insert("maxOutputTokens".to_owned(), max_tokens);
        }
        if let Some(stop) = object.remove("stop") {
            native_obj
                .entry("generationConfig".to_owned())
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .unwrap()
                .insert("stopSequences".to_owned(), stop);
        }
        if let Some(tools) = object.remove("tools") {
            let mut native_tools = Vec::new();
            let mut function_declarations = Vec::new();
            if let Some(tools) = tools.as_array() {
                for tool in tools {
                    if tool.get("type").and_then(Value::as_str) == Some("function")
                        && let Some(func) = tool.get("function")
                    {
                        function_declarations.push(func.clone());
                    }
                }
            }
            if !function_declarations.is_empty() {
                native_tools.push(json!({ "function_declarations": function_declarations }));
                native_obj.insert("tools".to_owned(), Value::Array(native_tools));
            }
        }
    }
    native
}

fn parse_data_uri(uri: &str) -> Option<(&str, &str)> {
    let uri = uri.strip_prefix("data:")?;
    let (mime, rest) = uri.split_once(';')?;
    let data = rest.strip_prefix("base64,")?;
    Some((mime, data))
}

pub(crate) fn convert_sse(body: &Bytes) -> Bytes {
    let mut state = StreamState::default();
    let input = String::from_utf8_lossy(body);
    let mut output = String::with_capacity(input.len());

    for event in input.split_inclusive("\n\n") {
        let mut data_lines = Vec::new();
        let mut fields = Vec::new();
        for line in event.lines() {
            let line = line.strip_suffix('\r').unwrap_or(line);
            if let Some(data) = line.strip_prefix("data:") {
                data_lines.push(data.trim_start());
            } else if !line.is_empty() {
                fields.push(line);
            }
        }
        if data_lines.is_empty() {
            output.push_str(event);
            continue;
        }

        let data = data_lines.join("\n");
        if data == "[DONE]" {
            append_event(&mut output, &fields, &data);
            continue;
        }
        let Ok(mut value) = serde_json::from_str::<Value>(&data) else {
            append_event(&mut output, &fields, &data);
            continue;
        };

        if value.get("choices").is_some() {
            normalize_openai_chunk(&mut value, &mut state);
        } else if value.get("candidates").is_some() {
            value = native_response_to_chunk(value, &mut state);
        }
        let converted = serde_json::to_string(&value).unwrap_or(data);
        append_event(&mut output, &fields, &converted);
    }

    if output.is_empty() {
        body.clone()
    } else {
        Bytes::from(output)
    }
}

fn append_event(output: &mut String, fields: &[&str], data: &str) {
    for field in fields {
        output.push_str(field);
        output.push('\n');
    }
    for line in data.split('\n') {
        output.push_str("data: ");
        output.push_str(line);
        output.push('\n');
    }
    output.push('\n');
}

fn normalize_openai_response(response: &mut Value) {
    let Some(choices) = response.get_mut("choices").and_then(Value::as_array_mut) else {
        return;
    };
    for choice in choices {
        let Some(message) = choice.get_mut("message") else {
            continue;
        };
        normalize_message(message, None);
    }
}

fn normalize_openai_embeddings(response: &mut Value) {
    let Some(data) = response.get_mut("data").and_then(Value::as_array_mut) else {
        return;
    };
    for (position, item) in data.iter_mut().enumerate() {
        if let Some(item) = item.as_object_mut()
            && !item.contains_key("index")
        {
            item.insert("index".to_owned(), json!(position));
        }
    }
}

fn normalize_openai_chunk(response: &mut Value, state: &mut StreamState) {
    let Some(choices) = response.get_mut("choices").and_then(Value::as_array_mut) else {
        return;
    };
    for (position, choice) in choices.iter_mut().enumerate() {
        let index = choice
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|index| usize::try_from(index).ok())
            .unwrap_or(position);
        let Some(delta) = choice.get_mut("delta") else {
            continue;
        };
        normalize_message(delta, Some((index, state)));
    }
}

fn normalize_message(message: &mut Value, mut stream: Option<(usize, &mut StreamState)>) {
    let Some(object) = message.as_object_mut() else {
        return;
    };
    let mut reasoning = object
        .get("reasoning_content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let mut visible = String::new();
    let mut rich_content = Vec::new();
    let mut has_rich_content = false;
    let mut normalized_content = false;
    let thought_marker = object
        .get("extra_content")
        .and_then(|value| value.get("google"))
        .and_then(|value| value.get("thought"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if let Some(content) = object.remove("content") {
        match content {
            Value::String(text) => {
                normalized_content = true;
                let (thought, answer) = split_thought_tags(
                    &text,
                    stream
                        .as_mut()
                        .map(|(index, state)| state.thought_by_choice.entry(*index).or_default()),
                );
                reasoning.push_str(&thought);
                if thought_marker {
                    reasoning.push_str(&answer);
                } else {
                    visible.push_str(&answer);
                }
            }
            Value::Array(parts) => {
                normalized_content = true;
                normalize_content_parts(
                    parts,
                    &mut visible,
                    &mut rich_content,
                    &mut has_rich_content,
                    &mut reasoning,
                    object,
                    stream
                        .as_mut()
                        .map(|(index, state)| state.thought_by_choice.entry(*index).or_default()),
                );
            }
            other => {
                object.insert("content".to_owned(), other);
            }
        }
    }

    for field in ["thinking", "thought"] {
        if let Some(text) = object.get(field).and_then(Value::as_str).map(str::to_owned) {
            object.remove(field);
            reasoning.push_str(&text);
        }
    }

    if normalized_content && has_rich_content {
        object.insert("content".to_owned(), Value::Array(rich_content));
    } else if normalized_content && !visible.is_empty() {
        object.insert("content".to_owned(), Value::String(visible));
    } else if stream.is_none()
        && (normalized_content || (!reasoning.is_empty() && !object.contains_key("content")))
    {
        object.entry("content".to_owned()).or_insert(Value::Null);
    }
    if !reasoning.is_empty() {
        object.insert("reasoning_content".to_owned(), Value::String(reasoning));
    }
}

fn normalize_content_parts(
    parts: Vec<Value>,
    visible: &mut String,
    rich_content: &mut Vec<Value>,
    has_rich_content: &mut bool,
    reasoning: &mut String,
    message: &mut Map<String, Value>,
    mut thought_state: Option<&mut bool>,
) {
    let mut tool_calls = message
        .remove("tool_calls")
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    let mut preserved = Vec::new();

    for (part_index, part) in parts.into_iter().enumerate() {
        if let Some(text) = part.as_str() {
            let (thought, answer) = split_thought_tags(text, thought_state.as_deref_mut());
            reasoning.push_str(&thought);
            visible.push_str(&answer);
            if !answer.is_empty() {
                rich_content.push(json!({"type":"text", "text":answer}));
            }
            continue;
        }
        let Some(part_object) = part.as_object() else {
            preserved.push(part);
            continue;
        };
        let kind = part_object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if matches!(kind, "thinking" | "thought" | "reasoning") {
            if let Some(text) = part_object
                .get("thinking")
                .or_else(|| part_object.get("text"))
                .and_then(Value::as_str)
            {
                reasoning.push_str(text);
            } else {
                preserved.push(part);
            }
            continue;
        }
        if kind == "text" {
            if let Some(text) = part_object.get("text").and_then(Value::as_str) {
                let (thought, answer) = split_thought_tags(text, thought_state.as_deref_mut());
                reasoning.push_str(&thought);
                visible.push_str(&answer);
                if !answer.is_empty() {
                    rich_content.push(json!({"type":"text", "text":answer}));
                }
            }
            continue;
        }
        if matches!(kind, "tool_use" | "functionCall" | "function_call")
            || part_object.contains_key("functionCall")
        {
            let function = part_object
                .get("functionCall")
                .or_else(|| part_object.get("function_call"))
                .unwrap_or(&part);
            if let Some(call) = make_tool_call(function, part_index, part_object) {
                tool_calls.push(call);
            } else {
                preserved.push(part);
            }
            continue;
        }
        if kind == "image_url" && part_object.contains_key("image_url") {
            *has_rich_content = true;
            rich_content.push(part);
            continue;
        }
        if kind == "image"
            || part_object.contains_key("inlineData")
            || part_object.contains_key("fileData")
        {
            if let Some(image) = image_part(part_object) {
                *has_rich_content = true;
                rich_content.push(image);
            } else {
                preserved.push(part);
            }
            continue;
        }
        preserved.push(part);
    }

    if !tool_calls.is_empty() {
        message.insert("tool_calls".to_owned(), Value::Array(tool_calls));
    }
    if !preserved.is_empty() {
        merge_google_extra(message, "content_parts", Value::Array(preserved));
    }
}

fn split_thought_tags(input: &str, state: Option<&mut bool>) -> (String, String) {
    let Some(state) = state else {
        let mut thought = String::new();
        let mut answer = String::new();
        let mut remaining = input;
        let mut in_thought = false;
        while !remaining.is_empty() {
            let opening = remaining
                .find("<thought>")
                .map(|index| (index, "<thought>"));
            let short_opening = remaining.find("<think>").map(|index| (index, "<think>"));
            let next_opening = match (opening, short_opening) {
                (Some(left), Some(right)) if left.0 <= right.0 => Some(left),
                (Some(_), Some(right)) => Some(right),
                (Some(value), None) | (None, Some(value)) => Some(value),
                (None, None) => None,
            };
            if let Some((index, tag)) = next_opening {
                let before = &remaining[..index];
                if in_thought {
                    thought.push_str(before);
                } else {
                    answer.push_str(before);
                }
                remaining = &remaining[index + tag.len()..];
                in_thought = true;
                continue;
            }
            let closing = remaining
                .find("</thought>")
                .map(|index| (index, "</thought>"))
                .or_else(|| remaining.find("</think>").map(|index| (index, "</think>")));
            if let Some((index, tag)) = closing {
                if in_thought {
                    thought.push_str(&remaining[..index]);
                } else {
                    answer.push_str(&remaining[..index]);
                }
                remaining = &remaining[index + tag.len()..];
                in_thought = false;
                continue;
            }
            if in_thought {
                thought.push_str(remaining);
            } else {
                answer.push_str(remaining);
            }
            break;
        }
        return (thought, answer);
    };

    let mut thought = String::new();
    let mut answer = String::new();
    let mut remaining = input;
    while !remaining.is_empty() {
        let opening = remaining
            .find("<thought>")
            .map(|index| (index, "<thought>"));
        let short_opening = remaining.find("<think>").map(|index| (index, "<think>"));
        let closing = remaining
            .find("</thought>")
            .map(|index| (index, "</thought>"))
            .or_else(|| remaining.find("</think>").map(|index| (index, "</think>")));
        let next = match (*state, opening, short_opening, closing) {
            (true, _, _, Some(close)) => Some(close),
            (true, _, _, None) => {
                thought.push_str(remaining);
                return (thought, answer);
            }
            (false, Some(open), Some(short), _) if open.0 <= short.0 => Some(open),
            (false, Some(_), Some(short), _) => Some(short),
            (false, Some(open), None, _) | (false, None, Some(open), _) => Some(open),
            (false, None, None, _) => {
                answer.push_str(remaining);
                return (thought, answer);
            }
        };
        let Some((index, tag)) = next else {
            break;
        };
        if *state {
            thought.push_str(&remaining[..index]);
        } else {
            answer.push_str(&remaining[..index]);
        }
        remaining = &remaining[index + tag.len()..];
        *state = !*state;
    }
    (thought, answer)
}

fn make_tool_call(
    function: &Value,
    part_index: usize,
    original: &Map<String, Value>,
) -> Option<Value> {
    let name = function
        .get("name")
        .or_else(|| function.pointer("/function/name"))?
        .as_str()?;
    let arguments = function
        .get("args")
        .or_else(|| function.get("input"))
        .or_else(|| function.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let arguments = match arguments {
        Value::String(value) => value,
        value => serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned()),
    };
    let id = original.get("id").and_then(Value::as_str).map_or_else(
        || {
            format!(
                "call_{}_{}",
                NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed),
                part_index
            )
        },
        str::to_owned,
    );
    let mut tool_call = json!({
        "id": id,
        "type": "function",
        "function": {"name": name, "arguments": arguments}
    });
    if let Some(extra_content) = original.get("extra_content") {
        tool_call
            .as_object_mut()?
            .insert("extra_content".to_owned(), extra_content.clone());
    }
    if let Some(signature) = original
        .get("thoughtSignature")
        .or_else(|| original.get("thought_signature"))
    {
        merge_google_extra(
            tool_call.as_object_mut()?,
            "thought_signature",
            signature.clone(),
        );
    }
    Some(tool_call)
}

fn image_part(part: &Map<String, Value>) -> Option<Value> {
    if let Some(data) = part.get("inlineData").and_then(Value::as_object) {
        let mime_type = data.get("mimeType")?.as_str()?;
        let encoded = data.get("data")?.as_str()?;
        return Some(json!({
            "type": "image_url",
            "image_url": {"url": format!("data:{mime_type};base64,{encoded}")}
        }));
    }
    let data = part.get("fileData")?.as_object()?;
    let mime_type = data.get("mimeType")?.as_str()?;
    if !mime_type.starts_with("image/") {
        return None;
    }
    let uri = data.get("fileUri")?.as_str()?;
    Some(json!({"type":"image_url", "image_url":{"url":uri}}))
}

fn native_response_to_openai(mut response: Value) -> Value {
    let Some(object) = response.as_object_mut() else {
        return response;
    };
    let candidates = object
        .remove("candidates")
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    let response_id = object
        .remove("responseId")
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("gemini-{}", NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed)));
    let model = object
        .remove("modelVersion")
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default();
    let usage_metadata = object.remove("usageMetadata");
    let usage = usage_metadata.as_ref().and_then(map_usage_metadata);
    let choices = candidates
        .into_iter()
        .enumerate()
        .map(|(position, candidate)| native_candidate_to_choice(&candidate, position))
        .collect::<Vec<_>>();
    let mut output = json!({
        "id": response_id,
        "object": "chat.completion",
        "created": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        "model": model,
        "choices": choices
    });
    if let Some(usage) = usage {
        output["usage"] = usage;
    }
    if let Some(usage_metadata) = usage_metadata {
        merge_google_extra(
            output.as_object_mut().unwrap(),
            "usageMetadata",
            usage_metadata,
        );
    }
    if !object.is_empty() {
        merge_google_extra(
            output.as_object_mut().unwrap(),
            "native_response",
            Value::Object(object.clone()),
        );
    }
    output
}

fn native_embeddings_to_openai(mut response: Value) -> Value {
    let Some(object) = response.as_object_mut() else {
        return response;
    };
    let mut data = Vec::new();
    if let Some(embeddings) = object
        .remove("embeddings")
        .and_then(|v| v.as_array().cloned())
    {
        for (index, emb) in embeddings.into_iter().enumerate() {
            if let Some(values) = emb.get("values") {
                data.push(json!({
                    "object": "embedding",
                    "embedding": values,
                    "index": index
                }));
            }
        }
    } else if let Some(embedding) = object.remove("embedding")
        && let Some(values) = embedding.get("values")
    {
        data.push(json!({
            "object": "embedding",
            "embedding": values,
            "index": 0
        }));
    }

    json!({
        "object": "list",
        "data": data,
        "model": "gemini-embedding"
    })
}

fn native_candidate_to_choice(candidate: &Value, position: usize) -> Value {
    let Some(candidate) = candidate.as_object() else {
        return json!({"index": position, "message": {"role":"assistant", "content": null}, "finish_reason": null});
    };
    let index = candidate
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(position);
    let (message, has_tool_calls) = native_candidate_message(candidate);
    let mut choice = json!({
        "index": index,
        "message": Value::Object(message),
        "finish_reason": map_finish_reason(candidate.get("finishReason"), has_tool_calls)
    });
    let candidate_extra: Map<String, Value> = candidate
        .iter()
        .filter(|(key, _)| !matches!(key.as_str(), "index" | "content" | "finishReason"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if !candidate_extra.is_empty() {
        merge_google_extra(
            choice.as_object_mut().unwrap(),
            "candidate_metadata",
            Value::Object(candidate_extra),
        );
    }
    choice
}

fn native_candidate_message(candidate: &Map<String, Value>) -> (Map<String, Value>, bool) {
    let parts = candidate
        .get("content")
        .and_then(|content| content.get("parts"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut message = Map::new();
    message.insert("role".to_owned(), Value::String("assistant".to_owned()));
    let mut visible_text = String::new();
    let mut reasoning = String::new();
    let mut tool_calls = Vec::new();
    let mut preserved = Vec::new();
    let mut content_parts = Vec::new();
    let mut has_images = false;

    for (part_index, part) in parts.iter().enumerate() {
        let Some(part_object) = part.as_object() else {
            preserved.push(part.clone());
            continue;
        };
        if let Some(text) = part_object.get("text").and_then(Value::as_str) {
            if let Some(signature) = part_object
                .get("thoughtSignature")
                .or_else(|| part_object.get("thought_signature"))
            {
                merge_google_extra(&mut message, "thought_signature", signature.clone());
            }
            if part_object
                .get("thought")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                reasoning.push_str(text);
            } else {
                visible_text.push_str(text);
                content_parts.push(json!({"type":"text", "text":text}));
            }
        } else if let Some(function) = part_object.get("functionCall") {
            if let Some(call) = make_tool_call(function, part_index, part_object) {
                tool_calls.push(call);
            } else {
                preserved.push(part.clone());
            }
        } else if let Some(image) = image_part(part_object) {
            has_images = true;
            content_parts.push(image);
        } else if let Some(executable) = part_object.get("executableCode") {
            if let Some(code) = executable.get("code").and_then(Value::as_str) {
                let language = executable
                    .get("language")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let formatted = format!("```{language}\n{code}\n```");
                visible_text.push_str(&formatted);
                content_parts.push(json!({"type":"text", "text":formatted}));
            } else {
                preserved.push(part.clone());
            }
        } else if let Some(result) = part_object.get("codeExecutionResult") {
            if let Some(output) = result.get("output").and_then(Value::as_str) {
                visible_text.push_str(output);
                content_parts.push(json!({"type":"text", "text":output}));
            } else {
                preserved.push(part.clone());
            }
        } else {
            preserved.push(part.clone());
        }
    }

    let content = if has_images {
        Value::Array(content_parts)
    } else if visible_text.is_empty() {
        Value::Null
    } else {
        Value::String(visible_text)
    };
    message.insert("content".to_owned(), content);
    if !reasoning.is_empty() {
        message.insert("reasoning_content".to_owned(), Value::String(reasoning));
    }
    let has_tool_calls = !tool_calls.is_empty();
    if has_tool_calls {
        message.insert("tool_calls".to_owned(), Value::Array(tool_calls));
    }
    if let Some(signature) = candidate
        .get("content")
        .and_then(|content| content.get("thoughtSignature"))
        .or_else(|| candidate.get("thoughtSignature"))
    {
        merge_google_extra(&mut message, "thought_signature", signature.clone());
    }
    if !preserved.is_empty() {
        merge_google_extra(&mut message, "parts", Value::Array(preserved));
    }
    (message, has_tool_calls)
}

fn native_response_to_chunk(response: Value, state: &mut StreamState) -> Value {
    let response_id = response
        .get("responseId")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let converted = native_response_to_openai(response);
    let Some(object) = converted.as_object() else {
        return converted;
    };
    let mut chunk = Map::new();
    for key in ["id", "model", "created"] {
        if let Some(value) = object.get(key) {
            chunk.insert(key.to_owned(), value.clone());
        }
    }
    let response_id = state.native_response_id.get_or_insert_with(|| {
        response_id
            .unwrap_or_else(|| format!("gemini-{}", NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed)))
    });
    chunk.insert("id".to_owned(), Value::String(response_id.clone()));
    chunk.insert(
        "object".to_owned(),
        Value::String("chat.completion.chunk".to_owned()),
    );
    let choices = object
        .get("choices")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(choice_position, choice)| {
            let mut chunk_choice = choice.clone();
            if let Some(choice_object) = chunk_choice.as_object_mut() {
                let choice_index = choice_object
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|index| usize::try_from(index).ok())
                    .unwrap_or(choice_position);
                if let Some(message) = choice_object.remove("message") {
                    choice_object.insert("delta".to_owned(), message);
                }
                if let Some(tool_calls) = choice_object
                    .get_mut("delta")
                    .and_then(|delta| delta.get_mut("tool_calls"))
                    .and_then(Value::as_array_mut)
                {
                    for (call_position, tool_call) in tool_calls.iter_mut().enumerate() {
                        let id = state
                            .native_call_ids
                            .entry((choice_index, call_position))
                            .or_insert_with(|| {
                                format!("call_{}", NEXT_CALL_ID.fetch_add(1, Ordering::Relaxed))
                            })
                            .clone();
                        if let Some(tool_call) = tool_call.as_object_mut() {
                            tool_call.insert("id".to_owned(), Value::String(id));
                            tool_call.insert("index".to_owned(), json!(call_position));
                        }
                    }
                }
            }
            chunk_choice
        })
        .collect::<Vec<_>>();
    chunk.insert("choices".to_owned(), Value::Array(choices));
    if let Some(usage) = object.get("usage") {
        chunk.insert("usage".to_owned(), usage.clone());
    }
    Value::Object(chunk)
}

fn map_finish_reason(reason: Option<&Value>, has_tool_calls: bool) -> Value {
    if has_tool_calls {
        return Value::String("tool_calls".to_owned());
    }
    match reason.and_then(Value::as_str) {
        Some("STOP") => json!("stop"),
        Some("MAX_TOKENS") => json!("length"),
        Some("SAFETY" | "RECITATION" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "SPII") => {
            json!("content_filter")
        }
        Some("MALFORMED_FUNCTION_CALL") => json!("tool_calls"),
        Some(_) | None => Value::Null,
    }
}

fn map_usage_metadata(value: &Value) -> Option<Value> {
    let usage = value.as_object()?;
    let mut mapped = Map::new();
    for (source, destination) in [
        ("promptTokenCount", "prompt_tokens"),
        ("candidatesTokenCount", "completion_tokens"),
        ("totalTokenCount", "total_tokens"),
    ] {
        if let Some(tokens) = usage.get(source) {
            mapped.insert(destination.to_owned(), tokens.clone());
        }
    }
    let mut completion_details = Map::new();
    if let Some(tokens) = usage.get("thoughtsTokenCount") {
        completion_details.insert("reasoning_tokens".to_owned(), tokens.clone());
    }
    if !completion_details.is_empty() {
        mapped.insert(
            "completion_tokens_details".to_owned(),
            Value::Object(completion_details),
        );
    }
    let mut prompt_details = Map::new();
    if let Some(tokens) = usage.get("cachedContentTokenCount") {
        prompt_details.insert("cached_tokens".to_owned(), tokens.clone());
    }
    if !prompt_details.is_empty() {
        mapped.insert(
            "prompt_tokens_details".to_owned(),
            Value::Object(prompt_details),
        );
    }
    Some(Value::Object(mapped))
}

fn merge_google_extra(target: &mut Map<String, Value>, key: &str, value: Value) {
    let extra = target
        .entry("extra_content".to_owned())
        .or_insert_with(|| json!({}));
    let Some(extra) = extra.as_object_mut() else {
        return;
    };
    let google = extra
        .entry("google".to_owned())
        .or_insert_with(|| json!({}));
    if let Some(google) = google.as_object_mut() {
        google.insert(key.to_owned(), value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(bytes: &Bytes) -> Value {
        serde_json::from_slice(bytes).unwrap()
    }

    #[test]
    fn normalizes_embeddings_missing_index_and_converts_native_embeddings() {
        let input_without_index = Bytes::from(
            r#"{"object":"list","data":[{"object":"embedding","embedding":[0.1,0.2]}]}"#,
        );
        let converted = value(&convert_buffered(&input_without_index));
        assert_eq!(converted.pointer("/data/0/index"), Some(&json!(0)));

        let input_native_gemini = Bytes::from(r#"{"embedding":{"values":[0.1,0.2]}}"#);
        let converted_native = value(&convert_buffered(&input_native_gemini));
        assert_eq!(converted_native.pointer("/object"), Some(&json!("list")));
        assert_eq!(converted_native.pointer("/data/0/index"), Some(&json!(0)));
        assert_eq!(
            converted_native.pointer("/data/0/embedding"),
            Some(&json!([0.1, 0.2]))
        );
    }

    #[test]
    fn splits_buffered_thought_tags_without_losing_answer_or_signature() {
        let input = Bytes::from(
            r#"{"choices":[{"message":{"content":"<thought>considering</thought>answer","extra_content":{"google":{"thought_signature":"opaque"}}}}]}"#,
        );
        let converted = value(&convert_buffered(&input));
        assert_eq!(
            converted.pointer("/choices/0/message/reasoning_content"),
            Some(&json!("considering"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content"),
            Some(&json!("answer"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/extra_content/google/thought_signature"),
            Some(&json!("opaque"))
        );
    }

    #[test]
    fn converts_structured_openai_thought_tool_and_image_parts() {
        let input = Bytes::from(
            r#"{"choices":[{"message":{"role":"assistant","content":[{"type":"thinking","thinking":"reasoning"},{"type":"text","text":"answer"},{"type":"tool_use","id":"call-1","name":"lookup","input":{"q":"x"},"extra_content":{"google":{"thought_signature":"opaque"}}},{"type":"image_url","image_url":{"url":"https://example.test/image.png"}},{"type":"custom","payload":{"value":1}}]}}]}"#,
        );
        let converted = value(&convert_buffered(&input));
        assert_eq!(
            converted.pointer("/choices/0/message/reasoning_content"),
            Some(&json!("reasoning"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content/0/text"),
            Some(&json!("answer"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content/1/image_url/url"),
            Some(&json!("https://example.test/image.png"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/tool_calls/0/function/arguments"),
            Some(&json!(r#"{"q":"x"}"#))
        );
        assert_eq!(
            converted
                .pointer("/choices/0/message/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("opaque"))
        );
        assert_eq!(
            converted
                .pointer("/choices/0/message/extra_content/google/content_parts/0/payload/value"),
            Some(&json!(1))
        );
    }

    #[test]
    fn converts_native_thought_function_calls_usage_and_unknown_parts() {
        let input = Bytes::from(
            r#"{"responseId":"resp-1","modelVersion":"gemini-test","candidates":[{"index":0,"content":{"parts":[{"text":"reason","thought":true},{"text":"answer"},{"inlineData":{"mimeType":"image/png","data":"aW1n"}},{"functionCall":{"name":"lookup","args":{"q":"x"}},"thoughtSignature":"sig"},{"executableCode":{"language":"PYTHON","code":"print(1)"}},{"codeExecutionResult":{"output":"1"}},{"customBlock":{"opaque":true}}]},"finishReason":"STOP","safetyRatings":[{"category":"x"}]}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":3,"totalTokenCount":5,"thoughtsTokenCount":1},"promptFeedback":{"blockReason":"NONE"}}"#,
        );
        let converted = value(&convert_buffered(&input));
        assert_eq!(converted["object"], "chat.completion");
        assert_eq!(
            converted.pointer("/choices/0/message/reasoning_content"),
            Some(&json!("reason"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content/0/text"),
            Some(&json!("answer"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content/1/image_url/url"),
            Some(&json!("data:image/png;base64,aW1n"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content/2/text"),
            Some(&json!("```PYTHON\nprint(1)\n```"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/content/3/text"),
            Some(&json!("1"))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/tool_calls/0/function/arguments"),
            Some(&json!(r#"{"q":"x"}"#))
        );
        assert_eq!(
            converted
                .pointer("/choices/0/message/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("sig"))
        );
        assert_eq!(
            converted.pointer("/choices/0/finish_reason"),
            Some(&json!("tool_calls"))
        );
        assert_eq!(
            converted.pointer("/usage/completion_tokens_details/reasoning_tokens"),
            Some(&json!(1))
        );
        assert_eq!(
            converted.pointer("/choices/0/message/extra_content/google/parts/0/customBlock/opaque"),
            Some(&json!(true))
        );
        assert_eq!(
            converted.pointer("/extra_content/google/native_response/promptFeedback/blockReason"),
            Some(&json!("NONE"))
        );
    }

    #[test]
    fn converts_stream_thought_marker_and_preserves_other_delta_fields() {
        let input = Bytes::from(
            "event: message\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"private\",\"extra_content\":{\"google\":{\"thought\":true}}}}]}\n\ndata: [DONE]\n\n",
        );
        let converted = String::from_utf8(convert_sse(&input).to_vec()).unwrap();
        let data = converted
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        let chunk: Value = serde_json::from_str(data).unwrap();
        assert_eq!(
            chunk.pointer("/choices/0/delta/reasoning_content"),
            Some(&json!("private"))
        );
        assert_eq!(chunk.pointer("/choices/0/delta/content"), None);
        assert_eq!(
            chunk.pointer("/choices/0/delta/extra_content/google/thought"),
            Some(&json!(true))
        );
        assert!(converted.ends_with("data: [DONE]\n\n"));
    }

    #[tokio::test]
    async fn converts_native_sse_candidates_with_stable_tool_call_identity() {
        let input = Bytes::from(
            "data: {\"responseId\":\"native-stream\",\"modelVersion\":\"gemini-test\",\"candidates\":[{\"index\":0,\"content\":{\"parts\":[{\"text\":\"considering\",\"thought\":true},{\"text\":\"answer\"},{\"functionCall\":{\"name\":\"lookup\",\"args\":{\"q\":\"x\"}},\"thoughtSignature\":\"stream-signature\"}]},\"finishReason\":\"STOP\"}]}\n\ndata: {\"responseId\":\"native-stream\",\"modelVersion\":\"gemini-test\",\"candidates\":[{\"index\":0,\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"lookup\",\"args\":{\"q\":\"x\"}},\"thoughtSignature\":\"stream-signature\"}]}}]}\n\ndata: [DONE]\n\n",
        );
        let converted = String::from_utf8(convert_sse(&input).to_vec()).unwrap();
        let chunks = converted
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter(|data| *data != "[DONE]")
            .map(|data| serde_json::from_str::<Value>(data).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0]["id"], "native-stream");
        assert_eq!(chunks[1]["id"], "native-stream");
        assert_eq!(
            chunks[0].pointer("/choices/0/delta/reasoning_content"),
            Some(&json!("considering"))
        );
        assert_eq!(
            chunks[0].pointer("/choices/0/delta/content"),
            Some(&json!("answer"))
        );
        assert_eq!(
            chunks[0]
                .pointer("/choices/0/delta/tool_calls/0/extra_content/google/thought_signature"),
            Some(&json!("stream-signature"))
        );
        assert_eq!(
            chunks[0].pointer("/choices/0/delta/tool_calls/0/id"),
            chunks[1].pointer("/choices/0/delta/tool_calls/0/id")
        );

        let cache = crate::thought_signatures::ThoughtSignatures::load(None).await;
        cache
            .capture_sse_response(&Bytes::from(converted), "session")
            .await;
        let tool_call_id = chunks[0]["choices"][0]["delta"]["tool_calls"][0]["id"]
            .as_str()
            .unwrap();
        assert_eq!(
            cache.get("session", tool_call_id).await.as_deref(),
            Some("stream-signature")
        );
    }
}

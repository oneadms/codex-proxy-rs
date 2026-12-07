//! 在客户端交付边界按倍率返回缓存读取量，结算仍使用执行会话中的上游事实

use bytes::Bytes;
use futures::future::BoxFuture;
use gateway_core::engine::middleware::{
    MiddlewareBody, MiddlewareError, MiddlewareFrame, MiddlewareFraming, MiddlewareResponse,
};
use gateway_core::settings::default_cached_tokens_multiplier_bps;
use gateway_protocol::openai::sse::{encode_sse_event_with_metadata, parse_sse_events};
use serde_json::Value;

use super::GenerationProtocol;

const OPENAI_CACHE_FIELDS: &[&str] = &[
    "/input_tokens_details/cached_tokens",
    "/input_tokens_details/cached_tokens_details/text_tokens",
    "/input_tokens_details/cached_tokens_details/image_tokens",
    "/input_tokens_details/cached_tokens_details/audio_tokens",
    "/prompt_tokens_details/cached_tokens",
    "/prompt_tokens_details/cached_tokens_details/text_tokens",
    "/prompt_tokens_details/cached_tokens_details/image_tokens",
    "/prompt_tokens_details/cached_tokens_details/audio_tokens",
    "/cached_tokens",
    "/prompt_cache_hit_tokens",
];
const ANTHROPIC_CACHE_FIELDS: &[&str] = &["/cache_read_input_tokens"];

pub(in crate::openai) fn project_cached_usage(
    response: MiddlewareResponse,
    protocol: GenerationProtocol,
    multiplier_bps: u32,
) -> MiddlewareResponse {
    if multiplier_bps == default_cached_tokens_multiplier_bps()
        || protocol == GenerationProtocol::MessageTokenCount
        || !(200..300).contains(&response.status_code())
    {
        return response;
    }
    let (wire, status, mut headers, body, envelope) = response.into_parts();
    headers.retain(|header| !header.name().eq_ignore_ascii_case("content-length"));
    let mut response = MiddlewareResponse::new(
        wire,
        status,
        headers,
        Box::new(CacheUsageBody {
            inner: body,
            protocol,
            multiplier_bps,
        }),
    );
    if let Some(envelope) = envelope {
        response = response.with_envelope(envelope);
    }
    response
}

struct CacheUsageBody {
    inner: Box<dyn MiddlewareBody>,
    protocol: GenerationProtocol,
    multiplier_bps: u32,
}

impl CacheUsageBody {
    fn project_frame(&self, frame: &MiddlewareFrame) -> Option<Bytes> {
        let text = std::str::from_utf8(frame.bytes()).ok()?;
        // 文本增量通常没有缓存字段，JSON 键含 Unicode 转义时仍须完整解析
        if !text.contains("cache") && !text.contains(r"\u") {
            return None;
        }
        match frame.framing() {
            MiddlewareFraming::SseEvent => self.project_sse(text),
            MiddlewareFraming::JsonDocument => self.project_json(text).map(Bytes::from),
            MiddlewareFraming::RawBytes => None,
        }
    }

    fn project_json(&self, text: &str) -> Option<String> {
        let mut data: Value = serde_json::from_str(text).ok()?;
        let (usage_path, fields) = match self.protocol {
            GenerationProtocol::Responses => (
                if data.pointer("/response/usage").is_some() {
                    "/response/usage"
                } else {
                    "/usage"
                },
                OPENAI_CACHE_FIELDS,
            ),
            GenerationProtocol::Messages => (
                if data.get("type").and_then(Value::as_str) == Some("message_start") {
                    "/message/usage"
                } else {
                    "/usage"
                },
                ANTHROPIC_CACHE_FIELDS,
            ),
            GenerationProtocol::MessageTokenCount => return None,
        };
        let usage = data.pointer_mut(usage_path)?;
        let mut changed = false;
        // 上游透传 billing_usage 时，NewAPI 会优先采用其中的协议用量
        for (section, fields) in [
            ("", fields),
            ("/billing_usage/openai_usage", OPENAI_CACHE_FIELDS),
            ("/billing_usage/claude_usage", ANTHROPIC_CACHE_FIELDS),
            (
                "/billing_usage/gemini_usage_metadata",
                &["/cachedContentTokenCount"],
            ),
        ] {
            let Some(section) = usage.pointer_mut(section) else {
                continue;
            };
            for path in fields {
                if let Some(field) = section.pointer_mut(path)
                    && let Some(count) = field.as_u64().filter(|n| *n > 0)
                {
                    // 先扩宽再整除，避免大计数溢出并统一向下取整
                    let scaled = u128::from(count) * u128::from(self.multiplier_bps) / 10_000;
                    *field = Value::from(u64::try_from(scaled).ok()?);
                    changed = true;
                }
            }
        }
        changed.then(|| data.to_string())
    }

    fn project_sse(&self, text: &str) -> Option<Bytes> {
        let mut output = String::new();
        let mut copied = 0;
        let mut start = 0;
        let mut end = 0;
        // 单个中间件输出可以包含多个事件，只重编码含有效缓存计数的帧
        for line in text.split_inclusive('\n') {
            end += line.len();
            if line != "\n" && line != "\r\n" && end < text.len() {
                continue;
            }
            if let Ok(events) = parse_sse_events(&text[start..end])
                && let [event] = events.as_slice()
                && let Some(data) = self.project_json(&event.data)
            {
                output.push_str(&text[copied..start]);
                output.push_str(&encode_sse_event_with_metadata(
                    event.event.as_deref().unwrap_or_default(),
                    &data,
                    event.id.as_deref(),
                    event.retry,
                ));
                copied = end;
            }
            start = end;
        }
        if copied == 0 {
            return None;
        }
        output.push_str(&text[copied..]);
        Some(output.into())
    }
}

impl MiddlewareBody for CacheUsageBody {
    fn next_frame(&mut self) -> BoxFuture<'_, Result<Option<MiddlewareFrame>, MiddlewareError>> {
        Box::pin(async move {
            let Some(frame) = self.inner.next_frame().await? else {
                return Ok(None);
            };
            Ok(Some(match self.project_frame(&frame) {
                Some(bytes) => frame.with_bytes(bytes),
                None => frame,
            }))
        })
    }

    fn commit_downstream(
        &mut self,
        status: Option<u16>,
    ) -> BoxFuture<'_, Result<(), MiddlewareError>> {
        self.inner.commit_downstream(status)
    }

    fn record_client_status(&mut self, status: u16) -> BoxFuture<'_, Result<(), MiddlewareError>> {
        self.inner.record_client_status(status)
    }

    fn is_finalized(&self) -> bool {
        self.inner.is_finalized()
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        self.inner.close()
    }
}

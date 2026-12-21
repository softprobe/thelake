//! Shared OTLP `AnyValue` → stored-string encoding for attribute maps.
//!
//! Uses a bijective, collision-free reversible escaping scheme on the ASCII Record Separator
//! (`U+001E`) so internal `HashMap<String, String>` attribute maps can faithfully distinguish
//! structured OTLP `ArrayValue` / `KvlistValue` payloads from ANY native UTF-8 `StringValue`
//! (including literals starting with `"sp.json:"`, `"sp-json:"`, or even `"\u{001e}"` itself!).
//!
//! Encoding rules (decoded **exactly once** at the storage/projection boundary):
//! - Native `StringValue(s)`:
//!   - If `s` starts with `'\u{001e}'` → `"\u{001e}s:{s}"`
//!   - Otherwise → `s` verbatim (zero allocation overhead for ordinary strings)
//! - OTLP `ArrayValue` / `KvlistValue` → `"\u{001e}j:{compact_json}"`
//! - Scalars (`Int`, `Double`, `Bool`, `Bytes`) → stable plain string forms (never start with `'\u{001e}'`)
//!
//! Nested children that cannot be encoded are stored as JSON `null` (never
//! silently omitted from arrays/objects).

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use serde_json::{Map as JsonMap, Number, Value as JsonValue};
use std::collections::HashMap;

/// Sentinel byte (`ASCII Record Separator`, `0x1E`) reserved for reversible internal tagging.
const STRUCTURED_SENTINEL: char = '\u{001e}';

/// Internal tag for structured OTLP `ArrayValue` / `KvlistValue` compact JSON.
pub const NESTED_JSON_PREFIX: &str = "\u{001e}j:";

/// Internal escape tag for native OTLP `StringValue` literals that begin with `'\u{001e}'`.
pub const ESCAPED_STRING_PREFIX: &str = "\u{001e}s:";

/// Typed result of decoding a stored attribute map value **once**.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodedStoredAttr<'a> {
    /// Genuine opaque string (already unescaped once if it originally began with `'\u{001e}'`).
    String(&'a str),
    /// Structured JSON produced from an OTLP `ArrayValue` or `KvlistValue`.
    StructuredJson(&'a str),
}

impl<'a> DecodedStoredAttr<'a> {
    /// Return the underlying text representation (unescaped string or compact JSON text).
    pub const fn as_str(self) -> &'a str {
        match self {
            Self::String(s) | Self::StructuredJson(s) => s,
        }
    }
}

/// Encode a native UTF-8 string into the reversible stored-attribute representation.
pub fn encode_native_stored_string(s: &str) -> String {
    if s.starts_with(STRUCTURED_SENTINEL) {
        format!("{ESCAPED_STRING_PREFIX}{s}")
    } else {
        s.to_owned()
    }
}

/// Decode a stored attribute value **once**, distinguishing genuine native strings from
/// structured OTLP `ArrayValue`/`KvlistValue` JSON with zero collisions.
pub fn decode_stored_attr(value: &str) -> DecodedStoredAttr<'_> {
    if let Some(orig) = value.strip_prefix(ESCAPED_STRING_PREFIX) {
        DecodedStoredAttr::String(orig)
    } else if let Some(json) = value.strip_prefix(NESTED_JSON_PREFIX) {
        DecodedStoredAttr::StructuredJson(json)
    } else {
        DecodedStoredAttr::String(value)
    }
}

/// Decode a stored attribute value to its plain text form (unescaping `ESCAPED_STRING_PREFIX`
/// or stripping `NESTED_JSON_PREFIX` once).
pub fn decode_stored_text(value: &str) -> &str {
    decode_stored_attr(value).as_str()
}

/// Encode an OTLP AnyValue for `HashMap<String, String>` attribute maps.
pub fn any_value_to_stored_string(value: &AnyValue) -> Option<String> {
    match value.value.as_ref()? {
        any_value::Value::StringValue(s) => Some(encode_native_stored_string(s)),
        any_value::Value::IntValue(i) => Some(i.to_string()),
        any_value::Value::DoubleValue(d) => Some(d.to_string()),
        any_value::Value::BoolValue(b) => Some(b.to_string()),
        any_value::Value::BytesValue(bytes) => Some(BASE64.encode(bytes)),
        any_value::Value::ArrayValue(_) | any_value::Value::KvlistValue(_) => {
            let json = any_value_to_json(value)?;
            Some(format!("{NESTED_JSON_PREFIX}{json}"))
        }
    }
}

/// Convert OTLP AnyValue to JSON (used for nested fidelity and exemplars).
pub fn any_value_to_json(value: &AnyValue) -> Option<JsonValue> {
    match value.value.as_ref()? {
        any_value::Value::StringValue(s) => Some(JsonValue::String(s.clone())),
        any_value::Value::BoolValue(b) => Some(JsonValue::Bool(*b)),
        any_value::Value::IntValue(i) => Some(JsonValue::Number(Number::from(*i))),
        any_value::Value::DoubleValue(d) => match Number::from_f64(*d) {
            Some(n) => Some(JsonValue::Number(n)),
            // Preserve non-finite doubles as strings rather than dropping them.
            None => Some(JsonValue::String(d.to_string())),
        },
        any_value::Value::BytesValue(bytes) => Some(JsonValue::String(BASE64.encode(bytes))),
        any_value::Value::ArrayValue(arr) => {
            let items: Vec<JsonValue> = arr
                .values
                .iter()
                .map(|v| any_value_to_json(v).unwrap_or(JsonValue::Null))
                .collect();
            Some(JsonValue::Array(items))
        }
        any_value::Value::KvlistValue(kvlist) => {
            let mut obj = JsonMap::new();
            for kv in &kvlist.values {
                if kv.key.is_empty() {
                    continue;
                }
                let v = kv
                    .value
                    .as_ref()
                    .and_then(any_value_to_json)
                    .unwrap_or(JsonValue::Null);
                obj.insert(kv.key.clone(), v);
            }
            Some(JsonValue::Object(obj))
        }
    }
}

/// Convert a list of OTLP key/values into the canonical attribute map.
pub fn key_values_to_map(attrs: &[KeyValue]) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for attr in attrs {
        if attr.key.is_empty() {
            continue;
        }
        if let Some(value) = attr.value.as_ref().and_then(any_value_to_stored_string) {
            out.insert(attr.key.clone(), value);
        }
    }
    out
}

/// Return the inner compact JSON slice ONLY when `value` is a tagged structured OTLP value
/// (returns `None` for ALL native strings, including strings starting with `'\u{001e}'`).
pub fn strip_nested_json_prefix(value: &str) -> Option<&str> {
    match decode_stored_attr(value) {
        DecodedStoredAttr::StructuredJson(json) => Some(json),
        DecodedStoredAttr::String(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};

    fn av(v: any_value::Value) -> AnyValue {
        AnyValue { value: Some(v) }
    }

    #[test]
    fn scalars_use_stable_string_forms() {
        assert_eq!(
            any_value_to_stored_string(&av(any_value::Value::StringValue("x".into()))).as_deref(),
            Some("x")
        );
        assert_eq!(
            any_value_to_stored_string(&av(any_value::Value::IntValue(42))).as_deref(),
            Some("42")
        );
        assert_eq!(
            any_value_to_stored_string(&av(any_value::Value::BoolValue(true))).as_deref(),
            Some("true")
        );
        assert_eq!(
            any_value_to_stored_string(&av(any_value::Value::DoubleValue(1.5))).as_deref(),
            Some("1.5")
        );
    }

    #[test]
    fn arrays_and_kvlists_are_tagged_compact_json() {
        let arr = av(any_value::Value::ArrayValue(ArrayValue {
            values: vec![
                av(any_value::Value::StringValue("a".into())),
                av(any_value::Value::IntValue(1)),
            ],
        }));
        let s = any_value_to_stored_string(&arr).unwrap();
        assert!(s.starts_with(NESTED_JSON_PREFIX));
        let parsed: JsonValue =
            serde_json::from_str(strip_nested_json_prefix(&s).unwrap()).unwrap();
        assert_eq!(parsed, serde_json::json!(["a", 1]));

        let map = av(any_value::Value::KvlistValue(KeyValueList {
            values: vec![KeyValue {
                key: "k".into(),
                value: Some(av(any_value::Value::BoolValue(false))),
            }],
        }));
        let s = any_value_to_stored_string(&map).unwrap();
        let parsed: JsonValue =
            serde_json::from_str(strip_nested_json_prefix(&s).unwrap()).unwrap();
        assert_eq!(parsed, serde_json::json!({"k": false}));
    }

    #[test]
    fn native_strings_including_sentinel_prefixes_never_collide_with_structured_values() {
        for literal in [
            r#"{"a":1}"#,
            "sp.json:hello",
            "sp-json:hello",
            r#"sp.json:["x"]"#,
            "  hello  ",
            "SGVsbG8=",
            "",
            "\u{001e}",
            "\u{001e}sp.structured:hello",
            "\u{001e}sp.structured:[1,2]",
            "\u{001e}j:[1,2]",
            "\u{001e}j:{\"k\":true}",
            "\u{001e}s:nested",
            "\u{001e}s:\u{001e}j:[1,2]",
        ] {
            let stored =
                any_value_to_stored_string(&av(any_value::Value::StringValue(literal.into())))
                    .unwrap();
            assert_eq!(
                decode_stored_attr(&stored),
                DecodedStoredAttr::String(literal),
                "native string {literal:?} must round-trip as opaque String without collision"
            );
            assert!(
                strip_nested_json_prefix(&stored).is_none(),
                "native string {literal:?} must never be misclassified as StructuredJson"
            );
        }
    }

    #[test]
    fn nested_empty_any_value_becomes_null_not_omitted() {
        let arr = av(any_value::Value::ArrayValue(ArrayValue {
            values: vec![AnyValue { value: None }, av(any_value::Value::IntValue(1))],
        }));
        let json = any_value_to_json(&arr).unwrap();
        assert_eq!(json, serde_json::json!([null, 1]));
    }

    #[test]
    fn bytes_are_base64() {
        let s =
            any_value_to_stored_string(&av(any_value::Value::BytesValue(vec![0, 1, 2]))).unwrap();
        assert_eq!(s, BASE64.encode([0, 1, 2]));
    }

    #[test]
    fn key_values_to_map_preserves_nested() {
        let attrs = vec![KeyValue {
            key: "tags".into(),
            value: Some(av(any_value::Value::ArrayValue(ArrayValue {
                values: vec![av(any_value::Value::StringValue("x".into()))],
            }))),
        }];
        let map = key_values_to_map(&attrs);
        assert_eq!(
            map.get("tags").map(String::as_str),
            Some(format!("{NESTED_JSON_PREFIX}[\"x\"]").as_str())
        );
    }
}

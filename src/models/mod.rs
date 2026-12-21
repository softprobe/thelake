pub mod any_value;
pub mod attr_keys;
pub mod codex;
pub mod event_time;
pub mod log;
pub mod score;
pub mod score_config;
/// Domain models - single source of truth for data structures
/// These models are used across all layers: ingestion, buffering, storage, and querying
pub mod span;

pub use any_value::{
    any_value_to_json, any_value_to_stored_string, decode_stored_attr, decode_stored_text,
    encode_native_stored_string, key_values_to_map, strip_nested_json_prefix, DecodedStoredAttr,
    ESCAPED_STRING_PREFIX, NESTED_JSON_PREFIX,
};
pub use event_time::{from_ns, partition_day_from_event_time, to_ns};
pub use log::Log;
pub use score::{Score, ScoreDataType, ScoreSource};
pub use score_config::ScoreConfig;
pub use span::{canonical_tempo_kind_value, canonical_tempo_status_value, Span, SpanEvent};

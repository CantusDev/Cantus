use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Lyrics {
    pub source_name: String,
    pub provider: Option<String>,
    pub text: Option<String>,
    #[serde(default)]
    pub lines: Vec<LyricsLine>,
    #[serde(default)]
    pub plugin: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LyricsLine {
    pub timestamp: u64,
    pub duration: Option<u64>,
    pub line: String,
    #[serde(default)]
    pub plugin: Map<String, Value>,
}

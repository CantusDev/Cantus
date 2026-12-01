use crate::filters::Filters;
use crate::omissible::Omissible;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Player {
    pub guild_id: String,
    pub track: Option<Track>,
    pub volume: i32,
    pub paused: bool,
    pub state: PlayerState,
    pub voice: VoiceState,
    pub filters: Filters,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Track {
    pub encoded: String,
    pub info: TrackInfo,
    #[serde(default)]
    pub plugin_info: Map<String, Value>,
    #[serde(default)]
    pub user_data: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackInfo {
    pub identifier: String,
    pub is_seekable: bool,
    pub author: String,
    pub length: i64,
    pub is_stream: bool,
    pub position: i64,
    pub title: String,
    pub uri: Option<String>,
    pub source_name: String,
    pub artwork_url: Option<String>,
    pub isrc: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoiceState {
    pub token: String,
    pub endpoint: String,
    pub session_id: String,
    #[serde(default)]
    pub channel_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerState {
    pub time: i64,
    pub position: i64,
    pub connected: bool,
    pub ping: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerUpdateTrack {
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub encoded: Omissible<Option<String>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub identifier: Omissible<String>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub user_data: Omissible<Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerUpdate {
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub encoded_track: Omissible<Option<String>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub identifier: Omissible<String>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub track: Omissible<PlayerUpdateTrack>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub position: Omissible<i64>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub end_time: Omissible<Option<i64>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub volume: Omissible<i32>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub paused: Omissible<bool>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub filters: Omissible<Filters>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub voice: Omissible<VoiceState>,
}

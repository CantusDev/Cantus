use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone)]
pub enum VoiceEvent {
    Ready {
        session_id: String,
        guild_id: String,
    },
    WebSocketClosed {
        session_id: String,
        guild_id: String,
        code: u16,
        reason: String,
        by_remote: bool,
    },
}

#[derive(Debug, Deserialize)]
pub(crate) struct GatewayPayload {
    pub op: u8,
    pub d: Value,
    #[serde(default)]
    pub seq: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ReadyData {
    pub ssrc: u32,
    pub ip: String,
    pub port: u16,
    pub modes: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct HelloData {
    pub heartbeat_interval: u64,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SessionDescriptionData {
    pub secret_key: Vec<u8>,
    #[serde(default)]
    pub dave_protocol_version: Option<u16>,
}

#[derive(Debug, Serialize)]
pub(crate) struct IdentifyData<'a> {
    pub server_id: &'a str,
    pub user_id: &'a str,
    pub session_id: &'a str,
    pub token: &'a str,
    pub max_dave_protocol_version: u16,
}

#[derive(Debug, Serialize)]
pub(crate) struct ResumeData<'a> {
    pub server_id: &'a str,
    pub session_id: &'a str,
    pub token: &'a str,
    pub seq_ack: i64,
}

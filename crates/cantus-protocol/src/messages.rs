use crate::load_result::Exception;
use crate::lyrics::{Lyrics, LyricsLine};
use crate::player::{PlayerState, Track};
use crate::stats::Stats;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op")]
pub enum Message {
    #[serde(rename = "ready", rename_all = "camelCase")]
    Ready { resumed: bool, session_id: String },
    #[serde(rename = "playerUpdate", rename_all = "camelCase")]
    PlayerUpdate {
        state: PlayerState,
        guild_id: String,
    },
    #[serde(rename = "stats", rename_all = "camelCase")]
    Stats(Stats),
    #[serde(rename = "event")]
    Event(Box<EmittedEvent>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum EmittedEvent {
    #[serde(rename = "TrackStartEvent", rename_all = "camelCase")]
    TrackStart { guild_id: String, track: Track },
    #[serde(rename = "TrackEndEvent", rename_all = "camelCase")]
    TrackEnd {
        guild_id: String,
        track: Track,
        reason: AudioTrackEndReason,
    },
    #[serde(rename = "TrackExceptionEvent", rename_all = "camelCase")]
    TrackException {
        guild_id: String,
        track: Track,
        exception: Exception,
    },
    #[serde(rename = "TrackStuckEvent", rename_all = "camelCase")]
    TrackStuck {
        guild_id: String,
        track: Track,
        threshold_ms: u64,
    },
    #[serde(rename = "WebSocketClosedEvent", rename_all = "camelCase")]
    WebSocketClosed {
        guild_id: String,
        code: u16,
        reason: String,
        by_remote: bool,
    },
    #[serde(rename = "LyricsFoundEvent", rename_all = "camelCase")]
    LyricsFound { guild_id: String, lyrics: Lyrics },
    #[serde(rename = "LyricsNotFoundEvent", rename_all = "camelCase")]
    LyricsNotFound { guild_id: String },
    #[serde(rename = "LyricsLineEvent", rename_all = "camelCase")]
    LyricsLine {
        guild_id: String,
        line_index: usize,
        line: LyricsLine,
        skipped: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AudioTrackEndReason {
    Finished,
    LoadFailed,
    Stopped,
    Replaced,
    Cleanup,
}

impl AudioTrackEndReason {
    #[must_use]
    pub const fn may_start_next(self) -> bool {
        matches!(self, Self::Finished | Self::LoadFailed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(timestamp: u64, text: &str) -> LyricsLine {
        LyricsLine {
            timestamp,
            duration: None,
            line: text.to_string(),
            plugin: serde_json::Map::new(),
        }
    }

    #[test]
    fn lyrics_events_use_lavalyrics_wire_format() {
        let found = serde_json::to_value(Message::Event(Box::new(EmittedEvent::LyricsFound {
            guild_id: "1".to_string(),
            lyrics: Lyrics {
                source_name: "lrclib".to_string(),
                provider: Some("LRCLIB".to_string()),
                text: None,
                lines: vec![line(0, "hello")],
                plugin: serde_json::Map::new(),
            },
        })))
        .unwrap();
        assert_eq!(found["op"], "event");
        assert_eq!(found["type"], "LyricsFoundEvent");
        assert_eq!(found["guildId"], "1");
        assert_eq!(found["lyrics"]["provider"], "LRCLIB");
        assert_eq!(found["lyrics"]["lines"][0]["line"], "hello");

        let line_event = serde_json::to_value(Message::Event(Box::new(EmittedEvent::LyricsLine {
            guild_id: "1".to_string(),
            line_index: 2,
            line: line(1500, "hello"),
            skipped: true,
        })))
        .unwrap();
        assert_eq!(line_event["type"], "LyricsLineEvent");
        assert_eq!(line_event["lineIndex"], 2);
        assert_eq!(line_event["skipped"], true);
        assert_eq!(line_event["line"]["timestamp"], 1500);

        let not_found =
            serde_json::to_value(Message::Event(Box::new(EmittedEvent::LyricsNotFound {
                guild_id: "1".to_string(),
            })))
            .unwrap();
        assert_eq!(not_found["type"], "LyricsNotFoundEvent");
        assert_eq!(not_found["guildId"], "1");
    }
}

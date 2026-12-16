use crate::state::{AppState, LyricsSubscription};
use cantus_audio::SharedAudioPlayer;
use cantus_protocol::{DecodedTrackData, EmittedEvent, Lyrics, LyricsLine};
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

const LINE_TICK: Duration = Duration::from_millis(100);

fn key(session_id: &str, guild_id: &str) -> (String, String) {
    (session_id.to_string(), guild_id.to_string())
}

fn player_audio(state: &AppState, session_id: &str, guild_id: &str) -> Option<SharedAudioPlayer> {
    let sessions = state.sessions.read();
    let session = sessions.get(session_id)?.clone();
    drop(sessions);
    let guard = session.lock();
    let audio = Arc::clone(&guard.players.get(guild_id)?.audio);
    drop(guard);
    Some(audio)
}

fn current_track_encoded(state: &AppState, session_id: &str, guild_id: &str) -> Option<String> {
    let audio = player_audio(state, session_id, guild_id)?;
    let guard = audio.lock();
    guard.current_track().map(|track| track.encoded)
}

fn current_position(state: &AppState, session_id: &str, guild_id: &str) -> Option<u64> {
    let audio = player_audio(state, session_id, guild_id)?;
    let guard = audio.lock();
    Some(u64::try_from(guard.position_ms()).unwrap_or(0))
}

fn is_current(
    state: &AppState,
    session_id: &str,
    guild_id: &str,
    encoded: &str,
    token: u64,
) -> bool {
    let subscribed = state
        .lyrics_subscriptions
        .lock()
        .get(&key(session_id, guild_id))
        .is_some_and(|sub| sub.token == token);
    subscribed && current_track_encoded(state, session_id, guild_id).as_deref() == Some(encoded)
}

async fn fetch_lyrics(state: &AppState, encoded: &str, skip_track_source: bool) -> Option<Lyrics> {
    let decoded = match DecodedTrackData::decode_base64(encoded) {
        Ok(decoded) => decoded,
        Err(err) => {
            warn!(error = %err, "failed to decode track for lyrics");
            return None;
        }
    };
    match state.sources.load_lyrics(&decoded, skip_track_source).await {
        Ok(lyrics) => lyrics,
        Err(err) => {
            warn!(error = %err, "failed to load lyrics");
            None
        }
    }
}

fn line_index_at(lines: &[LyricsLine], position: u64) -> Option<usize> {
    lines.iter().rposition(|line| line.timestamp <= position)
}

pub fn subscribe(state: &Arc<AppState>, session_id: &str, guild_id: &str, skip_track_source: bool) {
    let token = state.next_lyrics_token();
    state.lyrics_subscriptions.lock().insert(
        key(session_id, guild_id),
        LyricsSubscription {
            skip_track_source,
            token,
        },
    );
    if let Some(encoded) = current_track_encoded(state, session_id, guild_id) {
        spawn_lyrics(
            state,
            session_id.to_string(),
            guild_id.to_string(),
            encoded,
            skip_track_source,
            token,
        );
    }
}

pub fn unsubscribe(state: &AppState, session_id: &str, guild_id: &str) {
    state
        .lyrics_subscriptions
        .lock()
        .remove(&key(session_id, guild_id));
}

pub fn on_track_start(state: &Arc<AppState>, session_id: &str, guild_id: &str, encoded: &str) {
    let token = state.next_lyrics_token();
    let skip_track_source = {
        let mut subs = state.lyrics_subscriptions.lock();
        let Some(sub) = subs.get_mut(&key(session_id, guild_id)) else {
            return;
        };
        sub.token = token;
        let skip = sub.skip_track_source;
        drop(subs);
        skip
    };
    spawn_lyrics(
        state,
        session_id.to_string(),
        guild_id.to_string(),
        encoded.to_string(),
        skip_track_source,
        token,
    );
}

pub fn clear_session(state: &AppState, session_id: &str) {
    state
        .lyrics_subscriptions
        .lock()
        .retain(|(sid, _), _| sid != session_id);
}

fn spawn_lyrics(
    state: &Arc<AppState>,
    session_id: String,
    guild_id: String,
    encoded: String,
    skip_track_source: bool,
    token: u64,
) {
    let state = Arc::clone(state);
    tokio::spawn(async move {
        let Some(lyrics) = fetch_lyrics(&state, &encoded, skip_track_source).await else {
            if is_current(&state, &session_id, &guild_id, &encoded, token) {
                state.send_player_event(
                    &session_id,
                    EmittedEvent::LyricsNotFound {
                        guild_id: guild_id.clone(),
                    },
                );
            }
            return;
        };
        if !is_current(&state, &session_id, &guild_id, &encoded, token) {
            return;
        }
        state.send_player_event(
            &session_id,
            EmittedEvent::LyricsFound {
                guild_id: guild_id.clone(),
                lyrics: lyrics.clone(),
            },
        );
        if lyrics.lines.is_empty() {
            return;
        }
        stream_lines(state, session_id, guild_id, encoded, token, lyrics.lines).await;
    });
}

async fn stream_lines(
    state: Arc<AppState>,
    session_id: String,
    guild_id: String,
    encoded: String,
    token: u64,
    lines: Vec<cantus_protocol::LyricsLine>,
) {
    let mut last_sent: Option<usize> = None;
    let mut tick = tokio::time::interval(LINE_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if !is_current(&state, &session_id, &guild_id, &encoded, token) {
            return;
        }
        let Some(position) = current_position(&state, &session_id, &guild_id) else {
            return;
        };
        let Some(index) = line_index_at(&lines, position) else {
            continue;
        };
        if last_sent == Some(index) {
            continue;
        }
        let skipped = last_sent.is_some_and(|prev| index > prev + 1);
        last_sent = Some(index);
        state.send_player_event(
            &session_id,
            EmittedEvent::LyricsLine {
                guild_id: guild_id.clone(),
                line_index: index,
                line: lines[index].clone(),
                skipped,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(timestamps: &[u64]) -> Vec<LyricsLine> {
        timestamps
            .iter()
            .enumerate()
            .map(|(i, &timestamp)| LyricsLine {
                timestamp,
                duration: None,
                line: format!("line {i}"),
                plugin: serde_json::Map::new(),
            })
            .collect()
    }

    #[test]
    fn line_index_follows_playback_position() {
        let lines = lines(&[1_000, 2_000, 2_000, 4_000]);
        assert_eq!(line_index_at(&lines, 0), None);
        assert_eq!(line_index_at(&lines, 999), None);
        assert_eq!(line_index_at(&lines, 1_000), Some(0));
        assert_eq!(line_index_at(&lines, 1_999), Some(0));
        assert_eq!(line_index_at(&lines, 2_000), Some(2));
        assert_eq!(line_index_at(&lines, 10_000), Some(3));
        assert_eq!(line_index_at(&[], 1_000), None);
    }
}

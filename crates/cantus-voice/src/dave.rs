use cantus_audio::SILENCE_OPUS_FRAME;
use davey::{DAVE_PROTOCOL_VERSION, DaveSession, ProposalsOperationType, SessionStatus};
use serde_json::json;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU16;
use tracing::{debug, warn};

/// Outgoing gateway messages produced by `DaveManager`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaveOutgoing {
    /// Binary WebSocket frame (`[opcode, payload...]`).
    Binary(Vec<u8>),
    /// JSON WebSocket text frame.
    Json(String),
}

pub struct DaveManager {
    user_id: u64,
    channel_id: u64,
    guild_id: u64,
    protocol_version: u16,
    session: Option<DaveSession>,
    recognized_users: HashSet<u64>,
    pending_transitions: HashMap<u16, u16>,
}

impl DaveManager {
    #[must_use]
    pub fn new(user_id: u64, channel_id: u64) -> Self {
        let mut recognized_users = HashSet::new();
        recognized_users.insert(user_id);
        Self {
            user_id,
            channel_id,
            guild_id: 0,
            protocol_version: 0,
            session: None,
            recognized_users,
            pending_transitions: HashMap::new(),
        }
    }

    #[must_use]
    pub const fn with_guild_id(mut self, guild_id: u64) -> Self {
        self.guild_id = guild_id;
        self
    }

    #[must_use]
    pub const fn max_protocol_version() -> u16 {
        DAVE_PROTOCOL_VERSION
    }

    pub const fn protocol_version(&self) -> u16 {
        self.protocol_version
    }

    pub fn is_e2ee_active(&self) -> bool {
        self.protocol_version > 0
            && self
                .session
                .as_ref()
                .is_some_and(davey::DaveSession::can_encrypt)
    }

    pub fn add_user(&mut self, uid: u64) {
        self.recognized_users.insert(uid);
    }

    pub fn remove_user(&mut self, uid: u64) {
        self.recognized_users.remove(&uid);
    }

    fn recognized_vec(&self) -> Vec<u64> {
        self.recognized_users.iter().copied().collect()
    }

    /// Handles `OP 4 Session Description` `dave_protocol_version`.
    pub fn on_session_description(&mut self, protocol_version: u16) -> Vec<DaveOutgoing> {
        self.protocol_version = protocol_version;
        if protocol_version == 0 {
            self.session = None;
            return Vec::new();
        }
        self.init_epoch(protocol_version)
    }

    /// Handles `OP 24 dave_protocol_prepare_epoch`.
    pub fn on_prepare_epoch(&mut self, epoch: u64, protocol_version: u16) -> Vec<DaveOutgoing> {
        debug!(
            guild_id = self.guild_id,
            epoch, protocol_version, "received DAVE prepare epoch"
        );
        self.protocol_version = protocol_version;
        if epoch == 1 && protocol_version > 0 {
            return self.init_epoch(protocol_version);
        }
        Vec::new()
    }

    fn init_epoch(&mut self, protocol_version: u16) -> Vec<DaveOutgoing> {
        let Some(ver) = NonZeroU16::new(protocol_version) else {
            self.session = None;
            return Vec::new();
        };
        let res = match &mut self.session {
            Some(s) => s
                .reinit(ver, self.user_id, self.channel_id, None)
                .map_err(|e| format!("{e:?}")),
            None => DaveSession::new(ver, self.user_id, self.channel_id, None)
                .map(|s| {
                    self.session = Some(s);
                })
                .map_err(|e| format!("{e:?}")),
        };
        if let Err(e) = res {
            warn!(guild_id = self.guild_id, error = ?e, "failed to initialize DAVE session");
            return Vec::new();
        }
        self.make_key_package()
    }

    fn make_key_package(&mut self) -> Vec<DaveOutgoing> {
        let Some(session) = &mut self.session else {
            return Vec::new();
        };
        match session.create_key_package() {
            Ok(kp) => {
                let mut frame = Vec::with_capacity(1 + kp.len());
                frame.push(26u8); // OP 26: dave_mls_key_package
                frame.extend_from_slice(&kp);
                vec![DaveOutgoing::Binary(frame)]
            }
            Err(e) => {
                warn!(guild_id = self.guild_id, error = ?e, "failed to create DAVE key package");
                Vec::new()
            }
        }
    }

    /// Handles `OP 21 dave_protocol_prepare_transition`.
    pub fn on_prepare_transition(
        &mut self,
        transition_id: u16,
        protocol_version: u16,
    ) -> Vec<DaveOutgoing> {
        debug!(
            guild_id = self.guild_id,
            transition_id, protocol_version, "received DAVE prepare transition"
        );
        if let Some(session) = &mut self.session {
            // A sole-member reset (or initial group creation) has no established
            // group yet. Keep any previous ratchet active until the new group is
            // committed; otherwise every reset drops playback to silence.
            let sole_member_reset = transition_id == 0
                && protocol_version > 0
                && session.status() != SessionStatus::ACTIVE;
            if !sole_member_reset
                && let Err(e) = session.prepare_transition(transition_id, protocol_version)
            {
                warn!(
                    guild_id = self.guild_id,
                    transition_id,
                    protocol_version,
                    error = ?e,
                    "DAVE prepare_transition failed"
                );
                return Vec::new();
            }
            if protocol_version == 0 {
                session.set_passthrough_mode(true, None);
            }
        }
        if transition_id == 0 {
            self.protocol_version = protocol_version;
            if protocol_version == 0 {
                self.session = None;
            }
            return Vec::new();
        }
        self.pending_transitions
            .insert(transition_id, protocol_version);
        vec![DaveOutgoing::Json(
            json!({
                "op": 23,
                "d": { "transition_id": transition_id }
            })
            .to_string(),
        )]
    }

    /// Handles `OP 22 dave_protocol_execute_transition`.
    pub fn on_execute_transition(&mut self, transition_id: u16) {
        let target_ver = self.pending_transitions.remove(&transition_id);
        if let Some(session) = &mut self.session {
            match session.execute_transition(transition_id) {
                Ok(true) => {
                    let new_ver = target_ver.unwrap_or_else(|| session.protocol_version().get());
                    self.protocol_version = new_ver;
                    if new_ver == 0 {
                        self.session = None;
                    }
                    debug!(
                        guild_id = self.guild_id,
                        transition_id,
                        protocol_version = self.protocol_version,
                        "executed DAVE transition"
                    );
                }
                Ok(false) => {
                    debug!(
                        guild_id = self.guild_id,
                        transition_id, "no prepared DAVE transition to execute"
                    );
                }
                Err(e) => warn!(
                    guild_id = self.guild_id,
                    transition_id,
                    error = ?e,
                    "DAVE execute_transition failed"
                ),
            }
        }
    }

    fn handle_proposals(&mut self, payload: &[u8]) -> Vec<DaveOutgoing> {
        if payload.is_empty() {
            return Vec::new();
        }
        let op_type = if payload[0] == 1 {
            ProposalsOperationType::REVOKE
        } else {
            ProposalsOperationType::APPEND
        };
        let users = self.recognized_vec();
        let Some(session) = &mut self.session else {
            return Vec::new();
        };
        match session.process_proposals(op_type, &payload[1..], Some(&users)) {
            Ok(Some(cw)) => {
                let mut frame = Vec::with_capacity(
                    1 + cw.commit.len() + cw.welcome.as_ref().map_or(0, Vec::len),
                );
                frame.push(28u8);
                frame.extend_from_slice(&cw.commit);
                if let Some(w) = cw.welcome {
                    frame.extend_from_slice(&w);
                }
                vec![DaveOutgoing::Binary(frame)]
            }
            Ok(None) => Vec::new(),
            Err(e) => {
                warn!(guild_id = self.guild_id, error = ?e, "DAVE process_proposals failed");
                Vec::new()
            }
        }
    }

    fn prepare_processed_transition(&mut self, transition_id: u16) -> Vec<DaveOutgoing> {
        let Some(session) = &mut self.session else {
            return Vec::new();
        };
        let protocol_version = session.protocol_version().get();
        if let Err(e) = session.prepare_transition(transition_id, protocol_version) {
            warn!(
                guild_id = self.guild_id,
                transition_id,
                protocol_version,
                error = ?e,
                "DAVE prepare_transition after commit/welcome failed"
            );
            return self.invalid_commit_welcome(transition_id);
        }
        if transition_id == 0 {
            return Vec::new();
        }
        self.pending_transitions
            .insert(transition_id, protocol_version);
        vec![DaveOutgoing::Json(
            json!({
                "op": 23,
                "d": { "transition_id": transition_id }
            })
            .to_string(),
        )]
    }

    fn invalid_commit_welcome(&mut self, transition_id: u16) -> Vec<DaveOutgoing> {
        let mut out = vec![DaveOutgoing::Json(
            json!({ "op": 31, "d": { "transition_id": transition_id } }).to_string(),
        )];
        out.extend(self.init_epoch(self.protocol_version));
        out
    }

    /// Handles binary voice gateway frames (`[seq_u16_be, opcode_u8, payload...]`).
    pub fn on_binary_frame(&mut self, data: &[u8]) -> Vec<DaveOutgoing> {
        if data.len() < 3 {
            return Vec::new();
        }
        let opcode = data[2];
        let payload = &data[3..];
        match opcode {
            25 => {
                if let Some(session) = &mut self.session
                    && let Err(e) = session.set_external_sender(payload)
                {
                    warn!(guild_id = self.guild_id, error = ?e, "DAVE set_external_sender failed");
                }
                Vec::new()
            }
            27 => self.handle_proposals(payload),
            29 if payload.len() >= 2 => {
                let transition_id = u16::from_be_bytes([payload[0], payload[1]]);
                let result = self
                    .session
                    .as_mut()
                    .map(|s| s.process_commit(&payload[2..]));
                match result {
                    Some(Ok(true)) => self.prepare_processed_transition(transition_id),
                    Some(Ok(false)) => {
                        debug!(
                            guild_id = self.guild_id,
                            transition_id, "ignored DAVE commit"
                        );
                        Vec::new()
                    }
                    Some(Err(e)) => {
                        warn!(
                            guild_id = self.guild_id,
                            transition_id,
                            error = ?e,
                            "DAVE process_commit failed"
                        );
                        self.invalid_commit_welcome(transition_id)
                    }
                    None => Vec::new(),
                }
            }
            30 if payload.len() >= 2 => {
                let transition_id = u16::from_be_bytes([payload[0], payload[1]]);
                let users = self.recognized_vec();
                let result = self
                    .session
                    .as_mut()
                    .map(|s| s.process_welcome(&payload[2..], Some(&users)));
                match result {
                    Some(Ok(())) => self.prepare_processed_transition(transition_id),
                    Some(Err(e)) => {
                        warn!(
                            guild_id = self.guild_id,
                            transition_id,
                            error = ?e,
                            "DAVE process_welcome failed"
                        );
                        self.invalid_commit_welcome(transition_id)
                    }
                    None => Vec::new(),
                }
            }
            _ => Vec::new(),
        }
    }

    /// Encrypts an Opus audio frame with DAVE E2EE when active; passes silence or
    /// non-DAVE frames through untouched.
    pub fn encrypt_audio_frame<'a>(&mut self, opus: &'a [u8]) -> Cow<'a, [u8]> {
        if opus == SILENCE_OPUS_FRAME {
            return Cow::Borrowed(opus);
        }
        let Some(session) = &mut self.session else {
            return Cow::Borrowed(opus);
        };
        if !session.can_encrypt() {
            return Cow::Borrowed(opus);
        }
        match session.encrypt_opus(opus) {
            Ok(enc) => enc,
            Err(e) => {
                warn!(guild_id = self.guild_id, error = ?e, "DAVE encrypt_opus failed; falling back to passthrough");
                Cow::Borrowed(opus)
            }
        }
    }
}

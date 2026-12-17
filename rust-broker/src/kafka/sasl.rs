//! Kafka SASL Authentication wire handlers and state machine.
//! Supports ApiKey 17 (SaslHandshake v0-v1) and ApiKey 36 (SaslAuthenticate v0-v2)
//! with PLAIN and SCRAM-SHA-256 mechanisms (RFC 5802).
//!
//! Credentials are sourced exclusively from broker configuration (`cfg.auth.users`,
//! optional `cfg.auth.token`) and the dynamic `SaslUserStore`. No hardcoded development
//! credentials or `user == pass` fallbacks exist.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use bytes::{BufMut, BytesMut};
use ring::digest::{digest, SHA256};
use ring::hmac::{self, Key, HMAC_SHA256};
use ring::pbkdf2;
use ring::rand::{SecureRandom, SystemRandom};
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::{Arc, OnceLock, RwLock};

use crate::config::BrokerConfig;
use crate::kafka::codec::{Rd, Wr};

pub const API_KEY_SASL_HANDSHAKE: i16 = 17;
pub const API_KEY_SASL_AUTHENTICATE: i16 = 36;

pub const SASL_API_VERSIONS: [(i16, i16, i16); 2] = [
    (17, 0, 1), // SaslHandshake
    (36, 0, 2), // SaslAuthenticate (v2 is flexible)
];

// Kafka protocol error codes
pub const ERR_NONE: i16 = 0;
pub const ERR_UNSUPPORTED_SASL_MECHANISM: i16 = 33;
pub const ERR_ILLEGAL_SASL_STATE: i16 = 34;
pub const ERR_SASL_AUTHENTICATION_FAILED: i16 = 58;

pub const MECHANISM_PLAIN: &str = "PLAIN";
pub const MECHANISM_SCRAM_SHA_256: &str = "SCRAM-SHA-256";

pub const SCRAM_DEFAULT_ITERATIONS: u32 = 4096;
const SCRAM_SALT_LEN: usize = 16;
const SCRAM_SERVER_NONCE_BYTES: usize = 24;

pub fn supported_mechanisms() -> &'static [&'static str] {
    &[MECHANISM_PLAIN, MECHANISM_SCRAM_SHA_256]
}

fn random_bytes<const N: usize>() -> Result<[u8; N], &'static str> {
    let rng = SystemRandom::new();
    let mut buf = [0u8; N];
    rng.fill(&mut buf)
        .map_err(|_| "CSPRNG failure generating random bytes")?;
    Ok(buf)
}

fn generate_scram_server_nonce() -> Result<String, &'static str> {
    // Standard base64 alphabet ([A-Za-z0-9+/=]) contains no commas, complying with RFC 5802.
    let bytes = random_bytes::<SCRAM_SERVER_NONCE_BYTES>()?;
    Ok(BASE64.encode(bytes))
}

fn derive_salted_password(password: &str, salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut salted_password = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(iterations.max(1)).unwrap(),
        salt,
        password.as_bytes(),
        &mut salted_password,
    );
    salted_password
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn constant_time_str_eq(a: &str, b: &str) -> bool {
    constant_time_eq(a.as_bytes(), b.as_bytes())
}

// ---------------------------------------------------------------------------
// Dynamic SASL User Store (with random per-user SCRAM salts)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ScramCredential {
    pub salt: [u8; SCRAM_SALT_LEN],
    pub iterations: u32,
    pub salted_password: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct UserRecord {
    password: String,
    pub scram: ScramCredential,
}

impl UserRecord {
    fn new(password: String, iterations: u32) -> Result<Self, &'static str> {
        let salt = random_bytes::<SCRAM_SALT_LEN>()?;
        let salted_password = derive_salted_password(&password, &salt, iterations);
        Ok(Self {
            password,
            scram: ScramCredential {
                salt,
                iterations,
                salted_password,
            },
        })
    }

    pub fn verify_plain(&self, candidate: &str) -> bool {
        constant_time_str_eq(&self.password, candidate)
    }
}

/// Thread-safe store of SASL users supporting static config loading and dynamic runtime updates.
#[derive(Default)]
pub struct SaslUserStore {
    users: RwLock<HashMap<String, UserRecord>>,
}

impl SaslUserStore {
    pub fn new() -> Self {
        Self {
            users: RwLock::new(HashMap::new()),
        }
    }

    /// Load/replace users from `cfg.auth.users`, generating a fresh random salt per user.
    pub fn load_from_config(&self, cfg: &BrokerConfig) {
        let mut map = HashMap::with_capacity(cfg.auth.users.len());
        for (user, pass) in &cfg.auth.users {
            if !user.is_empty() && !pass.is_empty() {
                if let Ok(rec) = UserRecord::new(pass.clone(), SCRAM_DEFAULT_ITERATIONS) {
                    map.insert(user.clone(), rec);
                }
            }
        }
        *self.users.write().unwrap() = map;
    }

    /// Dynamically add or update a user credential with a fresh cryptographically random salt.
    pub fn upsert_user(
        &self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Result<(), &'static str> {
        let username = username.into();
        let password = password.into();
        if username.is_empty() || password.is_empty() {
            return Err("Username and password must not be empty");
        }
        let rec = UserRecord::new(password, SCRAM_DEFAULT_ITERATIONS)?;
        self.users.write().unwrap().insert(username, rec);
        Ok(())
    }

    /// Dynamically remove a user credential.
    pub fn remove_user(&self, username: &str) -> bool {
        self.users.write().unwrap().remove(username).is_some()
    }

    /// Replace the entire dynamic user table atomically.
    pub fn replace_users(&self, users: HashMap<String, String>) -> Result<(), &'static str> {
        let mut map = HashMap::with_capacity(users.len());
        for (user, pass) in users {
            if user.is_empty() || pass.is_empty() {
                return Err("Username and password must not be empty");
            }
            map.insert(user, UserRecord::new(pass, SCRAM_DEFAULT_ITERATIONS)?);
        }
        *self.users.write().unwrap() = map;
        Ok(())
    }

    pub fn clear(&self) {
        self.users.write().unwrap().clear();
    }

    pub fn get_user(&self, username: &str) -> Option<UserRecord> {
        self.users.read().unwrap().get(username).cloned()
    }

    pub fn list_users(&self) -> Vec<String> {
        self.users.read().unwrap().keys().cloned().collect()
    }
}

/// Process-global SASL user store.
pub fn user_store() -> &'static SaslUserStore {
    static STORE: OnceLock<SaslUserStore> = OnceLock::new();
    STORE.get_or_init(SaslUserStore::new)
}

/// Serializes tests that mutate the process-global SASL user store.
#[cfg(test)]
pub static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// ---------------------------------------------------------------------------
// Connection-level SASL State
// ---------------------------------------------------------------------------

/// Connection-level SASL authentication state.
#[derive(Debug, Clone, Default)]
pub enum SaslState {
    #[default]
    Initial,
    HandshakeComplete {
        mechanism: String,
    },
    ScramServerFirstSent {
        username: String,
        nonce: String,
        auth_message_prefix: String,
        salted_password: [u8; 32],
    },
    Authenticated {
        user: String,
    },
}

impl SaslState {
    pub fn is_authenticated(&self) -> bool {
        matches!(self, SaslState::Authenticated { .. })
    }

    pub fn authenticated_user(&self) -> Option<&str> {
        match self {
            SaslState::Authenticated { user } => Some(user.as_str()),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Handshake (ApiKey 17)
// ---------------------------------------------------------------------------

fn enabled_mechanisms_for(cfg: Option<&BrokerConfig>) -> Vec<String> {
    let supported = supported_mechanisms();
    match cfg {
        Some(c) if !c.auth.sasl_mechanisms.is_empty() => c
            .auth
            .sasl_mechanisms
            .iter()
            .filter(|m| supported.contains(&m.as_str()))
            .cloned()
            .collect(),
        _ => supported.iter().map(|s| (*s).to_string()).collect(),
    }
}

pub fn handle_sasl_handshake(
    version: i16,
    correlation_id: i32,
    body: &[u8],
    state: &mut SaslState,
) -> Result<Vec<u8>, String> {
    handle_sasl_handshake_with_cfg(version, correlation_id, body, state, None)
}

pub fn handle_sasl_handshake_with_cfg(
    version: i16,
    correlation_id: i32,
    body: &[u8],
    state: &mut SaslState,
    cfg: Option<&BrokerConfig>,
) -> Result<Vec<u8>, String> {
    let mut rd = Rd::new(body, false);
    let requested_mechanism = rd.str()?;

    let enabled_mechanisms = enabled_mechanisms_for(cfg);
    let error_code = if enabled_mechanisms.iter().any(|m| m == &requested_mechanism) {
        if !state.is_authenticated() {
            *state = SaslState::HandshakeComplete {
                mechanism: requested_mechanism,
            };
        }
        ERR_NONE
    } else {
        ERR_UNSUPPORTED_SASL_MECHANISM
    };

    let mut buf = BytesMut::new();
    buf.put_i32(correlation_id);
    let flex = version >= 2;
    let mut w = Wr::new(flex);
    w.i16(error_code);
    w.arr(enabled_mechanisms.len());
    for m in &enabled_mechanisms {
        w.str(m);
    }
    w.tagged();
    buf.put_slice(&w.finish());
    Ok(buf.to_vec())
}

// ---------------------------------------------------------------------------
// Authenticate (ApiKey 36)
// ---------------------------------------------------------------------------

pub fn handle_sasl_authenticate(
    version: i16,
    correlation_id: i32,
    body: &[u8],
    state: &mut SaslState,
    cfg: &Arc<BrokerConfig>,
) -> Result<Vec<u8>, String> {
    handle_sasl_authenticate_with_store(version, correlation_id, body, state, cfg, user_store())
}

pub fn handle_sasl_authenticate_with_store(
    version: i16,
    correlation_id: i32,
    body: &[u8],
    state: &mut SaslState,
    cfg: &Arc<BrokerConfig>,
    store: &SaslUserStore,
) -> Result<Vec<u8>, String> {
    let flex = version >= 2;
    let mut rd = Rd::new(body, flex);
    if flex {
        rd.tagged()?;
    }
    let auth_bytes = rd.bytes()?;

    let (error_code, error_msg, response_bytes, session_lifetime_ms) = match state {
        SaslState::HandshakeComplete { mechanism } => {
            if mechanism == MECHANISM_PLAIN {
                match authenticate_plain(&auth_bytes, cfg, store) {
                    Ok(username) => {
                        *state = SaslState::Authenticated { user: username };
                        (ERR_NONE, None, Vec::new(), 0i64)
                    }
                    Err(err_msg) => {
                        *state = SaslState::Initial;
                        (
                            ERR_SASL_AUTHENTICATION_FAILED,
                            Some(err_msg.to_string()),
                            Vec::new(),
                            0i64,
                        )
                    }
                }
            } else if mechanism == MECHANISM_SCRAM_SHA_256 {
                match scram_step1(&auth_bytes, cfg, store) {
                    Ok((server_first, next_state)) => {
                        *state = next_state;
                        (ERR_NONE, None, server_first.into_bytes(), 0i64)
                    }
                    Err(err_msg) => {
                        *state = SaslState::Initial;
                        (
                            ERR_SASL_AUTHENTICATION_FAILED,
                            Some(err_msg.to_string()),
                            Vec::new(),
                            0i64,
                        )
                    }
                }
            } else {
                (
                    ERR_UNSUPPORTED_SASL_MECHANISM,
                    Some(format!("Unsupported SASL mechanism: {mechanism}")),
                    Vec::new(),
                    0i64,
                )
            }
        }
        SaslState::ScramServerFirstSent { .. } => match scram_step2(&auth_bytes, state) {
            Ok((server_final, username)) => {
                *state = SaslState::Authenticated { user: username };
                (ERR_NONE, None, server_final.into_bytes(), 0i64)
            }
            Err(err_msg) => {
                *state = SaslState::Initial;
                (
                    ERR_SASL_AUTHENTICATION_FAILED,
                    Some(err_msg.to_string()),
                    Vec::new(),
                    0i64,
                )
            }
        },
        SaslState::Authenticated { .. } => (ERR_NONE, None, Vec::new(), 0i64),
        SaslState::Initial => (
            ERR_ILLEGAL_SASL_STATE,
            Some("SaslHandshake must precede SaslAuthenticate".to_string()),
            Vec::new(),
            0i64,
        ),
    };

    let mut buf = BytesMut::new();
    buf.put_i32(correlation_id);
    if flex {
        buf.put_u8(0); // ResponseHeader v1 tagged fields
    }
    let mut w = Wr::new(flex);
    w.i16(error_code);
    w.nstr(error_msg.as_deref());
    w.bytes(&response_bytes);
    if version >= 1 {
        w.i64(session_lifetime_ms);
    }
    w.tagged();
    buf.put_slice(&w.finish());
    Ok(buf.to_vec())
}

// ---------------------------------------------------------------------------
// SASL/PLAIN Validation
// ---------------------------------------------------------------------------

fn authenticate_plain(
    auth_bytes: &[u8],
    cfg: &BrokerConfig,
    store: &SaslUserStore,
) -> Result<String, &'static str> {
    // SASL PLAIN format: [authzid] \0 [authcid/username] \0 [passwd]
    let parts: Vec<&[u8]> = auth_bytes.split(|b| *b == 0).collect();
    if parts.len() != 3 {
        return Err("Invalid SASL PLAIN message structure");
    }
    let username = std::str::from_utf8(parts[1]).map_err(|_| "Invalid UTF-8 username")?;
    let password = std::str::from_utf8(parts[2]).map_err(|_| "Invalid UTF-8 password")?;

    if username.is_empty() || password.is_empty() {
        return Err("Authentication failed: empty username or password");
    }

    if validate_credentials_with_store(username, password, cfg, store) {
        Ok(username.to_string())
    } else {
        Err("Authentication failed: invalid username or password")
    }
}

pub fn validate_credentials(user: &str, pass: &str, cfg: &BrokerConfig) -> bool {
    validate_credentials_with_store(user, pass, cfg, user_store())
}

pub fn validate_credentials_with_store(
    user: &str,
    pass: &str,
    cfg: &BrokerConfig,
    store: &SaslUserStore,
) -> bool {
    if user.is_empty() || pass.is_empty() {
        return false;
    }

    // 1. Dynamic user store takes precedence (supports live password rotation).
    if let Some(rec) = store.get_user(user) {
        return rec.verify_plain(pass);
    }

    // 2. Static configured users from BrokerConfig (`[auth.users]`).
    if let Some(expected_pass) = cfg.auth.users.get(user) {
        return !expected_pass.is_empty() && constant_time_str_eq(expected_pass, pass);
    }

    // 3. Optional operator-configured shared bearer token (`auth.token`).
    if let Some(token) = &cfg.auth.token {
        if !token.is_empty() && constant_time_str_eq(token, pass) {
            return true;
        }
    }

    false
}

// ---------------------------------------------------------------------------
// SASL/SCRAM-SHA-256 (RFC 5802)
// ---------------------------------------------------------------------------

fn lookup_scram_credential(
    user: &str,
    cfg: &BrokerConfig,
    store: &SaslUserStore,
) -> Result<Option<ScramCredential>, &'static str> {
    if user.is_empty() {
        return Ok(None);
    }

    // 1. Dynamic user store (already has per-user random salt & PBKDF2-derived salted password).
    if let Some(rec) = store.get_user(user) {
        return Ok(Some(rec.scram));
    }

    // 2. Static configured users from BrokerConfig (`[auth.users]`) with fresh random salt.
    if let Some(pass) = cfg.auth.users.get(user) {
        if !pass.is_empty() {
            let salt = random_bytes::<SCRAM_SALT_LEN>()?;
            let salted_password = derive_salted_password(pass, &salt, SCRAM_DEFAULT_ITERATIONS);
            return Ok(Some(ScramCredential {
                salt,
                iterations: SCRAM_DEFAULT_ITERATIONS,
                salted_password,
            }));
        }
    }

    // 3. Optional operator-configured shared bearer token (`auth.token`).
    if let Some(token) = &cfg.auth.token {
        if !token.is_empty() && (user == "bearer" || user == "admin") {
            let salt = random_bytes::<SCRAM_SALT_LEN>()?;
            let salted_password = derive_salted_password(token, &salt, SCRAM_DEFAULT_ITERATIONS);
            return Ok(Some(ScramCredential {
                salt,
                iterations: SCRAM_DEFAULT_ITERATIONS,
                salted_password,
            }));
        }
    }

    Ok(None)
}

fn scram_step1(
    auth_bytes: &[u8],
    cfg: &BrokerConfig,
    store: &SaslUserStore,
) -> Result<(String, SaslState), &'static str> {
    let msg_str = std::str::from_utf8(auth_bytes).map_err(|_| "Invalid UTF-8 in client-first")?;
    // Format: "n,,n=user,r=client_nonce" or "y,,n=user,r=client_nonce"
    let parts: Vec<&str> = msg_str.splitn(3, ',').collect();
    if parts.len() < 3 {
        return Err("Malformed client-first-message");
    }
    let client_first_bare = parts[2]; // "n=user,r=client_nonce"

    let mut username = "";
    let mut client_nonce = "";
    for item in client_first_bare.split(',') {
        if let Some(u) = item.strip_prefix("n=") {
            username = u;
        } else if let Some(r) = item.strip_prefix("r=") {
            client_nonce = r;
        }
    }

    if username.is_empty() || client_nonce.is_empty() {
        return Err("Missing username or nonce in client-first-message");
    }

    let cred = lookup_scram_credential(username, cfg, store)?
        .ok_or("Authentication failed: unknown user")?;

    // Cryptographically random server nonce extension (RFC 5802 §5.1).
    let server_nonce_suffix = generate_scram_server_nonce()?;
    let combined_nonce = format!("{client_nonce}{server_nonce_suffix}");

    let salt_b64 = BASE64.encode(cred.salt);
    let server_first = format!("r={combined_nonce},s={salt_b64},i={}", cred.iterations);
    let auth_message_prefix = format!("{client_first_bare},{server_first}");

    let next_state = SaslState::ScramServerFirstSent {
        username: username.to_string(),
        nonce: combined_nonce,
        auth_message_prefix,
        salted_password: cred.salted_password,
    };

    Ok((server_first, next_state))
}

fn scram_step2(auth_bytes: &[u8], state: &SaslState) -> Result<(String, String), &'static str> {
    let (username, expected_nonce, auth_prefix, salted_password) = match state {
        SaslState::ScramServerFirstSent {
            username,
            nonce,
            auth_message_prefix,
            salted_password,
        } => (username, nonce, auth_message_prefix, salted_password),
        _ => return Err("Invalid SCRAM state for step 2"),
    };

    let msg_str = std::str::from_utf8(auth_bytes).map_err(|_| "Invalid UTF-8 in client-final")?;
    // Format: "c=biws,r=combined_nonce,p=proof"
    let mut client_final_without_proof = String::new();
    let mut client_proof_b64 = "";
    let mut r_nonce = "";

    for item in msg_str.split(',') {
        if let Some(proof) = item.strip_prefix("p=") {
            client_proof_b64 = proof;
        } else {
            if !client_final_without_proof.is_empty() {
                client_final_without_proof.push(',');
            }
            client_final_without_proof.push_str(item);
            if let Some(r) = item.strip_prefix("r=") {
                r_nonce = r;
            }
        }
    }

    if r_nonce != expected_nonce {
        return Err("SCRAM nonce mismatch");
    }

    let auth_message = format!("{auth_prefix},{client_final_without_proof}");

    // ClientKey = HMAC(SaltedPassword, "Client Key")
    let client_key_hmac = hmac::sign(&Key::new(HMAC_SHA256, salted_password), b"Client Key");
    let client_key = client_key_hmac.as_ref();

    // StoredKey = HASH(ClientKey)
    let stored_key = digest(&SHA256, client_key);

    // ClientSignature = HMAC(StoredKey, AuthMessage)
    let client_sig = hmac::sign(
        &Key::new(HMAC_SHA256, stored_key.as_ref()),
        auth_message.as_bytes(),
    );

    // Decode client proof
    let client_proof = BASE64
        .decode(client_proof_b64)
        .map_err(|_| "Invalid client proof base64")?;
    if client_proof.len() != 32 {
        return Err("Invalid client proof length");
    }

    // Recover ClientKey = ClientProof XOR ClientSignature
    let mut recovered_client_key = [0u8; 32];
    for i in 0..32 {
        recovered_client_key[i] = client_proof[i] ^ client_sig.as_ref()[i];
    }

    // Constant-time verify: HASH(recovered_client_key) == StoredKey
    let check_stored = digest(&SHA256, &recovered_client_key);
    if !constant_time_eq(check_stored.as_ref(), stored_key.as_ref()) {
        return Err("SCRAM-SHA-256 client proof verification failed");
    }

    // ServerKey = HMAC(SaltedPassword, "Server Key")
    let server_key_hmac = hmac::sign(&Key::new(HMAC_SHA256, salted_password), b"Server Key");
    // ServerSignature = HMAC(ServerKey, AuthMessage)
    let server_sig = hmac::sign(
        &Key::new(HMAC_SHA256, server_key_hmac.as_ref()),
        auth_message.as_bytes(),
    );

    let server_final = format!("v={}", BASE64.encode(server_sig.as_ref()));
    Ok((server_final, username.clone()))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_with_user(user: &str, pass: &str) -> Arc<BrokerConfig> {
        let mut cfg = BrokerConfig::default();
        cfg.auth.users.insert(user.to_string(), pass.to_string());
        Arc::new(cfg)
    }

    fn plain_payload(user: &str, pass: &str) -> Vec<u8> {
        let mut auth_bytes = Vec::new();
        auth_bytes.push(0);
        auth_bytes.extend_from_slice(user.as_bytes());
        auth_bytes.push(0);
        auth_bytes.extend_from_slice(pass.as_bytes());
        auth_bytes
    }

    #[test]
    fn test_sasl_handshake_supported_mechanisms() {
        let mut state = SaslState::Initial;
        let mut w = Wr::new(false);
        w.str("PLAIN");
        let resp_bytes = handle_sasl_handshake(1, 100, &w.finish(), &mut state).unwrap();

        assert!(matches!(state, SaslState::HandshakeComplete { ref mechanism } if mechanism == "PLAIN"));
        assert!(resp_bytes.len() >= 6);
        let error_code = i16::from_be_bytes([resp_bytes[4], resp_bytes[5]]);
        assert_eq!(error_code, ERR_NONE);
    }

    #[test]
    fn test_sasl_handshake_unsupported_mechanism() {
        let mut state = SaslState::Initial;
        let mut w = Wr::new(false);
        w.str("GSSAPI");
        let resp_bytes = handle_sasl_handshake(1, 101, &w.finish(), &mut state).unwrap();

        assert!(matches!(state, SaslState::Initial));
        let error_code = i16::from_be_bytes([resp_bytes[4], resp_bytes[5]]);
        assert_eq!(error_code, ERR_UNSUPPORTED_SASL_MECHANISM);
    }

    #[test]
    fn test_removed_hardcoded_and_backdoor_credentials_rejected() {
        let cfg = Arc::new(BrokerConfig::default());
        let store = SaslUserStore::new();

        // All formerly hardcoded dev credentials and user==pass backdoor must be rejected.
        let forbidden = [
            ("admin", "admin"),
            ("admin", "admin-secret"),
            ("aerostream", "aerostream"),
            ("aerostream", "aerostream123"),
            ("alice", "alice-secret"),
            ("alice", "alice"),
            ("client", "client-secret"),
            ("client", "client"),
            ("attacker", "attacker"),
            ("random-user", "random-user"),
        ];

        for (u, p) in forbidden {
            assert!(
                !validate_credentials_with_store(u, p, &cfg, &store),
                "backdoor/dev credential ({u}, {p}) must be rejected"
            );

            // Also verify via PLAIN wire handler
            let mut state = SaslState::HandshakeComplete {
                mechanism: MECHANISM_PLAIN.to_string(),
            };
            let mut w = Wr::new(false);
            w.bytes(&plain_payload(u, p));
            let resp = handle_sasl_authenticate_with_store(1, 50, &w.finish(), &mut state, &cfg, &store).unwrap();
            let err = i16::from_be_bytes([resp[4], resp[5]]);
            assert_eq!(err, ERR_SASL_AUTHENTICATION_FAILED, "PLAIN ({u}, {p}) must fail");
            assert!(!state.is_authenticated());

            // Also verify via SCRAM step 1
            let mut s_state = SaslState::HandshakeComplete {
                mechanism: MECHANISM_SCRAM_SHA_256.to_string(),
            };
            let mut ws = Wr::new(false);
            ws.bytes(format!("n,,n={u},r=clientnonce123").as_bytes());
            let resp_s = handle_sasl_authenticate_with_store(1, 51, &ws.finish(), &mut s_state, &cfg, &store).unwrap();
            let err_s = i16::from_be_bytes([resp_s[4], resp_s[5]]);
            assert_eq!(err_s, ERR_SASL_AUTHENTICATION_FAILED, "SCRAM ({u}) must fail");
            assert!(!s_state.is_authenticated());
        }
    }

    #[test]
    fn test_sasl_plain_authentication_success_from_config() {
        let cfg = cfg_with_user("svc-producer", "s3cr3t-pass!");
        let store = SaslUserStore::new();
        let mut state = SaslState::HandshakeComplete {
            mechanism: "PLAIN".to_string(),
        };

        let mut w = Wr::new(false);
        w.bytes(&plain_payload("svc-producer", "s3cr3t-pass!"));
        let resp = handle_sasl_authenticate_with_store(1, 102, &w.finish(), &mut state, &cfg, &store).unwrap();

        let error_code = i16::from_be_bytes([resp[4], resp[5]]);
        assert_eq!(error_code, ERR_NONE);
        assert!(state.is_authenticated());
        assert_eq!(state.authenticated_user(), Some("svc-producer"));
    }

    #[test]
    fn test_sasl_plain_authentication_failure() {
        let cfg = cfg_with_user("svc-producer", "s3cr3t-pass!");
        let store = SaslUserStore::new();
        let mut state = SaslState::HandshakeComplete {
            mechanism: "PLAIN".to_string(),
        };

        let mut w = Wr::new(false);
        w.bytes(&plain_payload("svc-producer", "wrong-password"));
        let resp = handle_sasl_authenticate_with_store(1, 103, &w.finish(), &mut state, &cfg, &store).unwrap();

        let error_code = i16::from_be_bytes([resp[4], resp[5]]);
        assert_eq!(error_code, ERR_SASL_AUTHENTICATION_FAILED);
        assert!(!state.is_authenticated());
    }

    #[test]
    fn test_dynamic_user_store_upsert_rotate_and_remove() {
        let cfg = Arc::new(BrokerConfig::default());
        let store = SaslUserStore::new();

        // Initially unknown
        assert!(!validate_credentials_with_store("dynuser", "pw1", &cfg, &store));

        // Upsert user -> succeeds
        store.upsert_user("dynuser", "pw1").unwrap();
        assert!(validate_credentials_with_store("dynuser", "pw1", &cfg, &store));
        assert!(!validate_credentials_with_store("dynuser", "pw2", &cfg, &store));

        let salt1 = store.get_user("dynuser").unwrap().scram.salt;

        // Rotate password -> old password fails, new password succeeds, new random salt generated
        store.upsert_user("dynuser", "pw2").unwrap();
        assert!(!validate_credentials_with_store("dynuser", "pw1", &cfg, &store));
        assert!(validate_credentials_with_store("dynuser", "pw2", &cfg, &store));
        let salt2 = store.get_user("dynuser").unwrap().scram.salt;
        assert_ne!(salt1, salt2, "per-user salt must be randomly regenerated on upsert");

        // Remove user -> fails
        assert!(store.remove_user("dynuser"));
        assert!(!validate_credentials_with_store("dynuser", "pw2", &cfg, &store));
    }

    #[test]
    fn mtls_pre_authenticated_connection_skips_sasl_credential_check() {
        // Connections pre-authenticated via mTLS retain their identity and ignore
        // subsequent SaslAuthenticate attempts.
        let mut state = SaslState::Authenticated {
            user: "mtls-cert-user".to_string(),
        };
        let cfg = Arc::new(BrokerConfig::default());
        let store = SaslUserStore::new();

        let mut w = Wr::new(false);
        w.bytes(&plain_payload("someone-else", "not-the-cert-holder"));
        let resp = handle_sasl_authenticate_with_store(1, 104, &w.finish(), &mut state, &cfg, &store).unwrap();

        let error_code = i16::from_be_bytes([resp[4], resp[5]]);
        assert_eq!(error_code, ERR_NONE);
        assert!(state.is_authenticated());
        // Still the mTLS-derived principal, not "someone-else" from the (ignored) PLAIN payload.
        assert_eq!(state.authenticated_user(), Some("mtls-cert-user"));
    }

    #[test]
    fn test_scram_sha_256_random_nonces_and_salts_and_full_exchange() {
        let cfg = Arc::new(BrokerConfig::default());
        let store = SaslUserStore::new();
        store.upsert_user("alice", "alice-strong-pw").unwrap();
        store.upsert_user("bob", "bob-strong-pw").unwrap();

        // Distinct users get distinct random salts
        assert_ne!(
            store.get_user("alice").unwrap().scram.salt,
            store.get_user("bob").unwrap().scram.salt
        );

        let run_step1 = |client_nonce: &str| -> (SaslState, String, String, String) {
            let mut state = SaslState::HandshakeComplete {
                mechanism: MECHANISM_SCRAM_SHA_256.to_string(),
            };
            let client_first = format!("n,,n=alice,r={client_nonce}");
            let mut w1 = Wr::new(false);
            w1.bytes(client_first.as_bytes());
            let resp1 = handle_sasl_authenticate_with_store(1, 201, &w1.finish(), &mut state, &cfg, &store).unwrap();
            let err1 = i16::from_be_bytes([resp1[4], resp1[5]]);
            assert_eq!(err1, ERR_NONE);

            let mut rd1 = Rd::new(&resp1[4..], false);
            let _ = rd1.i16().unwrap();
            let _ = rd1.nstr().unwrap();
            let server_first_bytes = rd1.bytes().unwrap();
            let server_first_str = std::str::from_utf8(&server_first_bytes).unwrap().to_string();

            let mut combined_nonce = String::new();
            let mut salt_b64 = String::new();
            for part in server_first_str.split(',') {
                if let Some(r) = part.strip_prefix("r=") {
                    combined_nonce = r.to_string();
                } else if let Some(s) = part.strip_prefix("s=") {
                    salt_b64 = s.to_string();
                }
            }
            (state, server_first_str, combined_nonce, salt_b64)
        };

        let client_nonce = "rOprNGfwEbeRCDBinJay";
        let (mut state1, server_first_str, combined_nonce1, salt_b64) = run_step1(client_nonce);
        let (_state2, _sf2, combined_nonce2, _salt2) = run_step1(client_nonce);

        // Server nonces must be cryptographically random and never static.
        assert!(combined_nonce1.starts_with(client_nonce));
        assert!(combined_nonce1.len() > client_nonce.len() + 16);
        assert!(!combined_nonce1.contains("aeromq_srv_nonce_99"));
        assert_ne!(
            combined_nonce1, combined_nonce2,
            "consecutive SCRAM handshakes must generate distinct random server nonces"
        );

        // Complete step 2 with valid proof
        let password = "alice-strong-pw";
        let mut salted_pw = [0u8; 32];
        let decoded_salt = BASE64.decode(&salt_b64).unwrap();
        assert_eq!(decoded_salt.len(), SCRAM_SALT_LEN);
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(SCRAM_DEFAULT_ITERATIONS).unwrap(),
            &decoded_salt,
            password.as_bytes(),
            &mut salted_pw,
        );
        let client_key = hmac::sign(&Key::new(HMAC_SHA256, &salted_pw), b"Client Key");
        let stored_key = digest(&SHA256, client_key.as_ref());

        let client_final_without_proof = format!("c=biws,r={combined_nonce1}");
        let client_first_bare = format!("n=alice,r={client_nonce}");
        let auth_message = format!("{client_first_bare},{server_first_str},{client_final_without_proof}");

        let client_sig = hmac::sign(
            &Key::new(HMAC_SHA256, stored_key.as_ref()),
            auth_message.as_bytes(),
        );

        let mut client_proof = [0u8; 32];
        for i in 0..32 {
            client_proof[i] = client_key.as_ref()[i] ^ client_sig.as_ref()[i];
        }
        let proof_b64 = BASE64.encode(client_proof);
        let client_final = format!("{client_final_without_proof},p={proof_b64}");

        let mut w2 = Wr::new(false);
        w2.bytes(client_final.as_bytes());
        let resp2 = handle_sasl_authenticate_with_store(1, 202, &w2.finish(), &mut state1, &cfg, &store).unwrap();

        let err2 = i16::from_be_bytes([resp2[4], resp2[5]]);
        assert_eq!(err2, ERR_NONE);
        assert!(state1.is_authenticated());
        assert_eq!(state1.authenticated_user(), Some("alice"));
    }
}

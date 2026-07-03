//! Dashboard auth: Argon2 hashing, in-memory session tokens, cookie helpers.

use anyhow::{anyhow, Result};
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use axum::http::HeaderMap;
use rand::RngCore;
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const COOKIE: &str = "ss_session";
const MAX_AGE_SECS: i64 = 7 * 24 * 3600;

/// Window in which failures accumulate toward the threshold.
const LOCKOUT_WINDOW: Duration = Duration::from_secs(15 * 60);
/// Failures within one window that trigger a lockout.
const LOCKOUT_THRESHOLD: u32 = 5;
/// How long a locked-out IP stays locked.
const LOCKOUT_DURATION: Duration = Duration::from_secs(15 * 60);

struct Attempt {
    count: u32,
    window_start: Instant,
    /// If set and in the future, locked out until then.
    locked_until: Option<Instant>,
}

/// Fixed-window per-IP lockout shared by `/api/login` and `/api/setup`.
/// The IP must be the connection's peer address, never a client header.
/// In-memory and unbounded: no eviction (attacker-IP set on a single-user box
/// is small).
#[derive(Default)]
pub struct Lockout {
    attempts: Mutex<HashMap<IpAddr, Attempt>>,
}

impl Lockout {
    pub fn new() -> Self {
        Self::default()
    }

    /// Seconds until `ip` may retry (rounded up, >= 1), or `None` if not locked.
    pub fn retry_after(&self, ip: IpAddr) -> Option<u64> {
        self.retry_after_at(ip, Instant::now())
    }

    pub fn record_failure(&self, ip: IpAddr) {
        self.record_failure_at(ip, Instant::now());
    }

    /// Clear `ip`'s failure state on success.
    pub fn record_success(&self, ip: IpAddr) {
        self.attempts.lock().unwrap().remove(&ip);
    }

    fn retry_after_at(&self, ip: IpAddr, now: Instant) -> Option<u64> {
        let map = self.attempts.lock().unwrap();
        let entry = map.get(&ip)?;
        let remaining = entry.locked_until?.checked_duration_since(now)?;
        // round up: never tell a client to retry too early
        Some(remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0))
    }

    fn record_failure_at(&self, ip: IpAddr, now: Instant) {
        let mut map = self.attempts.lock().unwrap();
        let entry = map.entry(ip).or_insert(Attempt {
            count: 0,
            window_start: now,
            locked_until: None,
        });
        if let Some(until) = entry.locked_until {
            if now < until {
                // already locked; don't let stray failures extend it
                return;
            }
            // prior lockout expired: fresh window
            entry.count = 0;
            entry.window_start = now;
            entry.locked_until = None;
        } else if now.saturating_duration_since(entry.window_start) >= LOCKOUT_WINDOW {
            // window elapsed without a lockout: start over
            entry.count = 0;
            entry.window_start = now;
        }
        entry.count += 1;
        if entry.count >= LOCKOUT_THRESHOLD {
            entry.locked_until = Some(now + LOCKOUT_DURATION);
        }
    }
}

/// In-memory set of valid session tokens; forgotten on restart.
#[derive(Default)]
pub struct Sessions {
    tokens: Mutex<HashSet<String>>,
}

impl Sessions {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn create(&self) -> String {
        let token = crate::config::random_token(32);
        self.tokens.lock().unwrap().insert(token.clone());
        token
    }
    pub fn is_valid(&self, token: &str) -> bool {
        self.tokens.lock().unwrap().contains(token)
    }
    pub fn revoke(&self, token: &str) {
        self.tokens.lock().unwrap().remove(token);
    }
}

pub fn hash_password(password: &str) -> Result<String> {
    let mut salt_bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut salt_bytes);
    let salt = SaltString::encode_b64(&salt_bytes).map_err(|e| anyhow!("salt: {e}"))?;
    let hash = Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| anyhow!("hash: {e}"))?;
    Ok(hash.to_string())
}

pub fn verify_password(hash: &str, password: &str) -> bool {
    match PasswordHash::new(hash) {
        Ok(parsed) => Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok(),
        Err(_) => false,
    }
}

pub fn token_from_headers(headers: &HeaderMap) -> Option<String> {
    let cookie = headers.get(axum::http::header::COOKIE)?.to_str().ok()?;
    for part in cookie.split(';') {
        let part = part.trim();
        if let Some(val) = part.strip_prefix(&format!("{COOKIE}=")) {
            return Some(val.to_string());
        }
    }
    None
}

pub fn set_cookie(token: &str, secure: bool) -> String {
    let mut c =
        format!("{COOKIE}={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age={MAX_AGE_SECS}");
    if secure {
        c.push_str("; Secure");
    }
    c
}

pub fn clear_cookie(secure: bool) -> String {
    let mut c = format!("{COOKIE}=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
    if secure {
        c.push_str("; Secure");
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::COOKIE as COOKIE_HEADER;
    use axum::http::HeaderMap;

    #[test]
    fn hash_verify_roundtrip() {
        let hash = hash_password("correct horse battery").unwrap();
        assert!(hash.starts_with("$argon2"));
        assert_ne!(hash, "correct horse battery");
        assert!(verify_password(&hash, "correct horse battery"));
        assert!(!verify_password(&hash, "wrong password"));
    }

    #[test]
    fn each_hash_uses_a_fresh_salt() {
        let a = hash_password("same-password").unwrap();
        let b = hash_password("same-password").unwrap();
        assert_ne!(
            a, b,
            "random salt should make identical passwords hash differently"
        );
        assert!(verify_password(&a, "same-password"));
        assert!(verify_password(&b, "same-password"));
    }

    #[test]
    fn verify_rejects_malformed_hash() {
        assert!(!verify_password("not-a-phc-hash", "whatever"));
        assert!(!verify_password("", "whatever"));
    }

    #[test]
    fn sessions_create_validate_revoke() {
        let s = Sessions::new();
        let token = s.create();
        assert!(!token.is_empty());
        assert!(s.is_valid(&token));
        assert!(!s.is_valid("some-other-token"));
        s.revoke(&token);
        assert!(!s.is_valid(&token));
        // revoking an unknown token is a no-op
        s.revoke("never-existed");
    }

    #[test]
    fn sessions_are_independent_tokens() {
        let s = Sessions::default();
        let a = s.create();
        let b = s.create();
        assert_ne!(a, b);
        s.revoke(&a);
        assert!(!s.is_valid(&a));
        assert!(s.is_valid(&b), "revoking one token must not affect others");
    }

    fn headers_with_cookie(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(COOKIE_HEADER, value.parse().unwrap());
        h
    }

    #[test]
    fn token_from_headers_parses_target_cookie() {
        let h = headers_with_cookie(&format!("{COOKIE}=abc123"));
        assert_eq!(token_from_headers(&h).as_deref(), Some("abc123"));
    }

    #[test]
    fn token_from_headers_among_other_cookies() {
        let h = headers_with_cookie(&format!("theme=dark; {COOKIE}=xyz; lang=en"));
        assert_eq!(token_from_headers(&h).as_deref(), Some("xyz"));
    }

    #[test]
    fn token_from_headers_absent_or_missing_header() {
        let h = headers_with_cookie("theme=dark; lang=en");
        assert_eq!(token_from_headers(&h), None);
        assert_eq!(token_from_headers(&HeaderMap::new()), None);
    }

    #[test]
    fn set_cookie_flags_and_secure_toggle() {
        let insecure = set_cookie("tok", false);
        assert!(insecure.contains(&format!("{COOKIE}=tok")));
        assert!(insecure.contains("HttpOnly"));
        assert!(insecure.contains("SameSite=Strict"));
        assert!(insecure.contains(&format!("Max-Age={MAX_AGE_SECS}")));
        assert!(!insecure.contains("Secure"));

        let secure = set_cookie("tok", true);
        assert!(secure.contains("; Secure"));
    }

    #[test]
    fn clear_cookie_expires_immediately() {
        let c = clear_cookie(true);
        assert!(c.contains(&format!("{COOKIE}=;")));
        assert!(c.contains("Max-Age=0"));
        assert!(c.contains("; Secure"));
        assert!(!clear_cookie(false).contains("Secure"));
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn lockout_triggers_after_threshold_failures() {
        let l = Lockout::new();
        let addr = ip("1.2.3.4");
        let t0 = Instant::now();

        assert_eq!(l.retry_after_at(addr, t0), None);
        // first four stay under threshold
        for _ in 0..LOCKOUT_THRESHOLD - 1 {
            l.record_failure_at(addr, t0);
            assert_eq!(l.retry_after_at(addr, t0), None, "not yet locked");
        }
        // fifth crosses it
        l.record_failure_at(addr, t0);
        let ra = l.retry_after_at(addr, t0).expect("locked out");
        assert!(
            ra > 0 && ra <= LOCKOUT_DURATION.as_secs(),
            "sensible retry-after: {ra}"
        );
    }

    #[test]
    fn success_resets_the_counter() {
        let l = Lockout::new();
        let addr = ip("1.2.3.4");
        let t0 = Instant::now();
        for _ in 0..LOCKOUT_THRESHOLD - 1 {
            l.record_failure_at(addr, t0);
        }
        l.record_success(addr);
        // counter cleared: fresh burst stays under
        for _ in 0..LOCKOUT_THRESHOLD - 1 {
            l.record_failure_at(addr, t0);
        }
        assert_eq!(l.retry_after_at(addr, t0), None);
    }

    #[test]
    fn window_expiry_resets_the_counter() {
        let l = Lockout::new();
        let addr = ip("1.2.3.4");
        let t0 = Instant::now();
        for _ in 0..LOCKOUT_THRESHOLD - 1 {
            l.record_failure_at(addr, t0);
        }
        // window elapsed: counting fresh
        let later = t0 + LOCKOUT_WINDOW + Duration::from_secs(1);
        for _ in 0..LOCKOUT_THRESHOLD - 1 {
            l.record_failure_at(addr, later);
        }
        assert_eq!(l.retry_after_at(addr, later), None);
    }

    #[test]
    fn lockout_lifts_after_its_duration() {
        let l = Lockout::new();
        let addr = ip("1.2.3.4");
        let t0 = Instant::now();
        for _ in 0..LOCKOUT_THRESHOLD {
            l.record_failure_at(addr, t0);
        }
        assert!(l.retry_after_at(addr, t0).is_some());
        let after = t0 + LOCKOUT_DURATION + Duration::from_secs(1);
        assert_eq!(
            l.retry_after_at(addr, after),
            None,
            "lock lifts after its duration"
        );
    }

    #[test]
    fn lockout_is_per_ip() {
        let l = Lockout::new();
        let a = ip("1.1.1.1");
        let b = ip("2.2.2.2");
        let t0 = Instant::now();
        for _ in 0..LOCKOUT_THRESHOLD {
            l.record_failure_at(a, t0);
        }
        assert!(l.retry_after_at(a, t0).is_some());
        assert_eq!(l.retry_after_at(b, t0), None, "another IP is unaffected");
    }
}

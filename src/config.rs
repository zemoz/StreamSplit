//! On-disk TOML config. Single source of truth; written `0600` because it holds
//! plaintext stream keys.

use anyhow::{Context, Result};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub ingest: IngestConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub outputs: Vec<OutputConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_server_bind")]
    pub bind: String,
    #[serde(default = "default_server_port")]
    pub port: u16,
    /// Serve over HTTPS; with no cert/key supplied, a self-signed one is cached
    /// next to the config.
    #[serde(default = "default_true")]
    pub tls: bool,
    /// User cert (PEM); empty = self-signed.
    #[serde(default)]
    pub tls_cert: String,
    #[serde(default)]
    pub tls_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestConfig {
    #[serde(default = "default_ingest_bind")]
    pub bind: String,
    #[serde(default = "default_ingest_port")]
    pub port: u16,
    /// RTMP app OBS connects to (rtmp://host/<app>).
    #[serde(default = "default_app")]
    pub app: String,
    /// Secret OBS sends as its stream key.
    #[serde(default)]
    pub key: String,
    /// IP allowlist; off by default.
    #[serde(default)]
    pub allowlist_enabled: bool,
    /// Each entry is an IP (`1.2.3.4`) or CIDR (`1.2.3.0/24`, `2001:db8::/32`).
    #[serde(default)]
    pub allowlist: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Argon2 PHC hash of the admin password. Empty until first-run setup.
    #[serde(default)]
    pub password_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputConfig {
    pub id: String,
    pub name: String,
    /// Server URL, e.g. `rtmp://a.rtmp.youtube.com/live2` or an `rtmps://` URL.
    pub url: String,
    /// Platform stream key.
    pub key: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Preset id this output was created from, or "custom".
    #[serde(default)]
    pub preset: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: default_server_bind(),
            port: default_server_port(),
            tls: true,
            tls_cert: String::new(),
            tls_key: String::new(),
        }
    }
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            bind: default_ingest_bind(),
            port: default_ingest_port(),
            app: default_app(),
            key: String::new(),
            allowlist_enabled: false,
            allowlist: Vec::new(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            ingest: IngestConfig::default(),
            auth: AuthConfig::default(),
            outputs: Vec::new(),
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_server_bind() -> String {
    "0.0.0.0".into()
}
fn default_server_port() -> u16 {
    8443
}
fn default_ingest_bind() -> String {
    "0.0.0.0".into()
}
fn default_ingest_port() -> u16 {
    1935
}
fn default_app() -> String {
    "live".into()
}

impl Config {
    /// Load config, or create a fresh one (random ingest key) if absent.
    pub fn load_or_init(path: &Path) -> Result<Self> {
        if path.exists() {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("reading config {}", path.display()))?;
            let cfg: Config = toml::from_str(&text)
                .with_context(|| format!("parsing config {}", path.display()))?;
            Ok(cfg)
        } else {
            let mut cfg = Config::default();
            cfg.ingest.key = random_token(20);
            cfg.save(path)?;
            Ok(cfg)
        }
    }

    /// Atomically persist the config with `0600` permissions.
    pub fn save(&self, path: &Path) -> Result<()> {
        let text = toml::to_string_pretty(self).context("serializing config")?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).ok();
            }
        }
        let tmp = tmp_sibling(path);
        std::fs::write(&tmp, text.as_bytes())
            .with_context(|| format!("writing {}", tmp.display()))?;
        set_owner_only(&tmp)?;
        std::fs::rename(&tmp, path).with_context(|| format!("renaming into {}", path.display()))?;
        set_owner_only(path)?;
        Ok(())
    }

    pub fn output_mut(&mut self, id: &str) -> Option<&mut OutputConfig> {
        self.outputs.iter_mut().find(|o| o.id == id)
    }

    /// Reset `path` to first-run defaults (fresh key, no password, no outputs).
    /// Any existing file is renamed to a timestamped `.bak` (0600, never
    /// clobbered) first; a failed backup aborts before writing. Returns the
    /// backup path, or `None` on a fresh path.
    pub fn restore_defaults(path: &Path) -> Result<Option<PathBuf>> {
        restore_defaults_with_stamp(path, &utc_timestamp(std::time::SystemTime::now()))
    }
}

/// [`Config::restore_defaults`] with an injectable timestamp for tests.
fn restore_defaults_with_stamp(path: &Path, stamp: &str) -> Result<Option<PathBuf>> {
    let backup = if path.exists() {
        let backup = backup_path(path, stamp);
        if backup.exists() {
            anyhow::bail!(
                "backup {} already exists; refusing to overwrite",
                backup.display()
            );
        }
        // rename first: bail before touching the original
        std::fs::rename(path, &backup)
            .with_context(|| format!("backing up {} to {}", path.display(), backup.display()))?;
        set_owner_only(&backup)?;
        Some(backup)
    } else {
        None
    };

    let mut cfg = Config::default();
    cfg.ingest.key = random_token(20);
    cfg.save(path)?;
    Ok(backup)
}

/// `<path>.<stamp>.bak`, e.g. `streamsplit.toml.20260701T120000Z.bak`.
fn backup_path(path: &Path, stamp: &str) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".{stamp}.bak"));
    path.with_file_name(name)
}

/// Wall-clock instant as compact UTC `YYYYMMDDTHHMMSSZ` (no date crate).
fn utc_timestamp(t: std::time::SystemTime) -> String {
    let secs = t
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let tod = secs % 86_400;
    let (hh, mm, ss) = (tod / 3600, (tod % 3600) / 60, tod % 60);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}Z")
}

/// Days since Unix epoch -> `(year, month, day)`. Howard Hinnant's
/// `civil_from_days` algorithm.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn tmp_sibling(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    path.with_file_name(name)
}

#[cfg(unix)]
fn set_owner_only(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let perms = std::fs::Permissions::from_mode(0o600);
    std::fs::set_permissions(path, perms)
        .with_context(|| format!("chmod 0600 {}", path.display()))?;
    Ok(())
}

#[cfg(not(unix))]
fn set_owner_only(_path: &Path) -> Result<()> {
    Ok(())
}

/// Random hex token (ingest key, output/session ids).
pub fn random_token(bytes: usize) -> String {
    let mut rng = rand::thread_rng();
    (0..bytes)
        .map(|_| format!("{:02x}", rng.gen::<u8>()))
        .collect()
}

/// True if `ip` matches any allowlist entry (bare IP or `addr/prefixlen` CIDR).
pub fn ip_allowed(ip: IpAddr, allowlist: &[String]) -> bool {
    allowlist.iter().any(|entry| match_entry(ip, entry.trim()))
}

fn match_entry(ip: IpAddr, entry: &str) -> bool {
    if let Some((net, prefix)) = entry.split_once('/') {
        let Ok(prefix) = prefix.parse::<u32>() else {
            return false;
        };
        let Ok(net) = net.parse::<IpAddr>() else {
            return false;
        };
        cidr_contains(net, prefix, ip)
    } else {
        match entry.parse::<IpAddr>() {
            Ok(addr) => addr == ip,
            Err(_) => false,
        }
    }
}

fn cidr_contains(net: IpAddr, prefix: u32, ip: IpAddr) -> bool {
    match (net, ip) {
        (IpAddr::V4(net), IpAddr::V4(ip)) => {
            if prefix > 32 {
                return false;
            }
            let mask: u32 = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            (u32::from(net) & mask) == (u32::from(ip) & mask)
        }
        (IpAddr::V6(net), IpAddr::V6(ip)) => {
            if prefix > 128 {
                return false;
            }
            let mask: u128 = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            (u128::from(net) & mask) == (u128::from(ip) & mask)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn allowlist_exact_and_cidr_v4() {
        let list = vec!["203.0.113.7".to_string(), "10.0.0.0/8".to_string()];
        assert!(ip_allowed(ip("203.0.113.7"), &list));
        assert!(!ip_allowed(ip("203.0.113.8"), &list));
        assert!(ip_allowed(ip("10.5.6.7"), &list));
        assert!(!ip_allowed(ip("11.0.0.1"), &list));
    }

    #[test]
    fn allowlist_cidr_v6_and_mixed_family() {
        let list = vec!["2001:db8::/32".to_string()];
        assert!(ip_allowed(ip("2001:db8::1"), &list));
        assert!(!ip_allowed(ip("2001:dba::1"), &list));
        // v4 address never matches a v6 entry
        assert!(!ip_allowed(ip("203.0.113.7"), &list));
    }

    #[test]
    fn allowlist_zero_prefix_matches_all() {
        let list = vec!["0.0.0.0/0".to_string()];
        assert!(ip_allowed(ip("8.8.8.8"), &list));
    }

    #[test]
    fn random_token_has_expected_length() {
        assert_eq!(random_token(20).len(), 40); // 2 hex chars per byte
        assert_ne!(random_token(16), random_token(16));
    }

    #[test]
    fn allowlist_rejects_malformed_entries() {
        // malformed entries fail closed
        assert!(!ip_allowed(
            ip("10.0.0.1"),
            &["10.0.0.0/notanum".to_string()]
        ));
        assert!(!ip_allowed(ip("10.0.0.1"), &["not-an-ip/8".to_string()]));
        assert!(!ip_allowed(ip("10.0.0.1"), &["garbage".to_string()]));
        // Prefix wider than the address family is rejected.
        assert!(!ip_allowed(ip("10.0.0.1"), &["10.0.0.0/33".to_string()]));
        assert!(!ip_allowed(
            ip("2001:db8::1"),
            &["2001:db8::/129".to_string()]
        ));
    }

    #[test]
    fn allowlist_entries_are_trimmed() {
        assert!(ip_allowed(ip("10.0.0.1"), &["  10.0.0.1  ".to_string()]));
    }

    #[test]
    fn empty_allowlist_matches_nothing() {
        assert!(!ip_allowed(ip("10.0.0.1"), &[]));
    }

    #[test]
    fn defaults_are_sensible() {
        let c = Config::default();
        assert_eq!(c.server.port, 8443);
        assert!(c.server.tls);
        assert_eq!(c.ingest.port, 1935);
        assert_eq!(c.ingest.app, "live");
        assert!(!c.ingest.allowlist_enabled);
        assert!(c.outputs.is_empty());
        assert!(c.auth.password_hash.is_empty());
    }

    #[test]
    fn load_or_init_creates_file_with_key_and_0600_perms() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        assert!(!path.exists());

        let cfg = Config::load_or_init(&path).unwrap();
        assert!(path.exists(), "config file should be created on first run");
        assert_eq!(cfg.ingest.key.len(), 40, "a random ingest key is generated");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(
                mode & 0o777,
                0o600,
                "config must be owner-only (holds secrets)"
            );
        }
    }

    #[test]
    fn load_or_init_reads_back_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");

        let first = Config::load_or_init(&path).unwrap();
        // second call reads the same key, not a new one
        let second = Config::load_or_init(&path).unwrap();
        assert_eq!(first.ingest.key, second.ingest.key);
    }

    #[test]
    fn save_then_load_roundtrips_outputs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        let mut cfg = Config::default();
        cfg.ingest.key = "ingestkey".into();
        cfg.auth.password_hash = "$argon2id$hash".into();
        cfg.outputs.push(OutputConfig {
            id: "abc123".into(),
            name: "YouTube".into(),
            url: "rtmps://a.rtmps.youtube.com:443/live2".into(),
            key: "yt-key".into(),
            enabled: true,
            preset: "youtube".into(),
        });
        cfg.save(&path).unwrap();

        let loaded = Config::load_or_init(&path).unwrap();
        assert_eq!(loaded.ingest.key, "ingestkey");
        assert_eq!(loaded.auth.password_hash, "$argon2id$hash");
        assert_eq!(loaded.outputs.len(), 1);
        assert_eq!(loaded.outputs[0].id, "abc123");
        assert_eq!(
            loaded.outputs[0].url,
            "rtmps://a.rtmps.youtube.com:443/live2"
        );
        assert!(loaded.outputs[0].enabled);
    }

    #[test]
    fn parsing_applies_defaults_for_missing_sections() {
        // minimal file: serde defaults fill the rest
        let toml = r#"
            [ingest]
            key = "abc"
        "#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(cfg.ingest.key, "abc");
        assert_eq!(cfg.ingest.app, "live"); // default
        assert_eq!(cfg.server.port, 8443); // default
        assert!(cfg.server.tls); // default_true
    }

    #[test]
    fn parsing_rejects_invalid_toml() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.toml");
        std::fs::write(&path, "this is = = not valid toml").unwrap();
        assert!(Config::load_or_init(&path).is_err());
    }

    #[test]
    fn output_mut_finds_by_id() {
        let mut cfg = Config::default();
        cfg.outputs.push(OutputConfig {
            id: "keep".into(),
            name: "n".into(),
            url: "rtmp://h/a".into(),
            key: "k".into(),
            enabled: true,
            preset: "custom".into(),
        });
        assert!(cfg.output_mut("keep").is_some());
        assert!(cfg.output_mut("missing").is_none());
        cfg.output_mut("keep").unwrap().name = "renamed".into();
        assert_eq!(cfg.outputs[0].name, "renamed");
    }

    #[test]
    fn tmp_sibling_appends_suffix_next_to_target() {
        let p = tmp_sibling(Path::new("/etc/streamsplit.toml"));
        assert_eq!(p, PathBuf::from("/etc/streamsplit.toml.tmp"));
    }

    #[test]
    fn utc_timestamp_formats_known_epochs() {
        use std::time::{Duration, UNIX_EPOCH};
        assert_eq!(utc_timestamp(UNIX_EPOCH), "19700101T000000Z");
        // 1e9 seconds after the epoch is 2001-09-09T01:46:40Z.
        assert_eq!(
            utc_timestamp(UNIX_EPOCH + Duration::from_secs(1_000_000_000)),
            "20010909T014640Z"
        );
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn restore_defaults_fresh_path_writes_defaults_without_backup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        assert!(!path.exists());

        let backup = Config::restore_defaults(&path).unwrap();
        assert!(backup.is_none(), "no backup on a fresh path");
        assert!(path.exists());

        let cfg = Config::load_or_init(&path).unwrap();
        assert_eq!(cfg.ingest.key.len(), 40, "a fresh random ingest key");
        assert!(cfg.auth.password_hash.is_empty());
        assert!(cfg.outputs.is_empty());

        #[cfg(unix)]
        assert_eq!(mode_of(&path), 0o600, "written config is owner-only");
    }

    #[test]
    fn restore_defaults_backs_up_existing_and_writes_fresh() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");

        // seed a populated config
        let mut old = Config::default();
        old.ingest.key = "oldkey".into();
        old.auth.password_hash = "$argon2id$hash".into();
        old.outputs.push(OutputConfig {
            id: "out1".into(),
            name: "YT".into(),
            url: "rtmp://h/a".into(),
            key: "yt".into(),
            enabled: true,
            preset: "youtube".into(),
        });
        old.save(&path).unwrap();

        let stamp = "20260101T120000Z";
        let backup = restore_defaults_with_stamp(&path, stamp).unwrap().unwrap();
        assert_eq!(
            backup,
            path.with_file_name("streamsplit.toml.20260101T120000Z.bak")
        );

        // backup keeps old secrets/outputs
        let backed = Config::load_or_init(&backup).unwrap();
        assert_eq!(backed.ingest.key, "oldkey");
        assert_eq!(backed.auth.password_hash, "$argon2id$hash");
        assert_eq!(backed.outputs.len(), 1);

        // new file: fresh defaults, new key
        let fresh = Config::load_or_init(&path).unwrap();
        assert_eq!(fresh.ingest.key.len(), 40);
        assert_ne!(fresh.ingest.key, "oldkey");
        assert!(fresh.auth.password_hash.is_empty());
        assert!(fresh.outputs.is_empty());

        #[cfg(unix)]
        {
            assert_eq!(mode_of(&path), 0o600, "new config is owner-only");
            assert_eq!(mode_of(&backup), 0o600, "backup is owner-only");
        }
    }

    #[test]
    fn restore_defaults_never_clobbers_existing_backup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        std::fs::write(&path, "original = true\n").unwrap();

        let stamp = "20260101T000000Z";
        let backup = path.with_file_name("streamsplit.toml.20260101T000000Z.bak");
        std::fs::write(&backup, "prior backup\n").unwrap();

        let err = restore_defaults_with_stamp(&path, stamp).unwrap_err();
        assert!(
            err.to_string().contains("already exists"),
            "aborts on clobber"
        );

        // original and prior backup untouched
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "original = true\n",
            "original config left intact on abort"
        );
        assert_eq!(
            std::fs::read_to_string(&backup).unwrap(),
            "prior backup\n",
            "pre-existing backup not overwritten"
        );
    }
}

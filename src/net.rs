//! Output-client network plumbing: a TCP/TLS transport and a parsed RTMP URL.

use anyhow::{anyhow, Context, Result};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

/// Anything we can run the RTMP chunk protocol over.
pub trait IoStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> IoStream for T {}

/// A parsed `rtmp://` / `rtmps://` destination.
#[derive(Debug, Clone)]
pub struct RtmpUrl {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    /// App name (path after the host), used in `connect`.
    pub app: String,
    /// Full URL, sent verbatim as the connect `tcUrl`.
    pub tc_url: String,
}

impl RtmpUrl {
    pub fn parse(url: &str) -> Result<Self> {
        let url = url.trim();
        let (tls, rest) = if let Some(r) = url.strip_prefix("rtmps://") {
            (true, r)
        } else if let Some(r) = url.strip_prefix("rtmp://") {
            (false, r)
        } else {
            return Err(anyhow!("URL must start with rtmp:// or rtmps://"));
        };

        let (authority, path) = match rest.split_once('/') {
            Some((a, p)) => (a, p),
            None => (rest, ""),
        };
        if authority.is_empty() {
            return Err(anyhow!("missing host in URL"));
        }

        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) => {
                let port = p
                    .parse::<u16>()
                    .with_context(|| format!("invalid port `{p}`"))?;
                (h.to_string(), port)
            }
            None => (authority.to_string(), if tls { 443 } else { 1935 }),
        };

        let app = path.trim_matches('/').to_string();

        Ok(RtmpUrl {
            tls,
            host,
            port,
            app,
            tc_url: url.to_string(),
        })
    }
}

/// TLS connector trusting the webpki roots, plus any extra CA PEMs from
/// `STREAMSPLIT_EXTRA_CA_FILE` (for private RTMPS endpoints on an internal CA).
pub fn tls_connector() -> TlsConnector {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Ok(path) = std::env::var("STREAMSPLIT_EXTRA_CA_FILE") {
        match std::fs::read(&path) {
            Ok(pem) => {
                let mut rd = std::io::BufReader::new(&pem[..]);
                let mut added = 0;
                for cert in CertificateDer::pem_reader_iter(&mut rd).flatten() {
                    if roots.add(cert).is_ok() {
                        added += 1;
                    }
                }
                tracing::info!("loaded {added} extra CA certificate(s) from {path}");
            }
            Err(e) => tracing::warn!("could not read STREAMSPLIT_EXTRA_CA_FILE {path}: {e}"),
        }
    }

    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsConnector::from(Arc::new(config))
}

/// Open a transport to the destination, upgrading to TLS for `rtmps://`.
pub async fn connect(url: &RtmpUrl, connector: &TlsConnector) -> Result<Box<dyn IoStream>> {
    let tcp = TcpStream::connect((url.host.as_str(), url.port))
        .await
        .with_context(|| format!("tcp connect to {}:{}", url.host, url.port))?;
    tcp.set_nodelay(true).ok();
    if url.tls {
        let server_name = ServerName::try_from(url.host.clone())
            .map_err(|_| anyhow!("invalid TLS server name `{}`", url.host))?;
        let stream = connector
            .connect(server_name, tcp)
            .await
            .context("TLS handshake")?;
        Ok(Box::new(stream))
    } else {
        Ok(Box::new(tcp))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_rtmp_default_port() {
        let u = RtmpUrl::parse("rtmp://live.twitch.tv/app").unwrap();
        assert!(!u.tls);
        assert_eq!(u.host, "live.twitch.tv");
        assert_eq!(u.port, 1935);
        assert_eq!(u.app, "app");
        assert_eq!(u.tc_url, "rtmp://live.twitch.tv/app");
    }

    #[test]
    fn parse_rtmps_default_port_and_explicit() {
        let u = RtmpUrl::parse("rtmps://a.rtmps.youtube.com/live2").unwrap();
        assert!(u.tls);
        assert_eq!(u.port, 443);
        assert_eq!(u.app, "live2");

        let u = RtmpUrl::parse("rtmps://global-live.kick.com:443/app").unwrap();
        assert!(u.tls);
        assert_eq!(u.port, 443);
        assert_eq!(u.app, "app");
    }

    #[test]
    fn parse_multi_segment_app_and_trailing_slash() {
        let u = RtmpUrl::parse("rtmps://live-api-s.facebook.com:443/rtmp/").unwrap();
        assert_eq!(u.app, "rtmp");
        let u = RtmpUrl::parse("rtmp://h/a/b").unwrap();
        assert_eq!(u.app, "a/b");
    }

    #[test]
    fn parse_rejects_bad_scheme_and_port() {
        assert!(RtmpUrl::parse("http://x/y").is_err());
        assert!(RtmpUrl::parse("rtmp://host:notaport/app").is_err());
        assert!(RtmpUrl::parse("rtmp:///app").is_err());
    }

    #[test]
    fn parse_trims_whitespace_and_handles_no_path() {
        let u = RtmpUrl::parse("  rtmp://host.example  ").unwrap();
        assert_eq!(u.host, "host.example");
        assert_eq!(u.app, ""); // no path segment
        assert_eq!(u.port, 1935);
    }

    // Env var is process-global: serialize tests that touch it.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn tls_connector_builds_without_extra_ca() {
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::remove_var("STREAMSPLIT_EXTRA_CA_FILE");
        let _connector = tls_connector(); // must not panic
    }

    #[test]
    fn tls_connector_loads_and_tolerates_extra_ca_file() {
        let _guard = ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("extra-ca.pem");
        let cert =
            rcgen::generate_simple_self_signed(vec!["internal.example".to_string()]).unwrap();
        std::fs::write(&ca_path, cert.cert.pem()).unwrap();

        std::env::set_var("STREAMSPLIT_EXTRA_CA_FILE", &ca_path);
        let _ok = tls_connector(); // PEM-loading branch

        // missing file: read-error (warn) branch
        std::env::set_var(
            "STREAMSPLIT_EXTRA_CA_FILE",
            dir.path().join("does-not-exist.pem"),
        );
        let _missing = tls_connector();

        std::env::remove_var("STREAMSPLIT_EXTRA_CA_FILE");
    }

    #[tokio::test]
    async fn connect_fails_for_refused_tcp() {
        // nothing listening on port 1: must error, not hang
        let url = RtmpUrl::parse("rtmp://127.0.0.1:1/live").unwrap();
        let connector = {
            let _guard = ENV_LOCK.lock().unwrap();
            std::env::remove_var("STREAMSPLIT_EXTRA_CA_FILE");
            tls_connector()
        };
        assert!(connect(&url, &connector).await.is_err());
    }
}

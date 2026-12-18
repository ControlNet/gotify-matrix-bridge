//! Both outbound channels (Matrix HTTPS and Gotify WSS) offer the
//! post-quantum hybrid key exchange first.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;

use matrix_sdk::reqwest;
use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{
    ClientConfig, NamedGroup, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
};
use tokio_tungstenite::{client_async_tls_with_config, Connector};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// A local TLS 1.3 server with a self-signed certificate for `localhost` that
/// supports X25519 and X25519MLKEM768, listing X25519 first. A rustls server
/// takes the first group in the client's order, so the negotiated group shows
/// what the client prefers.
struct TestServer {
    certificate: CertificateDer<'static>,
    config: Arc<ServerConfig>,
    listener: TcpListener,
    address: SocketAddr,
}

impl TestServer {
    fn start() -> TestResult<Self> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
        let certificate = certified.cert.der().clone();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            certified.signing_key.serialize_der(),
        ));
        let provider = CryptoProvider {
            kx_groups: vec![kx_group::X25519, kx_group::X25519MLKEM768],
            ..default_provider()
        };
        let config = Arc::new(
            ServerConfig::builder_with_provider(Arc::new(provider))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .with_no_client_auth()
                .with_single_cert(vec![certificate.clone()], key)?,
        );
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        Ok(Self {
            certificate,
            config,
            listener,
            address,
        })
    }
}

#[tokio::test]
async fn matrix_https_requests_negotiate_x25519mlkem768() -> TestResult {
    // Given: the local TLS test server answering one plain HTTP request.
    let TestServer {
        certificate,
        config,
        listener,
        address,
    } = TestServer::start()?;
    let server = std::thread::spawn(move || -> TestResult<Option<NamedGroup>> {
        let (tcp, _) = listener.accept()?;
        let mut tls = StreamOwned::new(ServerConnection::new(config)?, tcp);
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        while !request.ends_with(b"\r\n\r\n") {
            let read = tls.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
        }
        tls.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")?;
        tls.conn.send_close_notify();
        tls.flush()?;
        Ok(tls
            .conn
            .negotiated_key_exchange_group()
            .map(SupportedKxGroup::name))
    });

    // When: the reqwest client that matrix-sdk uses, trusting only the test
    // certificate and bypassing any configured proxy, sends a request.
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([reqwest::Certificate::from_der(&certificate)?])
        .resolve("localhost", address)
        .build()?;
    let response = client
        .get(format!("https://localhost:{}/", address.port()))
        .send()
        .await?;

    // Then: the server saw the handshake use X25519MLKEM768.
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
    let group = server.join().map_err(|_| "TLS test server panicked")??;
    assert_eq!(group, Some(NamedGroup::X25519MLKEM768));
    Ok(())
}

#[tokio::test]
async fn gotify_wss_stream_negotiates_x25519mlkem768() -> TestResult {
    // Given: the local TLS test server accepting one WebSocket upgrade, and
    // aws-lc-rs installed as the process default provider, as main() does.
    let _ = default_provider().install_default();
    let TestServer {
        certificate,
        config,
        listener,
        address,
    } = TestServer::start()?;
    let server = std::thread::spawn(move || -> TestResult<Option<NamedGroup>> {
        let (tcp, _) = listener.accept()?;
        let tls = StreamOwned::new(ServerConnection::new(config)?, tcp);
        let mut websocket = tokio_tungstenite::tungstenite::accept(tls)?;
        let group = websocket
            .get_ref()
            .conn
            .negotiated_key_exchange_group()
            .map(SupportedKxGroup::name);
        websocket.close(None)?;
        Ok(group)
    });

    // When: a tokio-tungstenite client whose rustls config comes from the
    // process-default provider (what its own `ClientConfig::builder()` call
    // uses for `connect_async`), trusting only the test certificate, opens
    // the stream.
    let mut roots = RootCertStore::empty();
    roots.add(certificate)?;
    let provider = CryptoProvider::get_default().ok_or("no default CryptoProvider")?;
    let client_config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(address).await?;
    let (mut websocket, response) = client_async_tls_with_config(
        format!("wss://localhost:{}/stream?token=test", address.port()),
        tcp,
        None,
        Some(Connector::Rustls(Arc::new(client_config))),
    )
    .await?;

    // Then: the upgrade succeeded and the server saw X25519MLKEM768.
    assert_eq!(
        response.status(),
        tokio_tungstenite::tungstenite::http::StatusCode::SWITCHING_PROTOCOLS
    );
    let group = tokio::task::spawn_blocking(move || server.join())
        .await?
        .map_err(|_| "TLS test server panicked")??;
    websocket.close(None).await.ok();
    assert_eq!(group, Some(NamedGroup::X25519MLKEM768));
    Ok(())
}

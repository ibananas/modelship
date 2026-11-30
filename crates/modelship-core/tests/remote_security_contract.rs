use std::error::Error;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use ed25519_dalek::{Signature, Signer as _, SigningKey, Verifier as _};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use url::Url;
use x509_parser::parse_x509_certificate;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

fn decode_hex(value: &str) -> TestResult<Vec<u8>> {
    if !value.len().is_multiple_of(2) {
        return Err("hex value has an odd length".into());
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let text = std::str::from_utf8(pair)?;
            Ok(u8::from_str_radix(text, 16)?)
        })
        .collect()
}

fn fixed_bytes<const N: usize>(value: &str) -> TestResult<[u8; N]> {
    Ok(decode_hex(value)?
        .try_into()
        .map_err(|_| format!("expected {N} bytes"))?)
}

#[test]
fn ed25519_identity_vectors_match_the_frozen_contract() -> TestResult {
    let contract: Value = serde_json::from_str(include_str!(
        "../../../docs/contracts/remote-identity-v1.json"
    ))?;
    let vectors = contract["test_vectors"]
        .as_array()
        .ok_or("identity test_vectors must be an array")?;
    assert_eq!(vectors.len(), 2);

    for vector in vectors {
        let seed = fixed_bytes::<32>(
            vector["test_only_private_seed_hex"]
                .as_str()
                .ok_or("missing private seed")?,
        )?;
        let expected_public = fixed_bytes::<32>(
            vector["public_key_hex"]
                .as_str()
                .ok_or("missing public key")?,
        )?;
        let message = decode_hex(
            vector["message_hex"]
                .as_str()
                .ok_or("missing framed message")?,
        )?;
        let expected_signature = Signature::from_slice(&decode_hex(
            vector["signature_hex"]
                .as_str()
                .ok_or("missing signature")?,
        )?)?;

        let signing_key = SigningKey::from_bytes(&seed);
        let verifying_key = signing_key.verifying_key();
        assert_eq!(verifying_key.to_bytes(), expected_public);
        assert_eq!(signing_key.sign(&message), expected_signature);
        verifying_key.verify(&message, &expected_signature)?;

        let node_id = format!("node_{:x}", Sha256::digest(expected_public));
        assert_eq!(
            vector["node_id"].as_str().ok_or("missing node ID")?,
            node_id
        );
        assert_eq!(
            vector["message_sha256"]
                .as_str()
                .ok_or("missing message digest")?,
            format!("{:x}", Sha256::digest(&message))
        );
    }
    Ok(())
}

fn spki_sha256(certificate: &CertificateDer<'_>) -> io::Result<[u8; 32]> {
    let (_, parsed) = parse_x509_certificate(certificate.as_ref())
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    Ok(Sha256::digest(parsed.tbs_certificate.subject_pki.raw).into())
}

fn tls_server() -> TestResult<(CertificateDer<'static>, Arc<ServerConfig>, [u8; 32])> {
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(vec!["localhost".to_owned()])?;
    let certificate = cert.der().clone();
    let private_key = PrivatePkcs8KeyDer::from(signing_key.serialize_der());
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.clone()], private_key.into())?;
    let spki = spki_sha256(&certificate)?;
    Ok((certificate, Arc::new(config), spki))
}

async fn send_credential_after_spki(
    address: std::net::SocketAddr,
    config: Arc<ClientConfig>,
    expected_spki: [u8; 32],
    credential: &[u8],
) -> io::Result<bool> {
    let tcp = TcpStream::connect(address).await?;
    let server_name = ServerName::try_from("localhost".to_owned())
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let mut tls = TlsConnector::from(config).connect(server_name, tcp).await?;
    let certificate = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "peer sent no certificate"))?;
    let actual_spki = spki_sha256(certificate)?;
    if !bool::from(actual_spki.ct_eq(&expected_spki)) {
        return Ok(false);
    }
    tls.write_all(credential).await?;
    tls.shutdown().await?;
    Ok(true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_tls_connection_gates_credentials_on_the_actual_peer_spki() -> TestResult {
    let (certificate_a, server_a, spki_a) = tls_server()?;
    let (certificate_b, server_b, spki_b) = tls_server()?;
    assert_ne!(spki_a, spki_b);

    let mut roots = RootCertStore::empty();
    roots.add(certificate_a)?;
    roots.add(certificate_b)?;
    let client = Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );

    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let mut received = Vec::new();
        for config in [server_a, server_b] {
            let (tcp, _) = listener.accept().await?;
            let mut tls = TlsAcceptor::from(config).accept(tcp).await?;
            let mut bytes = Vec::new();
            let read_result = timeout(Duration::from_secs(2), tls.read_to_end(&mut bytes)).await?;
            if let Err(error) = read_result
                && error.kind() != io::ErrorKind::UnexpectedEof
            {
                return Err(error.into());
            }
            received.push(bytes);
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(received)
    });

    let credential = b"Authorization: Bearer test-only-token\r\n\r\n";
    assert!(send_credential_after_spki(address, Arc::clone(&client), spki_a, credential).await?);
    assert!(!send_credential_after_spki(address, Arc::clone(&client), spki_a, credential).await?);
    let received = server.await??;
    assert_eq!(received, [credential.as_slice(), &[]]);

    let mut random_token = [0_u8; 32];
    getrandom::fill(&mut random_token)?;
    assert_eq!(
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(random_token)
            .len(),
        43
    );
    assert_eq!(Url::parse("https://models.example.com")?.scheme(), "https");
    assert!(!webpki_roots::TLS_SERVER_ROOTS.is_empty());
    Ok(())
}

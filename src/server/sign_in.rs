//! What happens before the first statement of a client: encryption, and who may connect.
//!
//! As long as no user has a password, clients on the same machine get in without one, and others don't get in at all.
//! With the first password, all need one.

use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;

use futures::{Sink, SinkExt};
use pgwire::api::auth::sasl::scram::{
    ScramSecret, ScramServerAuth, ScramServerAuthWaitingForClientFinal,
};
use pgwire::api::auth::sasl::{SCRAM_SHA_256_METHOD, SCRAM_SHA_256_PLUS_METHOD};
use pgwire::api::{ClientInfo, METADATA_USER, PgWireConnectionState};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::startup::{Authentication, PasswordMessageFamily};
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;
use x509_cert::der::Decode;

use crate::sql::error::code;
use crate::sql::rights::Role;
use crate::sql::user::Decoy;
use crate::sql::{Database, USER};
use crate::types::Error;

/// Who can connect to a server, and how.
#[derive(Clone, Debug, Default)]
pub struct ServeOptions {
    /// Lets clients encrypt their connections. Those on other machines have to.
    pub tls: Option<Tls>,
    /// Lets all clients on the same machine in without a password, and nobody else. This is for when nobody knows a
    /// password any more.
    pub no_passwords: bool,
}

/// A certificate and its private key.
#[derive(Clone)]
pub struct Tls {
    pub(super) acceptor: TlsAcceptor,
    auth: ScramServerAuth,
    /// Whether clients can check that the server they talk to has this certificate.
    can_bind: bool,
}

impl Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Tls")
    }
}

impl Tls {
    /// Takes the text of two PEM files. The certificate can have others after it that lead to a known one.
    pub fn new(certificate: &[u8], key: &[u8]) -> Result<Self, Error> {
        let wrong = |what: &str, e: &dyn std::fmt::Display| {
            Error::Io(std::io::Error::other(format!("{what}: {e}")))
        };
        let certificates = CertificateDer::pem_slice_iter(certificate)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| wrong("can't read the certificate", &e))?;
        if certificates.is_empty() {
            return Err(wrong(
                "can't read the certificate",
                &"there is none in the file",
            ));
        }
        let can_bind = has_known_hash(&certificates[0]);
        let key = PrivateKeyDer::from_pem_slice(key)
            .map_err(|e| wrong("can't read the private key", &e))?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("the provider has what they need")
            .with_no_client_auth()
            .with_single_cert(certificates, key)
            .map_err(|e| wrong("can't use the certificate with this private key", &e))?;
        // Clients that start with TLS at once insist on this.
        config.alpn_protocols = vec![b"postgresql".to_vec()];
        let mut auth = ScramServerAuth::new();
        auth.configure_certificate(certificate)
            .map_err(|e| wrong("can't read the certificate", &e))?;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            auth,
            can_bind,
        })
    }
}

/// Whether the certificate's signature says how to make a hash of it. That is not so for Ed25519, and psql would give up
/// if the server said that it can make one.
fn has_known_hash(certificate: &CertificateDer) -> bool {
    // RSA with SHA-1, SHA-256, SHA-384 and SHA-512, and ECDSA with the last three.
    const KNOWN: [&str; 7] = [
        "1.2.840.113549.1.1.5",
        "1.2.840.113549.1.1.11",
        "1.2.840.113549.1.1.12",
        "1.2.840.113549.1.1.13",
        "1.2.840.10045.4.3.2",
        "1.2.840.10045.4.3.3",
        "1.2.840.10045.4.3.4",
    ];
    let certificate = x509_cert::Certificate::from_der(certificate);
    certificate.is_ok_and(|c| KNOWN.contains(&&*c.signature_algorithm().oid.to_string()))
}

/// What all connections of a server need to know.
pub(super) struct Access {
    pub options: ServeOptions,
    decoy: Decoy,
}

/// How far a client is.
#[derive(Default)]
pub(super) enum SignIn {
    #[default]
    Start,
    /// It has to say how it shows that it knows the password.
    Asked {
        user: (String, Role),
        secret: ScramSecret,
    },
    /// It has to show it.
    Challenged {
        user: (String, Role),
        waiting: Box<ScramServerAuthWaitingForClientFinal>,
    },
    /// It is in, or never will be.
    Over,
}

pub(super) fn fatal(code: &str, message: String, hint: Option<&str>) -> PgWireError {
    let mut error = ErrorInfo::new("FATAL".into(), code.into(), message);
    error.hint = hint.map(Into::into);
    PgWireError::UserError(Box::new(error))
}

pub(super) fn is_here(address: SocketAddr) -> bool {
    address.ip().to_canonical().is_loopback()
}

impl Access {
    pub fn new(options: ServeOptions, database: &Database) -> Self {
        Self {
            options,
            decoy: database.decoy(),
        }
    }

    /// Looks who wants to connect. The user if that is all, or `None` if a password is needed.
    pub async fn start<C>(
        &self,
        database: &Database,
        client: &mut C,
        state: &mut SignIn,
    ) -> PgWireResult<Option<(String, Role)>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        *state = SignIn::Over;
        let is_here = is_here(client.socket_addr());
        let refuse = |message: &str, hint| Err(fatal(code::NOT_ALLOWED, message.into(), hint));
        if !is_here && self.options.tls.is_some() && !client.is_secure() {
            let message = "connections from other machines must be encrypted";
            return refuse(message, Some("Connect with sslmode=require."));
        }
        let name = client.metadata().get(METADATA_USER).cloned();
        let Some(name) = name.filter(|name| !name.is_empty()) else {
            return refuse("the client has not said which user it is", None);
        };
        let users = database.users();
        if self.options.no_passwords || !users.need_password() {
            if is_here {
                // As long as there are no passwords, any name is fine.
                let known = users.role(&name).filter(|_| users.has(&name));
                return Ok(Some(match known {
                    Some(role) => (name, role),
                    None => (USER.into(), Role::FIRST),
                }));
            }
            let message =
                "only clients on the machine of the server can connect without a password";
            return refuse(
                message,
                Some("Give a user a password there, with CREATE USER or ALTER USER."),
            );
        }
        let password = users.get(&name).and_then(|user| user.password.as_ref());
        let secret = password.map_or_else(|| self.decoy.secret(&name), |v| v.secret());
        let methods = self.methods(client.is_secure());
        let methods = methods.iter().map(ToString::to_string).collect();
        client.set_state(PgWireConnectionState::AuthenticationInProgress);
        let ask = Authentication::SASL(methods);
        client
            .send(PgWireBackendMessage::Authentication(ask))
            .await?;
        // Until the client has answered, somebody else can have got the name.
        let role = users.role(&name).unwrap_or(Role::NOBODY);
        let user = (name, role);
        *state = SignIn::Asked { user, secret };
        Ok(None)
    }

    /// The best one is the last. It also makes sure that nobody between the client and the server has another
    /// certificate.
    fn methods(&self, is_secure: bool) -> &'static [&'static str] {
        match is_secure && self.can_bind() {
            true => &[SCRAM_SHA_256_METHOD, SCRAM_SHA_256_PLUS_METHOD],
            false => &[SCRAM_SHA_256_METHOD],
        }
    }

    fn can_bind(&self) -> bool {
        self.options.tls.as_ref().is_some_and(|tls| tls.can_bind)
    }

    /// Takes an answer of the client. The user once it has shown that it knows the password.
    pub async fn go_on<C>(
        &self,
        client: &mut C,
        state: &mut SignIn,
        message: PasswordMessageFamily,
    ) -> PgWireResult<Option<(String, Role)>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let broken = |_| {
            let message = "the client has not kept to the protocol for passwords";
            fatal(code::PROTOCOL, message.into(), None)
        };
        // Whatever goes wrong ends it.
        match std::mem::replace(state, SignIn::Over) {
            SignIn::Asked { user, secret } => {
                let first = message.into_sasl_initial_response().map_err(broken)?;
                let is_secure = client.is_secure();
                if !self.methods(is_secure).contains(&&*first.auth_method) {
                    return Err(broken(PgWireError::InvalidSASLState));
                }
                let auth = self.options.tls.as_ref().map(|tls| tls.auth.clone());
                let mut auth = auth.unwrap_or_default();
                auth.set_channel_binding_supported(is_secure && self.can_bind());
                let data = first.data.unwrap_or_default();
                let answer = auth.on_client_first_message_with_secret(&data, secret);
                let (answer, waiting) = answer.map_err(broken)?;
                let answer = Authentication::SASLContinue(answer.into());
                client
                    .send(PgWireBackendMessage::Authentication(answer))
                    .await?;
                *state = SignIn::Challenged {
                    user,
                    waiting: Box::new(waiting),
                };
                Ok(None)
            }
            SignIn::Challenged { user, waiting } => {
                let last = message.into_sasl_response().map_err(broken)?;
                let answer = waiting.on_client_final_message(&last.data);
                let answer = answer.map_err(|e| match e {
                    PgWireError::InvalidPassword(_) => {
                        let message =
                            format!("password authentication failed for user \"{}\"", user.0);
                        fatal(code::WRONG_PASSWORD, message, None)
                    }
                    e => broken(e),
                })?;
                let answer = Authentication::SASLFinal(answer.into());
                client
                    .feed(PgWireBackendMessage::Authentication(answer))
                    .await?;
                Ok(Some(user))
            }
            SignIn::Start | SignIn::Over => Err(broken(PgWireError::InvalidSASLState)),
        }
    }
}

/// Makes sure that an error ends the connection. After any other one, the library would go on, as if the client were in.
pub(super) fn end(error: PgWireError) -> PgWireError {
    match error.is_fatal() {
        true => error,
        false => fatal(error.code(), error.to_string(), None),
    }
}

/// For a message that no client sends before it is in.
pub(super) fn too_early() -> PgWireError {
    let message = "the client has not signed in yet";
    fatal(code::PROTOCOL, message.into(), None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_error_is_the_end() {
        for error in [
            PgWireError::InvalidSASLState,
            PgWireError::ApiError("a".into()),
            PgWireError::PortalNotStarted,
            PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".into(),
                "1".into(),
                "a".into(),
            ))),
        ] {
            let code = error.code().to_string();
            let ended = end(error);
            assert!(ended.is_fatal() && ended.code() == code, "{ended:?}");
        }
    }

    #[test]
    fn only_addresses_of_the_same_machine_are_here() {
        for (address, expected) in [
            ("127.0.0.1:1", true),
            ("127.8.9.10:1", true),
            ("[::1]:1", true),
            // How a listener for both kinds of addresses sees the first kind.
            ("[::ffff:127.0.0.1]:1", true),
            ("[::ffff:192.0.2.1]:1", false),
            ("192.0.2.1:1", false),
            ("10.0.0.1:1", false),
            ("0.0.0.0:1", false),
            ("[fe80::1]:1", false),
        ] {
            assert_eq!(is_here(address.parse().unwrap()), expected, "{address}");
        }
    }

    #[test]
    fn clients_can_check_most_certificates() {
        use rcgen::{CertificateParams, KeyPair};
        for (kind, expected) in [
            (&rcgen::PKCS_ECDSA_P256_SHA256, true),
            (&rcgen::PKCS_ECDSA_P384_SHA384, true),
            (&rcgen::PKCS_RSA_SHA256, true),
            (&rcgen::PKCS_RSA_SHA512, true),
            (&rcgen::PKCS_ED25519, false),
        ] {
            let key = KeyPair::generate_for(kind).unwrap();
            let names = CertificateParams::new(vec!["localhost".into()]).unwrap();
            let certificate = names.self_signed(&key).unwrap();
            let tls = Tls::new(certificate.pem().as_bytes(), key.serialize_pem().as_bytes());
            assert_eq!(tls.unwrap().can_bind, expected, "{kind:?}");
        }
    }
}

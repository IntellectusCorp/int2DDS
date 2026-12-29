//! What the QUIC engine asks of the core: TLS policy judgments, identities and
//! the reporting of refused peers. The policy stays the one TCP enforces.

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use log::log;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{AlertDescription, CertificateError, Error, OtherError};

use crate::rtps::common::guid::GuidPrefix;
use crate::rtps::transport::peer_candidates::AnnounceTargets;
use crate::rtps::transport::quic::engine::{
    ClosedConnection, Credentials, PeerRejection, PeerSide, PrivateKeyKind, QuicHost,
    RejectionKind, IDENTITY_LEN,
};
use crate::rtps::transport::tls::identity::{self, identity_from_cert};
use crate::rtps::transport::tls::peer_lists::ListRejection;
use crate::rtps::transport::tls::policy::TlsPolicyHandle;
use crate::rtps::transport::tls::rejection::{rejection_reason, TlsRejectionReason};

const _: () = assert!(IDENTITY_LEN == identity::IDENTITY_LEN);

/// QUIC error code of the TLS alert numbered 0 (RFC 9001 section 4.8).
const CRYPTO_ERROR_BASE: u64 = 0x100;

pub(crate) struct CoreQuicHost {
    policy: Arc<TlsPolicyHandle>,
    announce_targets: Arc<Mutex<AnnounceTargets>>,
}

impl CoreQuicHost {
    pub(crate) fn new(
        policy: Arc<TlsPolicyHandle>,
        announce_targets: Arc<Mutex<AnnounceTargets>>,
    ) -> Self {
        Self { policy, announce_targets }
    }

    fn announce_targets(&self) -> MutexGuard<'_, AnnounceTargets> {
        self.announce_targets.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// `None` for a dialed peer whose server name is not a valid one.

    fn judge(
        &self,
        side: PeerSide,
        chain: &[&[u8]],
        server_name: Option<&str>,
    ) -> Option<Result<(), Error>> {
        let policy = self.policy.current();
        let chain: Vec<CertificateDer<'_>> =
            chain.iter().map(|der| CertificateDer::from(*der)).collect();
        Some(match side {
            PeerSide::Accepted => policy.check_accepted_peer(&chain),
            PeerSide::Dialed => {
                let name =
                    ServerName::try_from(server_name.unwrap_or_default().to_string()).ok()?;
                policy.check_dialed_peer(&chain, &name)
            }
        })
    }
}

impl QuicHost for CoreQuicHost {
    fn verify_peer(
        &self,
        side: PeerSide,
        chain: &[&[u8]],
        server_name: Option<&str>,
    ) -> Result<(), PeerRejection> {
        match self.judge(side, chain, server_name) {
            Some(judged) => judged.map_err(to_rejection),
            None => Err(PeerRejection {
                kind: RejectionKind::General,
                message: "invalid server name".to_string(),
            }),
        }
    }

    fn recheck_peer(
        &self,
        remote: SocketAddr,
        side: PeerSide,
        chain: &[&[u8]],
        server_name: Option<&str>,
    ) -> bool {
        let Some(Err(error)) = self.judge(side, chain, server_name) else {
            return true;
        };
        let error = io::Error::new(io::ErrorKind::InvalidData, error);
        let reason = rejection_reason(&error).unwrap_or(TlsRejectionReason::InvalidCertificate);
        log!(reason.level(), "TLS peer {remote} fails the reloaded policy: {reason} ({error})");
        false
    }

    fn policy_generation(&self) -> u64 {
        self.policy.current().generation
    }

    fn take_forged_peers(&self) -> Vec<SocketAddr> {
        self.policy.take_forged_peers()
    }

    fn identity_of(&self, leaf: &[u8]) -> [u8; IDENTITY_LEN] {
        identity_from_cert(&CertificateDer::from(leaf))
    }

    fn report_tls_close(&self, closed: &ClosedConnection<'_>) -> bool {
        let Some(rejection) = closed_by_tls(closed) else {
            return false;
        };
        let (remote, detail) = (closed.remote, closed.detail);
        match closed.outbound {
            true => log!(
                rejection.level(),
                "TLS handshake with {remote} rejected: {rejection} ({detail})"
            ),
            false => log!(
                rejection.level_when_accepting(),
                "TLS handshake from {remote} rejected: {rejection} ({detail})"
            ),
        }
        true
    }

    /// Candidates the Bridge names are guesses until a participant answers at
    /// one, so a candidate nobody answers at is given up on rather than dialed
    /// for as long as the peer is there.
    fn peer_introduced(&self, _: &GuidPrefix, targets: &[SocketAddr]) {
        let now = Instant::now();
        let mut announce_targets = self.announce_targets();
        for &target in targets {
            announce_targets.propose(target, now);
        }
    }

    fn peer_left(&self, _: &GuidPrefix, targets: &[SocketAddr]) {
        let now = Instant::now();
        let mut announce_targets = self.announce_targets();
        for &target in targets {
            announce_targets.revoke(target, now);
        }
    }
}

/// What the engine needs of this participant's certificate under `policy`.
pub(crate) fn credentials_from(policy: &TlsPolicyHandle) -> io::Result<Credentials> {
    let current = policy.current();
    let accepted = current
        .accepted_peer_verifier
        .as_ref()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "QUIC requires mutual TLS"))?;
    let own = policy.config();
    let cert_chain = own.load_cert_chain()?.into_iter().map(|cert| cert.to_vec()).collect();
    let key = own.load_private_key()?;
    let key_kind = match &key {
        PrivateKeyDer::Pkcs1(_) => PrivateKeyKind::Pkcs1,
        PrivateKeyDer::Sec1(_) => PrivateKeyKind::Sec1,
        PrivateKeyDer::Pkcs8(_) => PrivateKeyKind::Pkcs8,
        _ => {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "unsupported private key"));
        }
    };
    Ok(Credentials {
        cert_chain,
        private_key: key.secret_der().to_vec(),
        key_kind,
        root_hint_subjects: accepted
            .root_hint_subjects()
            .iter()
            .map(|subject| subject.as_ref().to_vec())
            .collect(),
        generation: current.generation,
    })
}

/// The refusal the engine has the handshake send for `error`.
fn to_rejection(error: Error) -> PeerRejection {
    use CertificateError as C;
    let kind = match &error {
        Error::NoCertificatesPresented => RejectionKind::NoCertificate,
        Error::InvalidCertificate(reason) => match reason {
            C::BadEncoding => RejectionKind::BadEncoding,
            C::Expired | C::ExpiredContext { .. } => RejectionKind::Expired,
            C::NotValidYet | C::NotValidYetContext { .. } => RejectionKind::NotValidYet,
            C::Revoked => RejectionKind::Revoked,
            C::UnhandledCriticalExtension => RejectionKind::UnhandledCriticalExtension,
            C::UnknownIssuer => RejectionKind::UnknownIssuer,
            C::UnknownRevocationStatus => RejectionKind::UnknownRevocationStatus,
            C::ExpiredRevocationList | C::ExpiredRevocationListContext { .. } => {
                RejectionKind::ExpiredRevocationList
            }
            #[allow(deprecated)]
            C::BadSignature => RejectionKind::BadSignature,
            #[allow(deprecated)]
            C::UnsupportedSignatureAlgorithm
            | C::UnsupportedSignatureAlgorithmContext { .. }
            | C::UnsupportedSignatureAlgorithmForPublicKeyContext { .. } => {
                RejectionKind::UnsupportedSignatureAlgorithm
            }
            C::NotValidForName | C::NotValidForNameContext { .. } => RejectionKind::NotValidForName,
            C::InvalidPurpose | C::InvalidPurposeContext { .. } => RejectionKind::InvalidPurpose,
            C::ApplicationVerificationFailure => RejectionKind::ApplicationVerificationFailure,
            C::InvalidOcspResponse => RejectionKind::InvalidOcspResponse,
            // rustls renders this error by its Debug form, which list refusals are recognised by.
            C::Other(other) => {
                return PeerRejection {
                    kind: RejectionKind::Other,
                    message: format!("{:?}", other.0),
                };
            }
            _ => {
                return PeerRejection { kind: RejectionKind::Other, message: reason.to_string() };
            }
        },
        _ => RejectionKind::General,
    };
    PeerRejection { kind, message: error.to_string() }
}

/// Why a connection that ended on a TLS alert was refused.
fn closed_by_tls(closed: &ClosedConnection<'_>) -> Option<TlsRejectionReason> {
    let alert = u8::try_from(closed.error_code.checked_sub(CRYPTO_ERROR_BASE)?).ok()?;
    rejection_from_alert(AlertDescription::from(alert), closed.detail, closed.sent_by_peer)
}

/// The reason behind a handshake failure that arrives only as a TLS alert and
/// the error's text. An alert stands for several reasons, so the closest is
/// returned; the CRL and the lists stay exact, since they alone decide whether
/// the refusal is the policy at work.
fn rejection_from_alert(
    alert: AlertDescription,
    detail: &str,
    sent_by_peer: bool,
) -> Option<TlsRejectionReason> {
    let refused_by_list = |rejection: ListRejection| {
        let error =
            Error::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(rejection))));
        detail == error.to_string()
    };
    Some(match alert {
        AlertDescription::BadCertificate
        | AlertDescription::UnsupportedCertificate
        | AlertDescription::CertificateRevoked
        | AlertDescription::CertificateExpired
        | AlertDescription::CertificateUnknown
        | AlertDescription::UnknownCA
        | AlertDescription::CertificateRequired
        | AlertDescription::DecryptError
        | AlertDescription::AccessDenied
            if sent_by_peer =>
        {
            TlsRejectionReason::RefusedByPeer
        }
        AlertDescription::CertificateRevoked => TlsRejectionReason::Revoked,
        AlertDescription::CertificateExpired => TlsRejectionReason::Expired,
        AlertDescription::UnknownCA => TlsRejectionReason::UntrustedIssuer,
        AlertDescription::UnsupportedCertificate => TlsRejectionReason::WrongPurpose,
        AlertDescription::CertificateRequired => TlsRejectionReason::NoCertificate,
        AlertDescription::CertificateUnknown if refused_by_list(ListRejection::Denied) => {
            TlsRejectionReason::OnDenyList
        }
        AlertDescription::CertificateUnknown if refused_by_list(ListRejection::NotAllowed) => {
            TlsRejectionReason::NotOnAllowList
        }
        AlertDescription::BadCertificate
        | AlertDescription::CertificateUnknown
        | AlertDescription::DecryptError
        | AlertDescription::AccessDenied => TlsRejectionReason::InvalidCertificate,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reason_of(error: CertificateError) -> Option<TlsRejectionReason> {
        let error = Error::InvalidCertificate(error);
        rejection_reason(&io::Error::new(io::ErrorKind::InvalidData, error))
    }

    fn from_alert(error: CertificateError) -> Option<TlsRejectionReason> {
        let detail = Error::InvalidCertificate(error.clone()).to_string();
        rejection_from_alert(AlertDescription::from(error), &detail, false)
    }

    fn list_refusal(rejection: ListRejection) -> CertificateError {
        CertificateError::Other(OtherError(Arc::new(rejection)))
    }

    fn closed(error_code: u64, detail: &str, sent_by_peer: bool) -> Option<TlsRejectionReason> {
        let remote = "127.0.0.1:7400".parse().unwrap();
        closed_by_tls(&ClosedConnection {
            remote,
            outbound: true,
            error_code,
            detail,
            sent_by_peer,
        })
    }

    fn crypto_code(alert: AlertDescription) -> u64 {
        CRYPTO_ERROR_BASE + u64::from(u8::from(alert))
    }

    #[test]
    fn an_alert_is_logged_at_the_level_the_error_behind_it_would_be() {
        let errors = [
            CertificateError::UnknownIssuer,
            CertificateError::Expired,
            CertificateError::NotValidYet,
            CertificateError::NotValidForName,
            CertificateError::InvalidPurpose,
            CertificateError::Revoked,
            CertificateError::UnknownRevocationStatus,
            CertificateError::ExpiredRevocationList,
            CertificateError::BadEncoding,
            list_refusal(ListRejection::Denied),
            list_refusal(ListRejection::NotAllowed),
        ];
        for error in errors {
            let alerted = from_alert(error.clone());
            assert!(alerted.is_some(), "{error:?} lost its reason");
            let expected = reason_of(error.clone());
            assert_eq!(alerted.map(|r| r.level()), expected.map(|r| r.level()), "{error:?}");
        }
    }

    #[test]
    fn the_policy_refusals_survive_the_alert_exactly() {
        assert_eq!(from_alert(CertificateError::Revoked), Some(TlsRejectionReason::Revoked));
        assert_eq!(
            from_alert(list_refusal(ListRejection::Denied)),
            Some(TlsRejectionReason::OnDenyList)
        );
        assert_eq!(
            from_alert(list_refusal(ListRejection::NotAllowed)),
            Some(TlsRejectionReason::NotOnAllowList)
        );
    }

    #[test]
    fn an_alert_from_the_peer_means_it_refused_this_participant() {
        assert_eq!(
            rejection_from_alert(AlertDescription::CertificateRevoked, "", true),
            Some(TlsRejectionReason::RefusedByPeer)
        );
        assert_eq!(rejection_from_alert(AlertDescription::HandshakeFailure, "", true), None);
    }

    #[test]
    fn a_tls_alert_in_a_lost_connection_names_the_rejection() {
        let revoked = crypto_code(AlertDescription::CertificateRevoked);
        assert_eq!(
            closed(revoked, "invalid peer certificate: Revoked", false),
            Some(TlsRejectionReason::Revoked)
        );
        assert_eq!(closed(revoked, "", true), Some(TlsRejectionReason::RefusedByPeer));
        assert_eq!(closed(0x0A, "", false), None);
    }

    /// The refusal crosses to the library as a kind and a text. The kind keeps
    /// the alert; a list refusal's text has to be the Debug form the library
    /// renders back, which is what `rejection_from_alert` matches on.
    #[test]
    fn a_refusal_crosses_to_the_library_as_its_kind_and_text() {
        let cases = [
            (CertificateError::UnknownIssuer, RejectionKind::UnknownIssuer),
            (CertificateError::Expired, RejectionKind::Expired),
            (CertificateError::NotValidYet, RejectionKind::NotValidYet),
            (CertificateError::NotValidForName, RejectionKind::NotValidForName),
            (CertificateError::InvalidPurpose, RejectionKind::InvalidPurpose),
            (CertificateError::Revoked, RejectionKind::Revoked),
            (CertificateError::UnknownRevocationStatus, RejectionKind::UnknownRevocationStatus),
            (CertificateError::ExpiredRevocationList, RejectionKind::ExpiredRevocationList),
            (CertificateError::BadEncoding, RejectionKind::BadEncoding),
        ];
        for (error, kind) in cases {
            assert_eq!(
                to_rejection(Error::InvalidCertificate(error.clone())).kind,
                kind,
                "{error:?}"
            );
        }
        for (rejection, text) in
            [(ListRejection::Denied, "Denied"), (ListRejection::NotAllowed, "NotAllowed")]
        {
            let crossed = to_rejection(Error::InvalidCertificate(list_refusal(rejection)));
            assert_eq!(
                crossed,
                PeerRejection { kind: RejectionKind::Other, message: text.to_string() }
            );
            let rendered =
                format!("invalid peer certificate: Other(OtherError({}))", crossed.message);
            assert_eq!(rendered, Error::InvalidCertificate(list_refusal(rejection)).to_string());
        }
        assert_eq!(to_rejection(Error::NoCertificatesPresented).kind, RejectionKind::NoCertificate);
    }
}

//! Constrained RFC 3161 SHA-256/RSA timestamp verification. Pure CPU, no file/network I/O.
//! Trust is pinned to the independently published DigiCert Trusted Root G4 certificate.
pub mod proof;
use crate::CrawlError;
use aws_lc_rs::{digest, rand};
use cms::{
    cert::CertificateChoices,
    signed_data::{SignedData, SignerIdentifier},
};
use der::{
    Any, Decode, Encode,
    asn1::{Int, ObjectIdentifier, OctetString},
};
use rustls_pki_types::{CertificateDer, UnixTime};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use x509_tsp::{MessageImprint, TimeStampReq, TimeStampResp, TspVersion, TstInfo};

const SHA256: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.16.840.1.101.3.4.2.1");
const TST_INFO: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.9.16.1.4");
const SIGNED_DATA: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.7.2");
const CONTENT_TYPE: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.9.3");
const MESSAGE_DIGEST: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.9.4");
const EKU: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.29.37");
const TIME_STAMPING: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.6.1.5.5.7.3.8");
pub const DIGICERT_ROOT_G4: &[u8] = include_bytes!("digicert-root-g4.der");
fn error() -> CrawlError {
    CrawlError::fetch("untrusted, malformed or mismatched RFC 3161 timestamp")
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimestampEvidence {
    pub generated_at: u64,
    pub serial: String,
    pub root_sha256: String,
}

pub fn make_request(imprint: [u8; 32]) -> Result<Vec<u8>, CrawlError> {
    let mut nonce = [0u8; 16];
    rand::fill(&mut nonce).map_err(|_| error())?;
    nonce[0] = (nonce[0] & 0x7f) | 1;
    let request = TimeStampReq {
        version: TspVersion::V1,
        message_imprint: MessageImprint {
            hash_algorithm: x509_cert::spki::AlgorithmIdentifier {
                oid: SHA256,
                parameters: None::<Any>,
            },
            hashed_message: OctetString::new(imprint).map_err(|_| error())?,
        },
        req_policy: None,
        nonce: Some(Int::new(&nonce).map_err(|_| error())?),
        cert_req: true,
        extensions: None,
    };
    request.to_der().map_err(|_| error())
}

pub fn verify_imprint(request: &[u8], expected: [u8; 32]) -> Result<(), CrawlError> {
    if request.len() > 4096 {
        return Err(error());
    }
    let request = TimeStampReq::from_der(request).map_err(|_| error())?;
    if request.message_imprint.hash_algorithm.oid != SHA256
        || request.message_imprint.hashed_message.as_bytes() != expected
    {
        return Err(error());
    }
    Ok(())
}

/// `now=None` verifies historical evidence at its authenticated generation time.
/// Live responses additionally must be within 300 seconds of the current trusted system clock.
/// Revocation status and CA incident history must be assessed separately for long-term evidence.
pub fn verify_response(
    request: &[u8],
    response: &[u8],
    now: Option<u64>,
) -> Result<TimestampEvidence, CrawlError> {
    if request.len() > 4096 || response.len() > 65536 {
        return Err(error());
    }
    let request = TimeStampReq::from_der(request).map_err(|_| error())?;
    if request.message_imprint.hash_algorithm.oid != SHA256
        || request.message_imprint.hashed_message.as_bytes().len() != 32
        || request.nonce.is_none()
    {
        return Err(error());
    }
    let response = TimeStampResp::from_der(response).map_err(|_| error())?;
    if response.status.status as u8 > 1 {
        return Err(error());
    }
    let token = response.time_stamp_token.ok_or_else(error)?;
    if token.content_type != SIGNED_DATA {
        return Err(error());
    }
    let signed = token
        .content
        .decode_as::<SignedData>()
        .map_err(|_| error())?;
    if signed.signer_infos.0.len() != 1
        || signed.digest_algorithms.len() != 1
        || signed
            .digest_algorithms
            .iter()
            .next()
            .ok_or_else(error)?
            .oid
            != SHA256
        || signed.encap_content_info.econtent_type != TST_INFO
    {
        return Err(error());
    }
    let content = signed
        .encap_content_info
        .econtent
        .as_ref()
        .ok_or_else(error)?
        .decode_as::<OctetString>()
        .map_err(|_| error())?;
    let info = TstInfo::from_der(content.as_bytes()).map_err(|_| error())?;
    if info.version != TspVersion::V1
        || info.message_imprint.hash_algorithm.oid != SHA256
        || info.message_imprint.hashed_message != request.message_imprint.hashed_message
        || info.nonce != request.nonce
    {
        return Err(error());
    }
    let generated_at = info.gen_time.to_unix_duration().as_secs();
    if now.is_some_and(|now| now.abs_diff(generated_at) > 300) {
        return Err(error());
    }
    let signer = signed.signer_infos.0.iter().next().ok_or_else(error)?;
    if signer.digest_alg.oid != SHA256
        || ![
            ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1"),
            ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.11"),
        ]
        .contains(&signer.signature_algorithm.oid)
    {
        return Err(error());
    }
    let certificates = signed.certificates.as_ref().ok_or_else(error)?;
    if certificates.0.len() > 8 {
        return Err(error());
    }
    let certs = certificates
        .0
        .iter()
        .filter_map(|choice| {
            if let CertificateChoices::Certificate(c) = choice {
                Some(c)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let SignerIdentifier::IssuerAndSerialNumber(sid) = &signer.sid else {
        return Err(error());
    };
    let matches = certs
        .iter()
        .filter(|c| {
            let certificate = c.tbs_certificate();
            certificate.issuer() == &sid.issuer && certificate.serial_number() == &sid.serial_number
        })
        .collect::<Vec<_>>();
    if matches.len() != 1 {
        return Err(error());
    }
    let leaf = matches[0];
    let leaf_certificate = leaf.tbs_certificate();
    let ekus = leaf_certificate
        .extensions()
        .ok_or_else(error)?
        .iter()
        .filter(|e| e.extn_id == EKU)
        .collect::<Vec<_>>();
    if ekus.len() != 1 || !ekus[0].critical {
        return Err(error());
    }
    let eku = x509_cert::ext::pkix::ExtendedKeyUsage::from_der(ekus[0].extn_value.as_bytes())
        .map_err(|_| error())?;
    if eku.0.as_slice() != [TIME_STAMPING] {
        return Err(error());
    }
    let attrs = signer.signed_attrs.as_ref().ok_or_else(error)?;
    let mut content_types = 0;
    let mut digests = 0;
    for attr in attrs.iter() {
        if attr.oid == CONTENT_TYPE {
            content_types += 1;
            if attr.values.len() != 1
                || attr
                    .values
                    .iter()
                    .next()
                    .ok_or_else(error)?
                    .decode_as::<ObjectIdentifier>()
                    .map_err(|_| error())?
                    != TST_INFO
            {
                return Err(error());
            }
        }
        if attr.oid == MESSAGE_DIGEST {
            digests += 1;
            if attr.values.len() != 1
                || attr
                    .values
                    .iter()
                    .next()
                    .ok_or_else(error)?
                    .decode_as::<OctetString>()
                    .map_err(|_| error())?
                    .as_bytes()
                    != digest::digest(&digest::SHA256, content.as_bytes()).as_ref()
            {
                return Err(error());
            }
        }
    }
    if content_types != 1 || digests != 1 {
        return Err(error());
    }
    let leaf_der = CertificateDer::from(leaf.to_der().map_err(|_| error())?);
    let end_entity = webpki::EndEntityCert::try_from(&leaf_der).map_err(|_| error())?;
    let root_der = CertificateDer::from(DIGICERT_ROOT_G4);
    let roots = [webpki::anchor_from_trusted_cert(&root_der).map_err(|_| error())?];
    let intermediates = certs
        .iter()
        .filter(|c| {
            let certificate = c.tbs_certificate();
            certificate.serial_number() != leaf_certificate.serial_number()
                || certificate.issuer() != leaf_certificate.issuer()
        })
        .map(|c| c.to_der().map(CertificateDer::from).map_err(|_| error()))
        .collect::<Result<Vec<_>, _>>()?;
    end_entity
        .verify_for_usage(
            webpki::ALL_VERIFICATION_ALGS,
            &roots,
            &intermediates,
            UnixTime::since_unix_epoch(Duration::from_secs(generated_at)),
            webpki::KeyUsage::required(TIME_STAMPING.as_bytes()),
            None,
            None,
        )
        .map_err(|_| error())?;
    end_entity
        .verify_signature(
            webpki::aws_lc_rs::RSA_PKCS1_2048_8192_SHA256,
            &attrs.to_der().map_err(|_| error())?,
            signer.signature.as_bytes(),
        )
        .map_err(|_| error())?;
    Ok(TimestampEvidence {
        generated_at,
        serial: hex(info.serial_number.as_bytes()),
        root_sha256: hex(digest::digest(&digest::SHA256, DIGICERT_ROOT_G4).as_ref()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const REQUEST: &[u8] = include_bytes!("fixtures/request.tsq");
    const RESPONSE: &[u8] = include_bytes!("fixtures/response.tsr");
    #[test]
    fn real_digicert_timestamp_verifies_and_tampering_or_nonce_substitution_fails() {
        let evidence = verify_response(REQUEST, RESPONSE, None).unwrap();
        assert_eq!(
            evidence.root_sha256,
            "552f7bdcf1a7af9e6ce672017f4f12abf77240c78e761ac203d1d9d20ac89988"
        );
        assert!(verify_response(REQUEST, RESPONSE, Some(evidence.generated_at)).is_ok());
        assert!(verify_response(REQUEST, RESPONSE, Some(evidence.generated_at + 301)).is_err());
        assert!(verify_response(&make_request([0; 32]).unwrap(), RESPONSE, None).is_err());
        let mut modified = RESPONSE.to_vec();
        let last = modified.len() - 1;
        modified[last] ^= 1;
        assert!(verify_response(REQUEST, &modified, None).is_err());
    }
}

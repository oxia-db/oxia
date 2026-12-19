// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use crate::rpc::auth::tests::der;

#[test]
fn test_public_key_from_pkix_errors() {
    const EC: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
    let spki = |algorithm: &[&[u8]], bits: &[u8]| {
        let algorithm: Vec<u8> = algorithm.iter().flat_map(|oid| der(TAG_OID, oid)).collect();
        der(
            TAG_SEQUENCE,
            &[der(TAG_SEQUENCE, &algorithm), der(TAG_BIT_STRING, bits)].concat(),
        )
    };
    let point = |len: usize| [&[0][..], &[4], &vec![9; len - 1]].concat();

    let p521 = spki(&[EC, OID_P521], &point(133));
    assert_eq!(
        PublicKey::from_pkix(&p521).unwrap(),
        PublicKey::P521(point(133)[1..].to_vec())
    );
    let cases: [(Vec<u8>, &str); 6] = [
        (spki(&[EC, OID_P256], &[1, 4]), "invalid bit string"),
        (
            spki(&[EC, OID_P256], &point(64)),
            "invalid elliptic curve point",
        ),
        (
            spki(&[EC, &[0x2b, 0x81, 0x04, 0x00, 0x0a]], &point(65)),
            "unsupported elliptic curve",
        ),
        (spki(&[OID_ED25519], &[0, 7]), "invalid Ed25519 public key"),
        (
            spki(&[&[0x2a, 0x03]], &[0, 7]),
            "unknown public key algorithm",
        ),
        (
            der(TAG_INTEGER, &[1]),
            "unexpected DER tag 0x02, expected 0x30",
        ),
    ];
    for (der, expected) in cases {
        assert_eq!(PublicKey::from_pkix(&der).unwrap_err(), expected);
    }
}

#[test]
fn test_public_key_from_pkcs1_errors() {
    let key = |n: &[u8]| {
        der(
            TAG_SEQUENCE,
            &[der(TAG_INTEGER, n), der(TAG_INTEGER, &[1, 0, 1])].concat(),
        )
    };
    assert_eq!(
        PublicKey::from_pkcs1(&key(&[])).unwrap_err(),
        "empty integer"
    );
    assert_eq!(
        PublicKey::from_pkcs1(&key(&[0x80])).unwrap_err(),
        "negative integer"
    );
    assert_eq!(
        PublicKey::from_pkcs1(&[TAG_SEQUENCE, 0x85, 0, 0, 0, 0, 1]).unwrap_err(),
        "unsupported DER length"
    );
    assert_eq!(
        PublicKey::from_pkcs1(&[TAG_SEQUENCE, 0x82, 1]).unwrap_err(),
        "truncated DER"
    );
}

#[test]
fn test_public_key_from_certificate() {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let params = rcgen::CertificateParams::new(vec!["issuer".to_owned()]).unwrap();
    let certificate = params.self_signed(&key).unwrap();
    assert_eq!(
        PublicKey::from_certificate(certificate.der()).unwrap(),
        PublicKey::Ed25519(key.public_key_raw().to_vec())
    );

    let fields: Vec<u8> = (0..6).flat_map(|_| der(TAG_INTEGER, &[1])).collect();
    let certificate = der(TAG_SEQUENCE, &der(TAG_SEQUENCE, &fields));
    assert_eq!(
        PublicKey::from_certificate(&certificate).unwrap_err(),
        "malformed subject public key info"
    );
}

/// The keys of a `SubjectPublicKeyInfo` of the other types that Go parses.
#[test]
fn test_public_key_from_pkix() {
    const ED25519: &[u8] = &[0x06, 0x03, 0x2b, 0x65, 0x70];
    let ed25519 = der(
        0x30,
        &[
            der(0x30, ED25519),
            der(0x03, &[&[0][..], &[7; 32]].concat()),
        ]
        .concat(),
    );
    assert_eq!(
        PublicKey::from_pkix(&ed25519).unwrap(),
        PublicKey::Ed25519(vec![7; 32])
    );

    const P384: &[u8] = &[
        0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x05, 0x2b, 0x81, 0x04, 0x00,
        0x22,
    ];
    let point = [&[4][..], &[9; 96]].concat();
    let p384 = der(
        0x30,
        &[der(0x30, P384), der(0x03, &[&[0][..], &point].concat())].concat(),
    );
    assert_eq!(PublicKey::from_pkix(&p384).unwrap(), PublicKey::P384(point));
}

/// Every key verifies with `jsonwebtoken` but one of P-521.
#[test]
fn test_public_key_decoding_key() {
    let keys = [
        PublicKey::Rsa {
            n: vec![1; 256],
            e: vec![1, 0, 1],
        },
        PublicKey::P256(vec![4; 65]),
        PublicKey::P384(vec![4; 97]),
        PublicKey::Ed25519(vec![7; 32]),
    ];
    for key in keys {
        assert!(key.decoding_key().is_some(), "{key:?}");
    }
    assert!(PublicKey::P521(vec![4; 133]).decoding_key().is_none());
}

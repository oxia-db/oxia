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

//! The public keys of a file of an issuer's keys, in PEM, as Go's `oidc.go`
//! reads them with `crypto/x509`: a `SubjectPublicKeyInfo`, an
//! `RSAPublicKey`, or a certificate, in DER.

use jsonwebtoken::DecodingKey;

#[cfg(test)]
mod tests;

/// A public key that verifies the signatures of tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::rpc::auth) enum PublicKey {
    /// An RSA key: its modulus and exponent, big-endian, without leading
    /// zeros.
    Rsa { n: Vec<u8>, e: Vec<u8> },
    /// An ECDSA key on P-256, as its uncompressed point.
    P256(Vec<u8>),
    /// An ECDSA key on P-384, as its uncompressed point.
    P384(Vec<u8>),
    /// An ECDSA key on P-521, which Go takes, and `jsonwebtoken` can't
    /// verify with.
    P521(Vec<u8>),
    /// An Ed25519 key.
    Ed25519(Vec<u8>),
}

const OID_RSA_ENCRYPTION: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const OID_P256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
const OID_P384: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x22];
const OID_P521: &[u8] = &[0x2b, 0x81, 0x04, 0x00, 0x23];
const OID_ED25519: &[u8] = &[0x2b, 0x65, 0x70];

const TAG_INTEGER: u8 = 0x02;
const TAG_BIT_STRING: u8 = 0x03;
const TAG_OID: u8 = 0x06;
const TAG_SEQUENCE: u8 = 0x30;
const TAG_VERSION: u8 = 0xa0;

impl PublicKey {
    /// The key of a DER `SubjectPublicKeyInfo`, as Go's `ParsePKIXPublicKey`.
    pub(in crate::rpc::auth) fn from_pkix(der: &[u8]) -> Result<PublicKey, String> {
        let mut spki = Der::new(der).sequence()?;
        let mut algorithm = spki.sequence()?;
        let oid = algorithm.expect(TAG_OID)?;
        let bits = spki.expect(TAG_BIT_STRING)?;
        let key = match bits.split_first() {
            Some((0, key)) => key,
            _ => return Err("invalid bit string".to_owned()),
        };
        match oid {
            OID_RSA_ENCRYPTION => PublicKey::from_pkcs1(key),
            OID_EC_PUBLIC_KEY => {
                let curve = algorithm.expect(TAG_OID)?;
                let point = key.to_vec();
                match curve {
                    OID_P256 if point.len() == 65 => Ok(PublicKey::P256(point)),
                    OID_P384 if point.len() == 97 => Ok(PublicKey::P384(point)),
                    OID_P521 if point.len() == 133 => Ok(PublicKey::P521(point)),
                    OID_P256 | OID_P384 | OID_P521 => {
                        Err("invalid elliptic curve point".to_owned())
                    }
                    _ => Err("unsupported elliptic curve".to_owned()),
                }
            }
            OID_ED25519 if key.len() == 32 => Ok(PublicKey::Ed25519(key.to_vec())),
            OID_ED25519 => Err("invalid Ed25519 public key".to_owned()),
            _ => Err("unknown public key algorithm".to_owned()),
        }
    }

    /// The key of a DER `RSAPublicKey`, as Go's `ParsePKCS1PublicKey`.
    pub(in crate::rpc::auth) fn from_pkcs1(der: &[u8]) -> Result<PublicKey, String> {
        let mut key = Der::new(der).sequence()?;
        let n = unsigned(key.expect(TAG_INTEGER)?)?;
        let e = unsigned(key.expect(TAG_INTEGER)?)?;
        Ok(PublicKey::Rsa { n, e })
    }

    /// The key of a DER certificate, as Go's `ParseCertificate` gives it.
    pub(in crate::rpc::auth) fn from_certificate(der: &[u8]) -> Result<PublicKey, String> {
        let mut certificate = Der::new(der).sequence()?;
        let mut tbs = certificate.sequence()?;
        if tbs.peek() == Some(TAG_VERSION) {
            tbs.read()?;
        }
        // The serial number, the algorithm of the signature, the issuer, the
        // validity and the subject
        for _ in 0..5 {
            tbs.read()?;
        }
        let (tag, _, spki) = tbs.read()?;
        if tag != TAG_SEQUENCE {
            return Err("malformed subject public key info".to_owned());
        }
        PublicKey::from_pkix(spki)
    }

    /// The key that verifies signatures, or None for a key of P-521, which
    /// `jsonwebtoken` doesn't verify with.
    pub(in crate::rpc::auth) fn decoding_key(&self) -> Option<DecodingKey> {
        match self {
            PublicKey::Rsa { n, e } => Some(DecodingKey::from_rsa_raw_components(n, e)),
            PublicKey::P256(point) | PublicKey::P384(point) => {
                Some(DecodingKey::from_ec_der(point))
            }
            PublicKey::P521(_) => None,
            PublicKey::Ed25519(key) => Some(DecodingKey::from_ed_der(key)),
        }
    }
}

/// An INTEGER's bytes as an unsigned big-endian number without leading zeros.
fn unsigned(integer: &[u8]) -> Result<Vec<u8>, String> {
    match integer.first() {
        None => Err("empty integer".to_owned()),
        Some(byte) if byte & 0x80 != 0 => Err("negative integer".to_owned()),
        Some(_) => {
            let start = integer.iter().take_while(|&&byte| byte == 0).count();
            Ok(integer[start..].to_vec())
        }
    }
}

/// A reader of DER's elements, enough for the keys and certificates above.
struct Der<'a>(&'a [u8]);

impl<'a> Der<'a> {
    fn new(der: &'a [u8]) -> Self {
        Der(der)
    }

    fn peek(&self) -> Option<u8> {
        self.0.first().copied()
    }

    /// The next element: its tag, its value, and the whole of it.
    fn read(&mut self) -> Result<(u8, &'a [u8], &'a [u8]), String> {
        let truncated = || "truncated DER".to_owned();
        let (&tag, rest) = self.0.split_first().ok_or_else(truncated)?;
        let (&first, rest) = rest.split_first().ok_or_else(truncated)?;
        let (len, rest) = match first {
            len if len < 0x80 => (usize::from(len), rest),
            0x81..=0x84 => {
                let count = usize::from(first & 0x7f);
                let bytes = rest.get(..count).ok_or_else(truncated)?;
                let len = bytes
                    .iter()
                    .fold(0usize, |len, &byte| (len << 8) | usize::from(byte));
                (len, &rest[count..])
            }
            _ => return Err("unsupported DER length".to_owned()),
        };
        let value = rest.get(..len).ok_or_else(truncated)?;
        let header = self.0.len() - rest.len();
        let whole = &self.0[..header + len];
        self.0 = &rest[len..];
        Ok((tag, value, whole))
    }

    fn expect(&mut self, tag: u8) -> Result<&'a [u8], String> {
        match self.read()? {
            (read, value, _) if read == tag => Ok(value),
            (read, ..) => Err(format!(
                "unexpected DER tag 0x{read:02x}, expected 0x{tag:02x}"
            )),
        }
    }

    fn sequence(&mut self) -> Result<Der<'a>, String> {
        self.expect(TAG_SEQUENCE).map(Der::new)
    }
}

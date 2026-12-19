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

use std::io;

use buffa::{EnumValue, Message};
use bytes::Bytes;
use clap::{ArgAction, Args};
use http::HeaderMap;
use oxia_common::constant::DEFAULT_INTERNAL_PORT;
use oxia_common::option::Duration;
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::security::TlsOptions;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_runtime::Runtime;

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

#[derive(Debug, Args)]
#[command(
    about = "Check the health of a running service",
    long_about = "Check the gRPC health endpoint of a running coordinator or data server, e.g. in a Kubernetes probe."
)]
pub(crate) struct Cmd {
    /// Server host
    #[arg(long, default_value = "")]
    host: String,
    /// Server port
    #[arg(long, default_value_t = DEFAULT_INTERNAL_PORT)]
    port: u16,
    /// Health check timeout
    #[arg(long, default_value = "10s")]
    timeout: Duration,
    /// Health check service
    #[arg(long, default_value = "")]
    service: String,
    /// Connect with tls (implied by any other --tls-* flag)
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    tls: bool,
    /// Tls client certificate file
    #[arg(long, default_value = "")]
    tls_cert_file: String,
    /// Tls client key file
    #[arg(long, default_value = "")]
    tls_key_file: String,
    /// Tls minimum version
    #[arg(long, default_value_t = 0)]
    tls_min_version: u16,
    /// Tls maximum version
    #[arg(long, default_value_t = 0)]
    tls_max_version: u16,
    /// Tls trusted ca file
    #[arg(long, default_value = "")]
    tls_trusted_ca_file: String,
    /// Tls insecure skip verify
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    tls_insecure_skip_verify: bool,
    /// Tls server name
    #[arg(long, default_value = "")]
    tls_server_name: String,
}

impl Cmd {
    pub(crate) fn exec(&self) -> io::Result<()> {
        let tls = self.tls_options().try_into_client_tls_conf();
        let tls = tls.map_err(io::Error::other)?;
        let host = if self.host.is_empty() {
            "localhost"
        } else {
            &self.host
        };
        let target = format!("{host}:{}", self.port);
        let request = HealthCheckRequest {
            service: self.service.clone(),
            ..HealthCheckRequest::default()
        };
        let request = Bytes::from(request.encode_to_vec());
        let timeout = Some(self.timeout.to_duration());
        let checked = Runtime::block_on_compio(|runtime| async move {
            let pool = ClientPool::new(&runtime, tls, None);
            let checked = async {
                let connection = pool.get_health_rpc(&target)?;
                connection
                    .invoke(HEALTH_CHECK, request, HeaderMap::new(), timeout)
                    .await
            };
            let checked = checked.await;
            pool.close();
            checked
        })?;
        let response = checked.map_err(io::Error::other)?;
        let response =
            HealthCheckResponse::decode_from_slice(&response).map_err(io::Error::other)?;
        if response.status != EnumValue::from(ServingStatus::SERVING) {
            return Err(io::Error::other("unhealthy"));
        }
        Ok(())
    }

    fn tls_options(&self) -> TlsOptions {
        let options = TlsOptions {
            cert_file: self.tls_cert_file.clone(),
            key_file: self.tls_key_file.clone(),
            min_version: self.tls_min_version,
            max_version: self.tls_max_version,
            trusted_ca_file: self.tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            server_name: self.tls_server_name.clone(),
            ..TlsOptions::default()
        };
        let enabled = self.tls
            || !options.cert_file.is_empty()
            || !options.key_file.is_empty()
            || !options.trusted_ca_file.is_empty()
            || !options.server_name.is_empty()
            || options.insecure_skip_verify
            || options.min_version != 0
            || options.max_version != 0;
        TlsOptions {
            enabled: Some(enabled),
            ..options
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::thread;

    use clap::Parser;
    use oxia_common::rpc::grpc::{Code, Status};
    use oxia_common::rpc::grpc_server::{Call, GrpcServer, Service};
    use tokio::sync::oneshot;

    use super::*;

    #[derive(Debug, Parser)]
    #[command(name = "oxia-rs")]
    enum Root {
        Health(Cmd),
    }

    fn check(args: &[String]) -> io::Result<()> {
        let args = ["oxia-rs", "health"]
            .into_iter()
            .chain(args.iter().map(String::as_str));
        let Root::Health(cmd) = Root::try_parse_from(args).unwrap();
        cmd.exec()
    }

    fn code(result: &io::Result<()>) -> Code {
        match result {
            Ok(()) => Code::Ok,
            Err(error) => error
                .get_ref()
                .and_then(|error| error.downcast_ref::<Status>())
                .map_or(Code::Unknown, Status::code),
        }
    }

    #[test]
    fn test_health_cmd() {
        let server = HealthServer::start(TlsOptions::default());
        let port = format!("--port={}", server.port);
        for (name, args, expected) in [
            ("happy path", vec![port.clone()], Code::Ok),
            (
                "incorrect port",
                vec!["--port=1".to_owned()],
                Code::Unavailable,
            ),
            (
                "serving",
                vec![port.clone(), "--service=serving".to_owned()],
                Code::Ok,
            ),
            (
                "not-serving",
                vec![port.clone(), "--service=not-serving".to_owned()],
                Code::Unknown,
            ),
            (
                "unknown",
                vec![port.clone(), "--service=unknown".to_owned()],
                Code::Unknown,
            ),
            (
                "invalid",
                vec![port.clone(), "--service=invalid".to_owned()],
                Code::NotFound,
            ),
        ] {
            let mut args = args;
            args.push("--host=127.0.0.1".to_owned());
            let result = check(&args);
            assert_eq!(code(&result), expected, "{name}: {result:?}");
        }
        let unhealthy = check(&[port, "--service=not-serving".to_owned()]).unwrap_err();
        assert_eq!(unhealthy.to_string(), "unhealthy");
    }

    #[test]
    fn test_health_cmd_defaults() {
        let Root::Health(cmd) = Root::try_parse_from(["oxia-rs", "health"]).unwrap();
        assert_eq!(cmd.host, "");
        assert_eq!(cmd.port, 6649);
        assert_eq!(cmd.timeout, Duration::from_secs(10));
        assert_eq!(cmd.service, "");
        assert_eq!(cmd.tls_options().enabled, Some(false));
        let Root::Health(cmd) = Root::try_parse_from(["oxia-rs", "health", "--tls"]).unwrap();
        assert_eq!(cmd.tls_options().enabled, Some(true));
        for flag in [
            "--tls-cert-file=a",
            "--tls-key-file=a",
            "--tls-min-version=771",
            "--tls-max-version=772",
            "--tls-trusted-ca-file=a",
            "--tls-insecure-skip-verify",
            "--tls-server-name=a",
        ] {
            let Root::Health(cmd) = Root::try_parse_from(["oxia-rs", "health", flag]).unwrap();
            assert_eq!(cmd.tls_options().enabled, Some(true), "{flag}");
        }
    }

    #[test]
    fn test_health_cmd_dials_localhost_without_host() {
        let server = HealthServer::start(TlsOptions::default());
        let result = check(&[format!("--port={}", server.port)]);
        assert!(
            result.is_ok() || code(&result) == Code::Unavailable,
            "{result:?}"
        );
    }

    #[test]
    fn test_health_cmd_tls() {
        let dir = TestCerts::write();
        let ca = format!("--tls-trusted-ca-file={}", dir.path("ca.crt"));
        let cert = format!("--tls-cert-file={}", dir.path("client.crt"));
        let key = format!("--tls-key-file={}", dir.path("client.key"));
        let mut options = TlsOptions {
            cert_file: dir.path("server.crt"),
            key_file: dir.path("server.key"),
            ..TlsOptions::default()
        };
        let tls = HealthServer::start(options.clone());
        options.trusted_ca_file = dir.path("ca.crt");
        options.client_auth = true;
        let mtls = HealthServer::start(options);
        let tls_port = format!("--port={}", tls.port);
        let mtls_port = format!("--port={}", mtls.port);
        let s = |value: &str| value.to_owned();
        for (name, args, expected, message) in [
            (
                "tls: plaintext",
                vec![tls_port.clone()],
                Code::Unavailable,
                "",
            ),
            (
                "tls: trusted ca",
                vec![tls_port.clone(), ca.clone()],
                Code::Ok,
                "",
            ),
            (
                "tls: system roots",
                vec![tls_port.clone(), s("--tls")],
                Code::Unavailable,
                "certificate",
            ),
            (
                "tls: insecure skip verify",
                vec![tls_port.clone(), s("--tls-insecure-skip-verify")],
                Code::Ok,
                "",
            ),
            (
                "tls: server name",
                vec![
                    tls_port.clone(),
                    ca.clone(),
                    s("--tls-server-name=localhost"),
                ],
                Code::Ok,
                "",
            ),
            (
                "tls: server name not in certificate",
                vec![tls_port.clone(), ca.clone(), s("--tls-server-name=other")],
                Code::Unavailable,
                "certificate",
            ),
            (
                "mtls: no client certificate",
                vec![mtls_port.clone(), ca.clone()],
                Code::Unavailable,
                "",
            ),
            (
                "mtls: client certificate",
                vec![mtls_port.clone(), ca.clone(), cert.clone(), key],
                Code::Ok,
                "",
            ),
            (
                "mtls: certificate without key",
                vec![mtls_port.clone(), ca, cert],
                Code::Unknown,
                "tls key file path can not be empty",
            ),
        ] {
            let mut args = args;
            args.insert(0, s("--host=127.0.0.1"));
            let result = check(&args);
            assert_eq!(code(&result), expected, "{name}: {result:?}");
            if let Err(error) = &result {
                assert!(error.to_string().contains(message), "{name}: {error}");
            }
        }
    }

    #[test]
    fn test_health_cmd_rejects_invalid_target() {
        let result = check(&["--host".to_owned(), "%zz://invalid".to_owned()]);
        assert_eq!(code(&result), Code::InvalidArgument, "{result:?}");
        assert!(result.unwrap_err().to_string().contains("not a host:port"));
    }

    struct FakeHealth;

    impl Service for FakeHealth {
        async fn call<'a>(&'a self, mut call: Call<'a>) -> Status {
            let request = call.requests.single().await.unwrap();
            let request = HealthCheckRequest::decode_from_slice(&request).unwrap();
            let status = match request.service.as_str() {
                "" | "serving" => ServingStatus::SERVING,
                "not-serving" => ServingStatus::NOT_SERVING,
                "unknown" => ServingStatus::UNKNOWN,
                _ => return Status::new(Code::NotFound, "unknown service"),
            };
            let response = HealthCheckResponse {
                status: status.into(),
                ..HealthCheckResponse::default()
            };
            call.responses
                .send(response.encode_to_vec().into())
                .await
                .unwrap();
            Status::new(Code::Ok, "")
        }
    }

    struct HealthServer {
        port: u16,
        stop: Option<oneshot::Sender<()>>,
        thread: Option<thread::JoinHandle<()>>,
    }

    impl HealthServer {
        fn start(tls: TlsOptions) -> HealthServer {
            let (started, port) = mpsc::channel();
            let (stop, stopped) = oneshot::channel();
            let thread = thread::spawn(move || {
                Runtime::block_on_compio(|runtime| async move {
                    let tls = tls.try_into_server_tls_conf().unwrap();
                    let service = Rc::new(FakeHealth);
                    let server =
                        GrpcServer::start(&runtime, "health", "127.0.0.1:0", service, tls, None)
                            .await
                            .unwrap();
                    started.send(server.port()).unwrap();
                    let _ = stopped.await;
                    server.close().await;
                })
                .unwrap();
            });
            HealthServer {
                port: port.recv().unwrap(),
                stop: Some(stop),
                thread: Some(thread),
            }
        }
    }

    impl Drop for HealthServer {
        fn drop(&mut self) {
            drop(self.stop.take());
            self.thread.take().unwrap().join().unwrap();
        }
    }

    struct TestCerts(PathBuf);

    impl TestCerts {
        fn write() -> TestCerts {
            let dir = std::env::temp_dir().join(format!("oxia-rs-health-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let ca_key = rcgen::KeyPair::generate().unwrap();
            let mut ca = rcgen::CertificateParams::new(Vec::new()).unwrap();
            ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            ca.distinguished_name.push(rcgen::DnType::CommonName, "ca");
            let ca_cert = ca.self_signed(&ca_key).unwrap();
            let issuer = rcgen::Issuer::new(ca, ca_key);
            write(&dir.join("ca.crt"), &ca_cert.pem());
            for name in ["server", "client"] {
                let key = rcgen::KeyPair::generate().unwrap();
                let mut params = rcgen::CertificateParams::new(vec![
                    "localhost".to_owned(),
                    "127.0.0.1".to_owned(),
                ])
                .unwrap();
                params
                    .distinguished_name
                    .push(rcgen::DnType::CommonName, name);
                params.extended_key_usages = vec![
                    rcgen::ExtendedKeyUsagePurpose::ServerAuth,
                    rcgen::ExtendedKeyUsagePurpose::ClientAuth,
                ];
                let cert = params.signed_by(&key, &issuer).unwrap();
                write(&dir.join(format!("{name}.crt")), &cert.pem());
                write(&dir.join(format!("{name}.key")), &key.serialize_pem());
            }
            TestCerts(dir)
        }

        fn path(&self, name: &str) -> String {
            self.0.join(name).to_str().unwrap().to_owned()
        }
    }

    impl Drop for TestCerts {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn write(path: &Path, contents: &str) {
        std::fs::write(path, contents).unwrap();
    }
}

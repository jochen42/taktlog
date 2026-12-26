// Ported from influxdata/influxdb, tag v3.12.3: influxdb3_commands/src/common.rs and
// influxdb3/src/commands/. Licence: MIT OR Apache-2.0.
// The port removed: the commands for plugins, triggers and packages, `--schema-mode`,
// `--disable-authz`, and the colours of the output. The port changed: the
// flags of the connection are in one struct, `--admin` of `create token` is a flag, the
// environment variables start with `TAKTLOG_`, and each failed command ends with exit code 1.
// `create token --name … --permissions …` comes from a fork of upstream.
//! The commands that use the HTTP API of a node that runs.

pub mod cluster;
pub mod create;
pub mod delete;
pub mod query;
pub mod show;
pub mod update;
pub mod write;

use std::path::PathBuf;

use clap::ValueEnum;
use influxdb3_client::Client;
use influxdb3_types::http::{FieldType, QueryFormat};

/// The flags for the connection to a node.
#[derive(Debug, Clone, clap::Args)]
pub struct ConnectionArgs {
    /// The URL of the node.
    #[arg(
        short = 'H',
        long = "host",
        env = "TAKTLOG_HOST_URL",
        default_value = "http://127.0.0.1:8181"
    )]
    host_url: String,

    /// The token for the node.
    #[arg(long = "token", env = "TAKTLOG_AUTH_TOKEN", hide_env_values = true)]
    auth_token: Option<Token>,

    /// A file with a CA certificate, for a node with a certificate of a private CA.
    #[arg(long = "tls-ca", env = "TAKTLOG_TLS_CA")]
    ca_cert: Option<PathBuf>,

    /// Do not check the TLS certificate of the node.
    #[arg(long = "tls-no-verify", env = "TAKTLOG_TLS_NO_VERIFY")]
    tls_no_verify: bool,
}

/// A token. The debug output does not show it.
#[derive(Clone)]
struct Token(String);

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token(***)")
    }
}

impl From<String> for Token {
    fn from(token: String) -> Self {
        Self(token)
    }
}

impl ConnectionArgs {
    pub fn client(&self) -> anyhow::Result<Client> {
        self.client_for(&self.host_url)
    }

    /// A client for a different URL, with the token and the TLS flags of this connection.
    pub fn client_for(&self, host_url: &str) -> anyhow::Result<Client> {
        let client = Client::new(host_url, self.ca_cert.clone(), self.tls_no_verify)?;
        Ok(match &self.auth_token {
            // An empty variable in the environment is not a token.
            Some(Token(token)) if !token.is_empty() => client.with_auth_token(token),
            _ => client,
        })
    }

    /// An HTTP client with the TLS flags of this connection, for the requests that the
    /// client of upstream does not have.
    fn post(&self, path: &str) -> anyhow::Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::POST, path)
    }

    fn request(
        &self,
        method: reqwest::Method,
        path: &str,
    ) -> anyhow::Result<reqwest::RequestBuilder> {
        // An error says that there is one already.
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
        let mut http = reqwest::Client::builder().danger_accept_invalid_certs(self.tls_no_verify);
        if let Some(path) = &self.ca_cert {
            let cert = std::fs::read(path)?;
            // Not in addition to the certificates of the system: macOS then has its own rules
            // for the certificate of the node.
            http = http.tls_certs_only([if path.extension().is_some_and(|e| e == "der") {
                reqwest::Certificate::from_der(&cert)?
            } else {
                reqwest::Certificate::from_pem(&cert)?
            }]);
        } else if self.host_url.starts_with("http:") {
            // Without this, a system that has no certificates gives an error, also without TLS.
            http = http.tls_certs_only([]);
        }
        let url = format!("{}{path}", self.host_url.trim_end_matches('/'));
        let request = http.build()?.request(method, url);
        Ok(match &self.auth_token {
            Some(Token(token)) if !token.is_empty() => request.bearer_auth(token),
            _ => request,
        })
    }
}

/// The connection and the name of a database.
#[derive(Debug, Clone, clap::Args)]
pub struct DatabaseArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,

    /// The name of the database.
    #[arg(short = 'd', long = "database", env = "TAKTLOG_DATABASE_NAME")]
    pub database_name: String,
}

/// The output format of a query.
#[derive(Debug, ValueEnum, Clone, Copy, PartialEq, Eq)]
#[value(rename_all = "snake_case")]
pub enum Format {
    Pretty,
    Json,
    #[value(name = "jsonl")]
    JsonLines,
    Csv,
    Parquet,
}

impl From<Format> for QueryFormat {
    fn from(format: Format) -> Self {
        match format {
            Format::Pretty => Self::Pretty,
            Format::Json => Self::Json,
            Format::JsonLines => Self::JsonLines,
            Format::Csv => Self::Csv,
            Format::Parquet => Self::Parquet,
        }
    }
}

/// Reads `name:type` of the flag `--fields`.
fn parse_field(text: &str) -> Result<(String, FieldType), String> {
    let (name, data_type) = text
        .rsplit_once(':')
        .ok_or_else(|| format!("no `:` in `{text}`, the format is `name:type`"))?;
    let data_type = match data_type {
        "int64" => FieldType::Int64,
        "uint64" => FieldType::UInt64,
        "float64" => FieldType::Float64,
        "utf8" => FieldType::Utf8,
        "bool" => FieldType::Bool,
        other => {
            return Err(format!(
                "`{other}` is not a data type, use int64, uint64, float64, utf8, or bool"
            ));
        }
    };
    Ok((name.to_string(), data_type))
}

/// Asks the user on the terminal. An answer other than `yes` or `y` is an error.
fn confirm(question: &str) -> anyhow::Result<()> {
    eprintln!("{question} Enter 'yes' or 'y' to confirm");
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    let answer = answer.trim();
    anyhow::ensure!(
        answer.eq_ignore_ascii_case("yes") || answer.eq_ignore_ascii_case("y"),
        "no confirmation, nothing changed"
    );
    Ok(())
}

/// Writes the bytes of an answer as text.
fn print_text(bytes: &[u8]) -> anyhow::Result<()> {
    println!("{}", std::str::from_utf8(bytes)?);
    Ok(())
}

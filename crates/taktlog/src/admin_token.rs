// Ported from influxdata/influxdb, tag v3.12.3, influxdb3/src/commands/create/token.rs (the
// token file) and influxdb3/src/commands/serve.rs (its use at the start).
// Licence: MIT OR Apache-2.0.
//! The admin token file: an admin token that an operator makes before the cluster starts.
//!
//! `taktlog create token --admin --offline --output-file <file>` writes the file, and
//! `taktlog serve --admin-token-file <file>` puts the hash of its token into the catalog.

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use influxdb3_authz::TokenProvider;
use influxdb3_catalog::CatalogError;
use influxdb3_catalog::catalog::{Catalog, compute_token_hash, create_token_and_hash};
use serde::{Deserialize, Serialize};

/// The content of the file. The format is the format of upstream.
#[derive(Debug, Serialize, Deserialize)]
struct AdminTokenFile {
    token: String,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expiry_millis: Option<i64>,
}

/// Makes a token and writes it into a new file that only the user can read. Returns the
/// token.
pub fn create_file(
    path: &Path,
    name: Option<String>,
    expiry_millis: Option<i64>,
) -> anyhow::Result<String> {
    use std::os::unix::fs::OpenOptionsExt;

    let (token, _) = create_token_and_hash();
    let content = serde_json::to_string_pretty(&AdminTokenFile {
        token: token.clone(),
        name: name.unwrap_or_else(|| "_admin".to_string()),
        expiry_millis,
    })?;
    // Upstream replaces a file that is there. That file can be the only copy of a token.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("cannot create {}", path.display()))?;
    writeln!(file, "{content}")?;
    file.sync_all()?;
    Ok(token)
}

/// Puts the token of the file into the catalog. If the catalog has a token with this name,
/// nothing changes: each node of a cluster can have the same file.
pub async fn load_file(catalog: &Arc<Catalog>, path: &Path) -> anyhow::Result<()> {
    let content = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("cannot read the admin token file {}", path.display()))?;
    // The error of the parser can have a part of the content. Do not show it.
    let file: AdminTokenFile = serde_json::from_str(&content).map_err(|error| {
        anyhow::anyhow!(
            "the admin token file {} is not valid (line {})",
            path.display(),
            error.line()
        )
    })?;
    anyhow::ensure!(
        file.token.starts_with("apiv3_") && file.token.len() > "apiv3_".len(),
        "the token in {} does not start with `apiv3_`",
        path.display()
    );
    let hash = compute_token_hash(&file.token);
    match catalog
        .create_named_admin_token_with_hash(file.name.clone(), hash.clone(), file.expiry_millis)
        .await
    {
        Ok(()) => {
            tracing::info!(name = %file.name, "the token of the admin token file is in the catalog");
        }
        Err(CatalogError::TokenNameAlreadyExists(_) | CatalogError::TokenHashAlreadyExists) => {
            match TokenProvider::get_token(&**catalog, hash) {
                Some(token) => anyhow::ensure!(
                    token.is_admin(),
                    "the token of the admin token file is the token {:?} of the catalog, and \
                     that token is not an admin token",
                    token.name
                ),
                // Upstream says nothing here, and each request with the token gets 401.
                None => tracing::warn!(
                    name = %file.name,
                    "the catalog has a different token with the name of the admin token file; \
                     the token of the file is not valid"
                ),
            }
        }
        Err(error) => return Err(error).context("cannot put the admin token into the catalog"),
    }
    Ok(())
}

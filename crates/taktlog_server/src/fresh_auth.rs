//! The check of the tokens for a node of a cluster.
//!
//! A client can make a token or a database on one node, and use it on a different node before
//! that node has the change. Thus a refusal is final only after a refresh of the catalog.
//!
//! In the other direction there is no such check: a node can accept a token for a short time
//! after its deletion on a different node, until the node has the change.

use std::sync::Arc;

use taktlog_node::queries::QueryService;
use async_trait::async_trait;
use authz::{Authorization, Authorizer, Error, Permission};
use influxdb3_authz::{
    AccessRequest, AuthProvider, AuthenticatorError, ResourceAuthorizationError, Subject,
    TokenAuthenticator, TokenAuthenticatorAndAuthorizer,
};
use influxdb3_catalog::catalog::Catalog;
use influxdb3_id::TokenId;
use iox_time::TimeProvider;
use observability_deps::tracing;

#[derive(Debug, Clone)]
pub struct FreshAuth {
    inner: Arc<dyn AuthProvider>,
    queries: Arc<dyn QueryService>,
}

impl FreshAuth {
    /// Checks the tokens that are in the catalog of the node.
    pub fn new(
        catalog: &Arc<Catalog>,
        clock: Arc<dyn TimeProvider>,
        queries: Arc<dyn QueryService>,
    ) -> Self {
        let tokens = TokenAuthenticator::new(Arc::clone(catalog) as _, clock);
        let rights = Arc::clone(catalog) as _;
        let inner = TokenAuthenticatorAndAuthorizer::new(Arc::new(tokens), rights);
        Self {
            inner: Arc::new(inner),
            queries,
        }
    }

    async fn refresh(&self) -> bool {
        let refreshed = self.queries.refresh().await;
        if let Err(error) = &refreshed {
            tracing::warn!(%error, "cannot refresh the tokens");
        }
        refreshed.is_ok()
    }
}

#[async_trait]
impl AuthProvider for FreshAuth {
    async fn authenticate(&self, token: Option<Vec<u8>>) -> Result<TokenId, AuthenticatorError> {
        match self.inner.authenticate(token.clone()).await {
            Err(AuthenticatorError::InvalidToken) if self.refresh().await => {
                self.inner.authenticate(token).await
            }
            result => result,
        }
    }

    /// The rights of a token do not change, and the caller looks for the database.
    async fn authorize_action(
        &self,
        subject: Option<&Subject>,
        access_request: AccessRequest,
    ) -> Result<(), ResourceAuthorizationError> {
        self.inner.authorize_action(subject, access_request).await
    }

    fn should_check_token(&self) -> bool {
        self.inner.should_check_token()
    }

    fn upcast(&self) -> Arc<dyn Authorizer> {
        Arc::new(self.clone())
    }
}

/// The Flight service uses this interface. It has the name of the database, and not its ID.
#[async_trait]
impl Authorizer for FreshAuth {
    async fn authorize(
        &self,
        token: Option<Vec<u8>>,
        permissions: &[Permission],
    ) -> Result<Authorization, Error> {
        let inner = self.inner.upcast();
        let refusal = match inner.authorize(token.clone(), permissions).await {
            Err(error @ (Error::Forbidden { .. } | Error::InvalidToken | Error::NoToken)) => error,
            result => return result,
        };
        if token.is_none() || !self.refresh().await {
            return Err(refusal);
        }
        inner.authorize(token, permissions).await
    }
}

// New. This file has no upstream source.
//! The gate before a query: a node answers a query only when it read the newest rows of the
//! bucket a short time before (design section 7, rule 11).

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The start of the text of each [`NotFresh`] error. A layer that keeps only the text of an
/// error finds the error with it.
pub const NOT_FRESH_TEXT: &str = "this node cannot read the newest rows of the bucket";

/// The node did not read the bucket in the permitted time. A result can miss rows that a
/// writer confirmed, thus the node does not answer the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotFresh(pub String);

impl fmt::Display for NotFresh {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{NOT_FRESH_TEXT}: {}", self.0)
    }
}

impl Error for NotFresh {}

/// A function that the query executor calls before each query. The function of a node waits
/// until the node has the rows that the writers confirmed before the permitted time.
#[derive(Clone)]
pub struct BeforeQuery(Arc<dyn Fn() -> BeforeQueryFuture + Send + Sync>);

/// The result of one call of a [`BeforeQuery`].
pub type BeforeQueryFuture = Pin<Box<dyn Future<Output = Result<(), NotFresh>> + Send>>;

impl BeforeQuery {
    pub fn new(function: impl Fn() -> BeforeQueryFuture + Send + Sync + 'static) -> Self {
        Self(Arc::new(function))
    }

    /// Calls the function.
    pub fn call(&self) -> BeforeQueryFuture {
        (self.0)()
    }
}

impl fmt::Debug for BeforeQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BeforeQuery")
    }
}

/// True when `error`, or one of the errors that caused it, is a [`NotFresh`] error. Some
/// layers keep only the text of the error. Thus the function also reads the text.
pub fn is_not_fresh(error: &(dyn Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if error.downcast_ref::<NotFresh>().is_some() {
            return true;
        }
        current = error.source();
    }
    error.to_string().contains(NOT_FRESH_TEXT)
}

#[cfg(test)]
mod tests {
    use datafusion::error::DataFusionError;

    use super::*;

    #[test]
    fn finds_the_error_below_other_errors_and_in_a_text() {
        let direct = DataFusionError::External(Box::new(NotFresh("no read for 5 s".into())));
        assert!(is_not_fresh(&direct));
        let wrapped = DataFusionError::Context("plan".into(), Box::new(direct));
        assert!(is_not_fresh(&wrapped));
        let text_only = DataFusionError::Execution(NotFresh("x".into()).to_string());
        assert!(is_not_fresh(&text_only));
        assert!(!is_not_fresh(&DataFusionError::Execution(
            "a different error".into()
        )));
    }
}

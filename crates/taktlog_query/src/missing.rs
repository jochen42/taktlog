//! Detects the error "an object is not in the bucket" in an error of the query path.

use std::error::Error;

/// True when `error`, or one of the errors that caused it, is the error of the object store
/// for an object that does not exist.
///
/// DataFusion, the Parquet reader, and Arrow each wrap the error of the object store. Some
/// layers keep only the text of the error. Thus the function also reads the text.
pub fn is_missing_object(error: &(dyn Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if matches!(
            error.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::NotFound { .. })
        ) {
            return true;
        }
        current = error.source();
    }
    // The text of `object_store::Error::NotFound`.
    let text = error.to_string();
    text.contains("Object at location") && text.contains("not found")
}

#[cfg(test)]
mod tests {
    use datafusion::error::DataFusionError;

    use super::*;

    fn not_found() -> object_store::Error {
        object_store::Error::NotFound {
            path: "a/b.parquet".into(),
            source: "gone".into(),
        }
    }

    #[test]
    fn finds_the_error_below_other_errors() {
        let direct = DataFusionError::ObjectStore(Box::new(not_found()));
        assert!(is_missing_object(&direct));

        let wrapped = DataFusionError::Context(
            "read".into(),
            Box::new(DataFusionError::External(Box::new(
                DataFusionError::ObjectStore(Box::new(not_found())),
            ))),
        );
        assert!(is_missing_object(&wrapped));

        let text_only = DataFusionError::Execution(not_found().to_string());
        assert!(is_missing_object(&text_only));
    }

    #[test]
    fn a_different_error_is_not_a_missing_object() {
        let other = DataFusionError::ObjectStore(Box::new(object_store::Error::NotImplemented));
        assert!(!is_missing_object(&other));
        assert!(!is_missing_object(&DataFusionError::Execution(
            "table not found".into()
        )));
    }
}

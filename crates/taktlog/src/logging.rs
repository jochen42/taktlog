//! Log configuration.

use anyhow::Context;
use tracing_subscriber::EnvFilter;

const ENV_NAME: &str = "LOG_FILTER";
const DEFAULT_FILTER: &str = "info";

/// Starts logging to stderr.
///
/// The filter comes from the flag, then from the environment variable, then from the default.
/// If the flag and the variable are different, a log line says which value is active.
pub fn init(flag: Option<&str>) -> anyhow::Result<()> {
    let from_env = std::env::var(ENV_NAME).ok().filter(|v| !v.is_empty());
    let active = flag.or(from_env.as_deref()).unwrap_or(DEFAULT_FILTER);
    let filter = EnvFilter::try_new(active)
        .with_context(|| format!("the log filter {active:?} is not valid"))?;
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    if let (Some(flag), Some(env)) = (flag, from_env.as_deref())
        && flag != env
    {
        tracing::warn!(
            active = flag,
            ignored = env,
            "the flag --log-filter overrides the environment variable {ENV_NAME}"
        );
    }
    Ok(())
}

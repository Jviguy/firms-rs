use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid map key: must be 32 alphanumeric characters")]
    InvalidMapKey,

    #[error("invalid bounding box: {0}")]
    InvalidBoundingBox(&'static str),

    #[error("day range must be between 1 and 10, got {0}")]
    InvalidDayRange(u32),

    #[error("invalid country code: {0}")]
    InvalidCountry(String),

    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("server returned {status}: {body}")]
    Api { status: u16, body: String },

    #[error("csv decode error: {0}")]
    Csv(#[from] csv_async::Error),

    #[error("unexpected csv schema for source {src}: missing column `{column}`")]
    Schema {
        src: &'static str,
        column: &'static str,
    },

    #[error("failed to parse map key status response")]
    StatusParse,

    #[error("rate limiter shut down")]
    RateLimiterClosed,

    #[error("key pool must contain at least one client")]
    EmptyPool,
}

pub type Result<T> = std::result::Result<T, Error>;

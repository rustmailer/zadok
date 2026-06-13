//! Global error types.
//!
//! Uses `snafu` for strongly-typed errors; each variant auto-records source location.
//! Maps to HTTP status codes via `poem::error::ResponseError`.

use poem::http::StatusCode;
use snafu::Snafu;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum AppError {
    #[snafu(display("[{location}] resource not found: {message}"))]
    NotFound {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("[{location}] invalid input: {message}"))]
    InvalidInput {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("[{location}] VRL script error: {message}"))]
    Vrl {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("[{location}] dispatch failed: {message}"))]
    Dispatch {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("[{location}] storage error: {source}"))]
    Storage {
        source: memdb::DbError,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("[{location}] upstream provider error: {message}"))]
    Provider {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("[{location}] crypto error: {message}"))]
    Crypto {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

impl poem::error::ResponseError for AppError {
    fn status(&self) -> StatusCode {
        match self {
            AppError::NotFound { .. } => StatusCode::NOT_FOUND,
            AppError::InvalidInput { .. } => StatusCode::BAD_REQUEST,
            AppError::Vrl { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            AppError::Dispatch { .. } | AppError::Provider { .. } => StatusCode::BAD_GATEWAY,
            AppError::Storage { .. } | AppError::Crypto { .. } => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

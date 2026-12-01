use serde::{Deserialize, Serialize};

/// Representation of a REST v4 error response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorResponse {
    /// Millisecond unix timestamp of the error.
    pub timestamp: i64,
    /// HTTP status code.
    pub status: u16,
    /// HTTP status code reason phrase.
    pub error: String,
    /// Stack trace when `trace=true` is passed as query param.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<String>,
    /// Error message.
    pub message: String,
    /// Request path.
    pub path: String,
}

use axum::http::StatusCode;

/// Stable, machine-readable error body that preserves the legacy string-valued
/// `error` field. New and migrated routes should use this helper.
pub fn body(code: impl Into<String>, message: impl Into<String>) -> serde_json::Value {
    serde_json::json!({
        "error": message.into(),
        "code": code.into(),
    })
}

/// Generic stable code for routes whose contract is based on HTTP status.
/// Subsystems may use a more specific code when the failure has a stable,
/// route-specific meaning.
pub fn code_for_status(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => "invalid_request",
        StatusCode::UNAUTHORIZED => "unauthorized",
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::CONFLICT => "conflict",
        StatusCode::PAYLOAD_TOO_LARGE => "payload_too_large",
        StatusCode::UNPROCESSABLE_ENTITY => "unsupported_operation",
        StatusCode::TOO_MANY_REQUESTS => "rate_limited",
        StatusCode::SERVICE_UNAVAILABLE => "service_unavailable",
        _ if status.is_server_error() => "internal_error",
        _ => "request_failed",
    }
}

/// Build a backwards-compatible error body for a route that only needs the
/// broad HTTP error category.
pub fn from_status(status: StatusCode, message: impl Into<String>) -> serde_json::Value {
    body(code_for_status(status), message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_codes_map_to_stable_error_categories() {
        assert_eq!(code_for_status(StatusCode::BAD_REQUEST), "invalid_request");
        assert_eq!(code_for_status(StatusCode::UNAUTHORIZED), "unauthorized");
        assert_eq!(code_for_status(StatusCode::FORBIDDEN), "forbidden");
        assert_eq!(code_for_status(StatusCode::NOT_FOUND), "not_found");
        assert_eq!(code_for_status(StatusCode::CONFLICT), "conflict");
        assert_eq!(
            code_for_status(StatusCode::PAYLOAD_TOO_LARGE),
            "payload_too_large"
        );
        assert_eq!(
            code_for_status(StatusCode::INTERNAL_SERVER_ERROR),
            "internal_error"
        );
    }

    #[test]
    fn error_body_keeps_legacy_string_field_and_adds_code() {
        let body = from_status(StatusCode::NOT_FOUND, "missing file");
        assert_eq!(body["error"], "missing file");
        assert_eq!(body["code"], "not_found");
        assert!(body["error"].is_string());
    }
}

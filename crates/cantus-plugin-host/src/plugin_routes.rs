use cantus_plugin_api::HttpRoute;
use std::collections::{BTreeSet, HashMap};
use tracing::warn;

const METHOD_PUNCTUATION: &[u8] = b"!#$%&'*+-.^_`|~";

pub(crate) fn normalize_routes(plugin: &str, routes: &mut Vec<HttpRoute>) {
    let mut valid = Vec::with_capacity(routes.len());
    for route in routes.drain(..) {
        match normalize_route(&route) {
            Ok(route) => valid.push(route),
            Err(error) => warn!(
                target: "cantus::plugin",
                plugin = %plugin,
                path = %route.path,
                error = %error,
                "ignoring invalid plugin HTTP route"
            ),
        }
    }
    *routes = valid;
}

fn normalize_route(route: &HttpRoute) -> Result<HttpRoute, String> {
    validate_pattern(&route.path)?;
    let mut methods = Vec::with_capacity(route.methods.len());
    for method in &route.methods {
        let normalized = method.trim().to_ascii_uppercase();
        if !valid_method(&normalized) {
            return Err(format!("invalid HTTP method `{method}`"));
        }
        if !methods.contains(&normalized) {
            methods.push(normalized);
        }
    }
    Ok(HttpRoute {
        path: route.path.clone(),
        methods,
        streaming: route.streaming,
    })
}

fn valid_method(method: &str) -> bool {
    !method.is_empty()
        && method.bytes().all(|byte| {
            byte.is_ascii_uppercase() || byte.is_ascii_digit() || METHOD_PUNCTUATION.contains(&byte)
        })
}

fn validate_pattern(path: &str) -> Result<(), String> {
    if !path.starts_with('/') {
        return Err("route path must start with `/`".into());
    }
    if path.bytes().any(|byte| {
        byte.is_ascii_control() || byte.is_ascii_whitespace() || byte == b'?' || byte == b'#'
    }) {
        return Err("route path must not contain whitespace, `?`, or `#`".into());
    }
    if path == "/" {
        return Ok(());
    }
    let raw = path.strip_prefix('/').unwrap_or(path);
    let mut names = BTreeSet::new();
    let segments: Vec<&str> = raw.split('/').collect();
    let last_index = segments.len().saturating_sub(1);
    for (index, segment) in segments.iter().enumerate() {
        if segment.is_empty() {
            return Err("route path must not contain an empty segment".into());
        }
        if let Some(inner) = segment.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
            let (wildcard, name) = inner
                .strip_prefix('*')
                .map_or((false, inner), |rest| (true, rest));
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
            {
                return Err(format!("invalid parameter name in `{segment}`"));
            }
            if wildcard && index != last_index {
                return Err("wildcard parameter must be the last segment".into());
            }
            if !names.insert(name) {
                return Err(format!("duplicate parameter `{name}`"));
            }
        } else if segment.contains('{') || segment.contains('}') || segment.contains('*') {
            return Err(format!("malformed parameter segment `{segment}`"));
        }
    }
    Ok(())
}

fn split_path(path: &str) -> Option<Vec<&str>> {
    let rest = path.strip_prefix('/')?;
    if rest.is_empty() {
        return Some(Vec::new());
    }
    Some(rest.split('/').collect())
}

fn parameter_name(segment: &str) -> Option<&str> {
    segment
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
        .filter(|name| !name.starts_with('*'))
}

pub(crate) fn match_path(pattern: &str, path: &str) -> Option<HashMap<String, String>> {
    let pattern_segments = split_path(pattern)?;
    let request_segments = split_path(path)?;
    let mut params = HashMap::new();

    for (index, segment) in pattern_segments.iter().enumerate() {
        if let Some(name) = segment
            .strip_prefix("{*")
            .and_then(|rest| rest.strip_suffix('}'))
        {
            if index > request_segments.len() {
                return None;
            }
            params.insert(name.to_string(), request_segments[index..].join("/"));
            return Some(params);
        }
        let value = request_segments.get(index)?;
        if let Some(name) = parameter_name(segment) {
            params.insert(name.to_string(), (*value).to_string());
        } else if segment != value {
            return None;
        }
    }

    (pattern_segments.len() == request_segments.len()).then_some(params)
}

pub(crate) fn allows_method(route: &HttpRoute, method: &str) -> bool {
    route.methods.is_empty()
        || route
            .methods
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(method))
}

pub(crate) fn route_summary(routes: &[HttpRoute]) -> Vec<String> {
    routes
        .iter()
        .map(|route| {
            if route.methods.is_empty() {
                format!("* {}", route.path)
            } else {
                format!("{} {}", route.methods.join(","), route.path)
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_exact_and_parameterized_paths() {
        assert_eq!(
            match_path("/v4/loadstream", "/v4/loadstream"),
            Some(HashMap::new())
        );
        assert!(match_path("/v4/loadstream", "/v4/loadstream/extra").is_none());
        let params = match_path("/v4/tracks/{id}", "/v4/tracks/abc").unwrap();
        assert_eq!(params.get("id").map(String::as_str), Some("abc"));
        let params = match_path("/v4/files/{*path}", "/v4/files/a/b.webm").unwrap();
        assert_eq!(params.get("path").map(String::as_str), Some("a/b.webm"));
        let params = match_path("/v4/files/{*path}", "/v4/files").unwrap();
        assert_eq!(params.get("path").map(String::as_str), Some(""));
    }

    #[test]
    fn normalizes_methods_and_rejects_bad_patterns() {
        let mut routes = vec![
            HttpRoute {
                path: "/v4/loadstream".into(),
                methods: vec!["get".into(), "GET".into(), "post".into()],
                streaming: true,
            },
            HttpRoute {
                path: "no-slash".into(),
                methods: Vec::new(),
                streaming: false,
            },
            HttpRoute {
                path: "/v4/{*rest}/bad".into(),
                methods: Vec::new(),
                streaming: true,
            },
        ];
        normalize_routes("test", &mut routes);
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].methods, vec!["GET", "POST"]);
        assert!(routes[0].streaming);
    }
}

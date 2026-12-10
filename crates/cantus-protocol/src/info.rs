use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

/// Server information returned by `/v4/info`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Info {
    pub version: Version,
    pub build_time: i64,
    pub git: Git,
    pub jvm: String,
    pub lavaplayer: String,
    pub source_managers: Vec<String>,
    pub filters: Vec<String>,
    pub plugins: Vec<PluginInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Version {
    pub semver: String,
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
    pub pre_release: Option<String>,
}

impl Version {
    /// Parses a semver string into a `Version`.
    #[must_use]
    pub fn from_semver(semver: &str) -> Self {
        let (core, pre_release) = match semver.split_once('-') {
            Some((c, p)) => (c, Some(p.to_string())),
            None => (semver, None),
        };
        let mut parts = core.split('.');
        let major = parts.next().and_then(|s| s.parse().ok());
        let minor = parts.next().and_then(|s| s.parse().ok());
        let patch = parts.next().and_then(|s| s.parse().ok());

        match (major, minor, patch, parts.next()) {
            (Some(major), Some(minor), Some(patch), None) => Self {
                semver: semver.to_string(),
                major,
                minor,
                patch,
                pre_release,
            },
            _ => Self {
                semver: semver.to_string(),
                major: 0,
                minor: 0,
                patch: 0,
                pre_release: None,
            },
        }
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.major
            .cmp(&other.major)
            .then_with(|| self.minor.cmp(&other.minor))
            .then_with(|| self.patch.cmp(&other.patch))
            .then_with(|| {
                compare_pre_release(self.pre_release.as_deref(), other.pre_release.as_deref())
            })
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn compare_pre_release(a: Option<&str>, b: Option<&str>) -> Ordering {
    let a_empty = a.is_none_or(str::is_empty);
    let b_empty = b.is_none_or(str::is_empty);
    match (a_empty, b_empty) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        (false, false) => {}
    }

    let comps1: Vec<&str> = a.unwrap_or_default().split('.').collect();
    let comps2: Vec<&str> = b.unwrap_or_default().split('.').collect();
    let max_len = comps1.len().max(comps2.len());

    for i in 0..max_len {
        let Some(c1) = comps1.get(i).copied() else {
            return Ordering::Less;
        };
        let Some(c2) = comps2.get(i).copied() else {
            return Ordering::Greater;
        };
        match (c1.parse::<u64>(), c2.parse::<u64>()) {
            (Ok(n1), Ok(n2)) => match n1.cmp(&n2) {
                Ordering::Equal => {}
                ord => return ord,
            },
            (Ok(_), Err(_)) => return Ordering::Less,
            (Err(_), Ok(_)) => return Ordering::Greater,
            (Err(_), Err(_)) => match c1.cmp(c2) {
                Ordering::Equal => {}
                ord => return ord,
            },
        }
    }
    Ordering::Equal
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Git {
    pub branch: String,
    pub commit: String,
    pub commit_time: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginInfo {
    pub name: String,
    pub version: String,
}

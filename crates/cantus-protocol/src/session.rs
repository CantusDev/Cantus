use crate::omissible::Omissible;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Session {
    pub resuming: bool,
    pub timeout: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdate {
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub resuming: Omissible<bool>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub timeout: Omissible<u64>,
}

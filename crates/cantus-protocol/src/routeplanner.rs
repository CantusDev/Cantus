use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoutePlannerFreeAddress {
    pub address: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "class", content = "details")]
pub enum RoutePlannerStatus {
    #[serde(rename = "RotatingIpRoutePlanner", rename_all = "camelCase")]
    RotatingIpRoutePlanner {
        ip_block: IpBlockStatus,
        failing_addresses: Vec<FailingAddress>,
        rotate_index: String,
        ip_index: String,
        current_address: String,
    },
    #[serde(rename = "NanoIpRoutePlanner", rename_all = "camelCase")]
    NanoIpRoutePlanner {
        ip_block: IpBlockStatus,
        failing_addresses: Vec<FailingAddress>,
        current_address_index: String,
    },
    #[serde(rename = "RotatingNanoIpRoutePlanner", rename_all = "camelCase")]
    RotatingNanoIpRoutePlanner {
        ip_block: IpBlockStatus,
        failing_addresses: Vec<FailingAddress>,
        block_index: String,
        current_address_index: String,
    },
    #[serde(rename = "BalancingIpRoutePlanner", rename_all = "camelCase")]
    BalancingIpRoutePlanner {
        ip_block: IpBlockStatus,
        failing_addresses: Vec<FailingAddress>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FailingAddress {
    pub failing_address: String,
    pub failing_timestamp: i64,
    pub failing_time: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpBlockStatus {
    #[serde(rename = "type")]
    pub block_type: IpBlockType,
    pub size: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IpBlockType {
    #[serde(rename = "Inet4Address")]
    Inet4Address,
    #[serde(rename = "Inet6Address")]
    Inet6Address,
}

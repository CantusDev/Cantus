use cantus_protocol::{FailingAddress, IpBlockStatus, IpBlockType, RoutePlannerStatus};
use ipnet::IpNet;
use parking_lot::Mutex;
use rand::RngExt;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannerStrategy {
    Rotating,
    Nano,
    RotatingNano,
    Balancing,
}

#[derive(Debug, Clone)]
pub struct RoutePlannerConfig {
    pub cidrs: Vec<IpNet>,
    pub exclude_ips: Vec<IpAddr>,
    pub strategy: PlannerStrategy,
    pub retry_limit: i32,
}

pub struct RoutePlanner {
    strategy: PlannerStrategy,
    blocks: Vec<IpNet>,
    exclude: Vec<IpAddr>,
    state: Mutex<PlannerState>,
}

struct PlannerState {
    rotate_index: u128,
    ip_index: u128,
    block_index: usize,
    failing: HashMap<IpAddr, i64>,
}

impl RoutePlanner {
    #[must_use]
    pub fn new(cfg: RoutePlannerConfig) -> Self {
        let _ = cfg.retry_limit;
        Self {
            strategy: cfg.strategy,
            blocks: cfg.cidrs,
            exclude: cfg.exclude_ips,
            state: Mutex::new(PlannerState {
                rotate_index: 0,
                ip_index: 0,
                block_index: 0,
                failing: HashMap::new(),
            }),
        }
    }

    pub fn next_address(&self) -> Option<IpAddr> {
        if self.blocks.is_empty() {
            return None;
        }
        let mut st = self.state.lock();
        let block = self.blocks[st.block_index % self.blocks.len()];
        let size = block_size(&block);
        if size == 0 {
            return None;
        }

        for _ in 0..16 {
            let idx = match self.strategy {
                PlannerStrategy::Rotating => {
                    let cur = st.ip_index % size;
                    st.ip_index = st.ip_index.wrapping_add(1);
                    cur
                }
                PlannerStrategy::Nano | PlannerStrategy::RotatingNano => {
                    let cur = st.ip_index % size;
                    st.ip_index = st.ip_index.wrapping_add(1);
                    if self.strategy == PlannerStrategy::RotatingNano && cur == 0 {
                        st.block_index = (st.block_index + 1) % self.blocks.len();
                    }
                    cur
                }
                PlannerStrategy::Balancing => {
                    let mut rng = rand::rng();
                    if let Ok(limit) = u64::try_from(size) {
                        u128::from(rng.random_range(0..limit))
                    } else {
                        u128::from(rng.random::<u64>())
                    }
                }
            };

            let ip = nth_address(&block, idx);
            if !self.exclude.contains(&ip) && !st.failing.contains_key(&ip) {
                return Some(ip);
            }
        }
        None
    }

    pub fn mark_failing(&self, addr: IpAddr) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        self.state.lock().failing.insert(addr, now_ms);
    }

    pub fn free_address(&self, addr: IpAddr) -> bool {
        self.state.lock().failing.remove(&addr).is_some()
    }

    pub fn free_all(&self) {
        self.state.lock().failing.clear();
    }

    pub fn status(&self) -> Option<RoutePlannerStatus> {
        let first = self.blocks.first()?;
        let st = self.state.lock();

        let block_type = match first {
            IpNet::V4(_) => IpBlockType::Inet4Address,
            IpNet::V6(_) => IpBlockType::Inet6Address,
        };
        let total_size: u128 = self.blocks.iter().map(block_size).sum();
        let ip_block = IpBlockStatus {
            block_type,
            size: total_size.to_string(),
        };

        let failing_addresses = st
            .failing
            .iter()
            .map(|(ip, ts)| FailingAddress {
                failing_address: ip.to_string(),
                failing_timestamp: *ts,
                failing_time: ts.to_string(),
            })
            .collect();

        let current_ip = nth_address(first, st.ip_index % block_size(first).max(1)).to_string();

        Some(match self.strategy {
            PlannerStrategy::Rotating => RoutePlannerStatus::RotatingIpRoutePlanner {
                ip_block,
                failing_addresses,
                rotate_index: st.rotate_index.to_string(),
                ip_index: st.ip_index.to_string(),
                current_address: current_ip,
            },
            PlannerStrategy::Nano => RoutePlannerStatus::NanoIpRoutePlanner {
                ip_block,
                failing_addresses,
                current_address_index: st.ip_index.to_string(),
            },
            PlannerStrategy::RotatingNano => RoutePlannerStatus::RotatingNanoIpRoutePlanner {
                ip_block,
                failing_addresses,
                block_index: st.block_index.to_string(),
                current_address_index: st.ip_index.to_string(),
            },
            PlannerStrategy::Balancing => RoutePlannerStatus::BalancingIpRoutePlanner {
                ip_block,
                failing_addresses,
            },
        })
    }
}

fn block_size(net: &IpNet) -> u128 {
    match net {
        IpNet::V4(v4) => {
            let host_bits = 32 - u32::from(v4.prefix_len());
            if host_bits >= 32 {
                1u128 << 32
            } else {
                1u128 << host_bits
            }
        }
        IpNet::V6(v6) => {
            let host_bits = 128 - u32::from(v6.prefix_len());
            if host_bits >= 127 {
                u128::MAX
            } else {
                1u128 << host_bits
            }
        }
    }
}

fn nth_address(net: &IpNet, idx: u128) -> IpAddr {
    match net {
        IpNet::V4(v4) => {
            let base = u32::from(v4.network());
            let offset = u32::try_from(idx % (1u128 << 32)).unwrap_or(0);
            let addr = base.wrapping_add(offset);
            IpAddr::V4(Ipv4Addr::from(addr))
        }
        IpNet::V6(v6) => {
            let base = u128::from(v6.network());
            let addr = base.wrapping_add(idx);
            IpAddr::V6(Ipv6Addr::from(addr))
        }
    }
}

use cantus_protocol::{FailingAddress, IpBlockStatus, IpBlockType, RoutePlannerStatus};
use ipnet::IpNet;
use parking_lot::Mutex;
use rand::RngExt;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const FAILING_TTL: Duration = Duration::from_hours(7 * 24);
const BLOCK64: u128 = 1u128 << 64;
const MAX_SKIPS: usize = 4096;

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
    retry_limit: i32,
    started: Instant,
    state: Mutex<PlannerState>,
}

struct PlannerState {
    rotate_index: u128,
    index: u128,
    block_index: u128,
    block_started: Instant,
    failing: HashMap<IpAddr, i64>,
}

impl RoutePlanner {
    #[must_use]
    pub fn new(cfg: RoutePlannerConfig) -> Self {
        Self {
            strategy: cfg.strategy,
            blocks: cfg.cidrs,
            exclude: cfg.exclude_ips,
            retry_limit: cfg.retry_limit,
            started: Instant::now(),
            state: Mutex::new(PlannerState {
                rotate_index: 0,
                index: 0,
                block_index: 0,
                block_started: Instant::now(),
                failing: HashMap::new(),
            }),
        }
    }

    #[must_use]
    pub const fn retry_limit(&self) -> i32 {
        self.retry_limit
    }

    pub fn next_address(&self) -> Option<IpAddr> {
        if self.blocks.is_empty() {
            return None;
        }
        let total = self.total_size();
        if total == 0 {
            return None;
        }
        let mut st = self.state.lock();
        let result = match self.strategy {
            PlannerStrategy::Rotating => {
                if st.index == 0 {
                    let _ = self.advance_rotating(&mut st, 0);
                }
                self.address_at(st.index.saturating_sub(1))
            }
            PlannerStrategy::Nano => {
                let offset = self.started.elapsed().as_nanos();
                self.first_available(&st, offset)
            }
            PlannerStrategy::RotatingNano => {
                let offset = st.block_started.elapsed().as_nanos();
                let start = st.block_index.wrapping_mul(BLOCK64).wrapping_add(offset);
                self.first_available(&st, start)
            }
            PlannerStrategy::Balancing => {
                let mut rng = rand::rng();
                let limit = u64::try_from(total).unwrap_or(u64::MAX);
                let mut chosen = None;
                for _ in 0..MAX_SKIPS {
                    let idx = u128::from(rng.random_range(0..limit));
                    if let Some(ip) = self.address_at(idx)
                        && self.is_available(&st, ip)
                    {
                        chosen = Some(ip);
                        break;
                    }
                }
                chosen
            }
        };
        drop(st);
        result
    }

    pub fn mark_failing(&self, addr: IpAddr) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        let mut st = self.state.lock();
        st.failing.insert(addr, now_ms);
        match self.strategy {
            PlannerStrategy::Rotating => {
                let total = self.total_size();
                if total == 0 {
                    return;
                }
                st.rotate_index = st.rotate_index.wrapping_add(1);
                let start = st.index;
                let _ = self.advance_rotating(&mut st, start);
            }
            PlannerStrategy::RotatingNano => {
                st.block_index = st.block_index.wrapping_add(1);
                st.block_started = Instant::now();
            }
            PlannerStrategy::Nano | PlannerStrategy::Balancing => {}
        }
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

        let mut failing_addresses: Vec<FailingAddress> = st
            .failing
            .iter()
            .map(|(ip, ts)| FailingAddress {
                failing_address: ip.to_string(),
                failing_timestamp: *ts,
                failing_time: java_date_string(*ts),
            })
            .collect();
        failing_addresses.sort_by(|a, b| {
            a.failing_timestamp
                .cmp(&b.failing_timestamp)
                .then_with(|| a.failing_address.cmp(&b.failing_address))
        });

        Some(match self.strategy {
            PlannerStrategy::Rotating => RoutePlannerStatus::RotatingIpRoutePlanner {
                ip_block,
                failing_addresses,
                rotate_index: st.rotate_index.to_string(),
                ip_index: st.index.to_string(),
                current_address: self
                    .address_at(st.index.saturating_sub(1))
                    .map_or_else(String::new, |ip| ip.to_string()),
            },
            PlannerStrategy::Nano => RoutePlannerStatus::NanoIpRoutePlanner {
                ip_block,
                failing_addresses,
                current_address_index: self.started.elapsed().as_nanos().to_string(),
            },
            PlannerStrategy::RotatingNano => RoutePlannerStatus::RotatingNanoIpRoutePlanner {
                ip_block,
                failing_addresses,
                block_index: st.block_index.to_string(),
                current_address_index: st.block_started.elapsed().as_nanos().to_string(),
            },
            PlannerStrategy::Balancing => RoutePlannerStatus::BalancingIpRoutePlanner {
                ip_block,
                failing_addresses,
            },
        })
    }

    fn total_size(&self) -> u128 {
        self.blocks.iter().map(block_size).sum()
    }

    fn address_at(&self, index: u128) -> Option<IpAddr> {
        let total = self.total_size();
        if total == 0 {
            return None;
        }
        let mut remaining = index % total;
        for block in &self.blocks {
            let size = block_size(block);
            if remaining < size {
                return Some(nth_address(block, remaining));
            }
            remaining -= size;
        }
        None
    }

    fn is_available(&self, st: &PlannerState, ip: IpAddr) -> bool {
        !self.exclude.contains(&ip) && !is_failing(st, ip)
    }

    fn first_available(&self, st: &PlannerState, start: u128) -> Option<IpAddr> {
        for step in 0..MAX_SKIPS {
            let index = start.wrapping_add(step as u128);
            let ip = self.address_at(index)?;
            if self.is_available(st, ip) {
                return Some(ip);
            }
        }
        None
    }

    fn advance_rotating(&self, st: &mut PlannerState, start: u128) -> Option<IpAddr> {
        for step in 0..MAX_SKIPS {
            let index = start.wrapping_add(step as u128);
            let ip = self.address_at(index)?;
            if self.is_available(st, ip) {
                st.index = index.wrapping_add(1);
                return Some(ip);
            }
        }
        None
    }
}

fn is_failing(st: &PlannerState, ip: IpAddr) -> bool {
    let Some(ts) = st.failing.get(&ip) else {
        return false;
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    now_ms.saturating_sub(*ts) < i64::try_from(FAILING_TTL.as_millis()).unwrap_or(i64::MAX)
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = i128::from(days) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    (
        i64::try_from(year).unwrap_or(0),
        u32::try_from(month).unwrap_or(1),
        u32::try_from(day).unwrap_or(1),
    )
}

fn java_date_string(epoch_ms: i64) -> String {
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];

    let days = epoch_ms.div_euclid(86_400_000);
    let ms_of_day = epoch_ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let weekday = usize::try_from((days + 4).rem_euclid(7)).unwrap_or(0);
    let hour = ms_of_day / 3_600_000;
    let minute = ms_of_day % 3_600_000 / 60_000;
    let second = ms_of_day % 60_000 / 1000;

    format!(
        "{} {} {:02} {} {:02}:{:02}:{:02} GMT+0000 (Coordinated Universal Time)",
        WEEKDAYS[weekday],
        MONTHS[usize::try_from(month - 1).unwrap_or(0)],
        day,
        year,
        hour,
        minute,
        second
    )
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

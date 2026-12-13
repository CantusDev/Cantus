use cantus_protocol::{LoadResult, RoutePlannerStatus};
use cantus_sources::{
    LocalAudioSourceManager, PlannerStrategy, RoutePlanner, RoutePlannerConfig,
    SourceManagerRegistry,
};
use std::net::IpAddr;
use std::sync::Arc;

fn planner(strategy: PlannerStrategy, cidrs: &[&str], exclude: &[&str]) -> RoutePlanner {
    RoutePlanner::new(RoutePlannerConfig {
        cidrs: cidrs.iter().map(|c| c.parse().unwrap()).collect(),
        exclude_ips: exclude.iter().map(|ip| ip.parse().unwrap()).collect(),
        strategy,
        retry_limit: 4,
    })
}

#[test]
fn rotating_keeps_its_address_until_a_ban() {
    let planner = planner(
        PlannerStrategy::Rotating,
        &["127.0.0.0/29"],
        &["127.0.0.0", "127.0.0.7"],
    );

    let first = planner.next_address().unwrap();
    assert_eq!(first, "127.0.0.1".parse::<IpAddr>().unwrap());
    assert_eq!(planner.next_address().unwrap(), first);
    assert_eq!(planner.next_address().unwrap(), first);

    planner.mark_failing(first);
    let second = planner.next_address().unwrap();
    assert_eq!(second, "127.0.0.2".parse::<IpAddr>().unwrap());

    match planner.status().unwrap() {
        RoutePlannerStatus::RotatingIpRoutePlanner {
            rotate_index,
            ip_index,
            current_address,
            ..
        } => {
            assert_eq!(rotate_index, "1");
            assert_eq!(ip_index, "3");
            assert_eq!(current_address, second.to_string());
        }
        other => panic!("unexpected status variant: {other:?}"),
    }

    assert!(planner.free_address(first));
    assert!(!planner.free_address(first));
    assert_eq!(planner.next_address().unwrap(), second);
}

#[test]
fn rotating_skips_excluded_and_failing_addresses() {
    let planner = planner(
        PlannerStrategy::Rotating,
        &["127.0.0.0/29"],
        &["127.0.0.0", "127.0.0.1", "127.0.0.7"],
    );
    assert_eq!(
        planner.next_address().unwrap(),
        "127.0.0.2".parse::<IpAddr>().unwrap()
    );
    planner.mark_failing("127.0.0.2".parse().unwrap());
    assert_eq!(
        planner.next_address().unwrap(),
        "127.0.0.3".parse::<IpAddr>().unwrap()
    );
}

#[test]
fn nano_uses_a_time_based_offset() {
    let planner = planner(PlannerStrategy::Nano, &["2001:db8::/64"], &[]);
    let first = planner.next_address().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    let second = planner.next_address().unwrap();
    assert_ne!(first, second);
    match planner.status().unwrap() {
        RoutePlannerStatus::NanoIpRoutePlanner {
            current_address_index,
            ..
        } => assert!(current_address_index.parse::<u128>().unwrap() > 0),
        other => panic!("unexpected status variant: {other:?}"),
    }
}

#[test]
fn rotating_nano_switches_blocks_on_ban() {
    let planner = planner(
        PlannerStrategy::RotatingNano,
        &["2001:db8::/64", "2001:db9::/64"],
        &[],
    );
    let first = planner.next_address().unwrap();
    assert!(first.to_string().starts_with("2001:db8:"));

    planner.mark_failing(first);
    let second = planner.next_address().unwrap();
    assert!(second.to_string().starts_with("2001:db9:"));

    match planner.status().unwrap() {
        RoutePlannerStatus::RotatingNanoIpRoutePlanner {
            failing_addresses,
            block_index,
            current_address_index,
            ..
        } => {
            assert_eq!(failing_addresses.len(), 1);
            assert_eq!(failing_addresses[0].failing_address, first.to_string());
            assert_eq!(block_index, "1");
            assert!(current_address_index.parse::<u128>().unwrap() > 0);
        }
        other => panic!("unexpected status variant: {other:?}"),
    }
}

#[test]
fn balancing_stays_inside_the_block() {
    let planner = planner(PlannerStrategy::Balancing, &["127.0.0.0/24"], &[]);
    for _ in 0..32 {
        let ip = planner.next_address().unwrap();
        assert!(ip.to_string().starts_with("127.0.0."));
    }
    assert_eq!(
        planner.retry_limit(),
        4,
        "retry limit must be preserved from the config"
    );
}

#[test]
fn failed_addresses_can_be_freed_individually_and_in_bulk() {
    let planner = planner(PlannerStrategy::Rotating, &["127.0.0.0/29"], &[]);
    let first = planner.next_address().unwrap();
    planner.mark_failing(first);
    assert!(planner.free_address(first));

    let second = planner.next_address().unwrap();
    planner.mark_failing(second);
    planner.free_all();
    match planner.status().unwrap() {
        RoutePlannerStatus::RotatingIpRoutePlanner {
            failing_addresses, ..
        } => assert_eq!(
            failing_addresses,
            [] as [cantus_protocol::FailingAddress; 0]
        ),
        other => panic!("unexpected status variant: {other:?}"),
    }
}

#[tokio::test]
async fn local_source_manager_returns_empty_for_missing_file() {
    let mut reg = SourceManagerRegistry::new();
    reg.register(Arc::new(LocalAudioSourceManager));
    assert_eq!(reg.source_names(), vec!["local"]);

    let res = reg
        .load_item("/tmp/cantus_nonexistent_audio_12345.mp3")
        .await;
    assert_eq!(res, cantus_protocol::LoadResult::empty());
}

#[tokio::test]
async fn media_sources_are_registered_and_ignore_foreign_urls() {
    let client = reqwest::Client::new();
    let mut registry = SourceManagerRegistry::new();
    registry.register(Arc::new(cantus_sources::TwitchAudioSourceManager::new(
        client.clone(),
    )));
    registry.register(Arc::new(cantus_sources::VimeoAudioSourceManager::new(
        client.clone(),
    )));
    registry.register(Arc::new(cantus_sources::NicoAudioSourceManager::new(
        client,
    )));

    let names = registry.source_names();
    assert_eq!(names, vec!["twitch", "vimeo", "niconico"]);
    assert!(matches!(
        registry.load_item("https://example.com/watch/1").await,
        LoadResult::Empty(None)
    ));
}

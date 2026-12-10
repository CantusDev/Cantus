use cantus_protocol::RoutePlannerStatus;
use cantus_sources::{
    LocalAudioSourceManager, PlannerStrategy, RoutePlanner, RoutePlannerConfig,
    SourceManagerRegistry,
};
use std::net::IpAddr;
use std::sync::Arc;

#[test]
fn route_planner_ipv6_and_failing_address_lifecycle() {
    let planner = RoutePlanner::new(RoutePlannerConfig {
        cidrs: vec!["2001:db8::/64".parse().unwrap()],
        exclude_ips: vec!["2001:db8::".parse().unwrap()],
        strategy: PlannerStrategy::RotatingNano,
        retry_limit: -1,
    });

    let ip1 = planner.next_address().unwrap();
    let ip2 = planner.next_address().unwrap();
    assert_ne!(ip1, ip2);

    planner.mark_failing(ip1);
    let status = planner.status().unwrap();
    match status {
        RoutePlannerStatus::RotatingNanoIpRoutePlanner {
            failing_addresses, ..
        } => {
            assert_eq!(failing_addresses.len(), 1);
            assert_eq!(failing_addresses[0].failing_address, ip1.to_string());
        }
        other => panic!("unexpected status variant: {other:?}"),
    }

    assert!(planner.free_address(ip1));
    assert!(!planner.free_address(ip1));

    let ip3: IpAddr = "2001:db8::99".parse().unwrap();
    planner.mark_failing(ip3);
    planner.free_all();
    match planner.status().unwrap() {
        RoutePlannerStatus::RotatingNanoIpRoutePlanner {
            failing_addresses, ..
        } => assert!(failing_addresses.is_empty()),
        _ => unreachable!(),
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

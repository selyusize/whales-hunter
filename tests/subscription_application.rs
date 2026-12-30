use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;
use whales::{
    InstrumentKey, MarketKind, MarketVenue,
    subscriptions::{
        Application, Declaration, EventType, Operation, Principal, PutRequest, SupportedProfiles,
    },
};

fn key(symbol: &str) -> InstrumentKey {
    InstrumentKey {
        venue: MarketVenue::Bybit,
        market: MarketKind::LinearPerpetual,
        symbol: symbol.into(),
    }
}

fn declaration(
    previous: Option<&Declaration>,
    id: &str,
    rev: u64,
    symbols: &[&str],
    profile: &str,
    enabled: bool,
) -> Declaration {
    let request: PutRequest = serde_json::from_value(serde_json::json!({
        "expected_revision": rev,
        "spec": {"enabled": enabled, "venue": "bybit", "market": "linear", "symbols": symbols,
            "profile": profile, "events": ["observation.flow_burst.v1"],
            "required_quality": "complete", "max_age_ms": 2000}
    }))
    .unwrap();
    Declaration::next(
        previous,
        &Principal::new(id.into(), false).unwrap(),
        id,
        rev,
        request.spec,
    )
    .unwrap()
}

fn profiles() -> SupportedProfiles {
    HashMap::from([
        (
            (key("BTCUSDT"), "flow-1s-v1".into()),
            BTreeSet::from([EventType::FlowBurst]),
        ),
        (
            (key("BTCUSDT"), "flow-2s-v1".into()),
            BTreeSet::from([EventType::FlowBurst]),
        ),
        (
            (key("ETHUSDT"), "flow-1s-v1".into()),
            BTreeSet::from([EventType::FlowBurst]),
        ),
    ])
}

#[test]
fn shared_physical_subscription_requires_ack_and_independent_calculation() {
    let mut runtime = Application::new(profiles());
    let session = Uuid::new_v4();
    runtime.begin_session(MarketVenue::Bybit, session);
    let one = declaration(None, "one", 0, &["BTCUSDT"], "flow-1s-v1", true);
    let two = declaration(None, "two", 0, &["BTCUSDT"], "flow-2s-v1", true);
    let commands = runtime.reconcile(&[one.clone(), two.clone()]).unwrap();
    assert_eq!(commands.len(), 1);
    let sub = &commands[0];
    assert_eq!(sub.operation, Operation::Subscribe);
    assert_eq!(sub.key, key("BTCUSDT"));
    assert_eq!(sub.session, session);
    assert!(
        runtime
            .reconcile(&[two.clone(), one.clone()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(runtime.candidate("one"), None);
    assert!(runtime.acknowledge(sub, true));
    assert!(!runtime.acknowledge(sub, true));
    assert_eq!(runtime.candidate("one"), None);
    let profiles = runtime.reconcile(&[one.clone(), two.clone()]).unwrap();
    assert_eq!(profiles.len(), 2);
    assert_eq!(
        profiles[0].operation,
        Operation::StartProfile("flow-1s-v1".into())
    );
    assert!(runtime.acknowledge(&profiles[0], true));
    assert_eq!(runtime.candidate("one"), Some(1));
    assert_eq!(runtime.candidate("two"), None);
    assert!(runtime.acknowledge(&profiles[1], true));
    assert_eq!(runtime.candidate("two"), Some(1));
    assert!(runtime.route_candidate("one", 1, &sub.key, "flow-1s-v1", EventType::FlowBurst));
    assert!(!runtime.route_candidate("one", 1, &sub.key, "flow-2s-v1", EventType::FlowBurst));
    assert!(!runtime.route_candidate("one", 1, &sub.key, "flow-1s-v1", EventType::LargeTrade));

    let off = declaration(Some(&one), "one", 1, &["BTCUSDT"], "flow-1s-v1", false);
    let stop = runtime.reconcile(&[off.clone(), two.clone()]).unwrap();
    assert_eq!(stop.len(), 1);
    assert_eq!(
        stop[0].operation,
        Operation::StopProfile("flow-1s-v1".into())
    );
    assert_eq!(runtime.candidate("one"), None);
    assert!(runtime.acknowledge(&stop[0], true));
    assert_eq!(runtime.candidate("one"), Some(2));
    assert!(!runtime.route_candidate("one", 1, &sub.key, "flow-1s-v1", EventType::FlowBurst));
    assert!(runtime.route_candidate("two", 1, &sub.key, "flow-2s-v1", EventType::FlowBurst));
    let off_two = declaration(Some(&two), "two", 1, &["BTCUSDT"], "flow-2s-v1", false);
    let commands = runtime.reconcile(&[off.clone(), off_two.clone()]).unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(
        commands[0].operation,
        Operation::StopProfile("flow-2s-v1".into())
    );
    assert_eq!(runtime.candidate("two"), None);
    assert!(!runtime.route_candidate("two", 1, &sub.key, "flow-2s-v1", EventType::FlowBurst));
    assert!(
        runtime
            .reconcile(&[off.clone(), off_two.clone()])
            .unwrap()
            .is_empty()
    );
    assert!(runtime.acknowledge(&commands[0], true));
    let unsubscribe = runtime.reconcile(&[off.clone(), off_two.clone()]).unwrap();
    assert_eq!(unsubscribe.len(), 1);
    assert_eq!(unsubscribe[0].operation, Operation::Unsubscribe);
    assert!(runtime.acknowledge(&unsubscribe[0], true));
    assert_eq!(runtime.candidate("two"), Some(2));
    assert!(runtime.reconcile(&[off, off_two]).unwrap().is_empty());
}

#[test]
fn unsupported_profile_and_missing_instrument_do_not_create_partial_subscription() {
    let mut runtime = Application::new(profiles());
    runtime.begin_session(MarketVenue::Bybit, Uuid::new_v4());
    let unknown = declaration(None, "unknown", 0, &["BTCUSDT"], "unknown-v1", true);
    let partial = declaration(
        None,
        "partial",
        0,
        &["BTCUSDT", "ETHUSDT"],
        "flow-2s-v1",
        true,
    );
    assert!(runtime.reconcile(&[unknown, partial]).unwrap().is_empty());
    assert_eq!(runtime.candidate("unknown"), None);
    assert_eq!(runtime.candidate("partial"), None);
}

#[test]
fn disconnect_and_late_ack_never_restore_readiness() {
    let mut runtime = Application::new(profiles());
    let old = Uuid::new_v4();
    runtime.begin_session(MarketVenue::Bybit, old);
    let d = declaration(None, "one", 0, &["BTCUSDT"], "flow-1s-v1", true);
    let first = runtime
        .reconcile(std::slice::from_ref(&d))
        .unwrap()
        .remove(0);
    runtime.end_session(MarketVenue::Bybit, old);
    assert!(!runtime.acknowledge(&first, true));
    let new = Uuid::new_v4();
    runtime.begin_session(MarketVenue::Bybit, new);
    let second = runtime
        .reconcile(std::slice::from_ref(&d))
        .unwrap()
        .remove(0);
    assert_ne!(first.id, second.id);
    assert_eq!(second.session, new);
    assert!(!runtime.end_session(MarketVenue::Bybit, old));
    assert!(runtime.acknowledge(&second, true));
    let install = runtime.reconcile(std::slice::from_ref(&d)).unwrap();
    assert_eq!(install.len(), 1);
    assert_eq!(
        install[0].operation,
        Operation::StartProfile("flow-1s-v1".into())
    );
    assert!(runtime.acknowledge(&install[0], true));
    assert_eq!(runtime.candidate("one"), Some(1));
    runtime.end_session(MarketVenue::Bybit, new);
    assert_eq!(runtime.candidate("one"), None);
    assert!(runtime.reconcile(&[d]).unwrap().is_empty());
}

#[test]
fn changed_demand_during_pending_ack_is_reconciled_without_unsafe_retry() {
    let mut runtime = Application::new(profiles());
    let session = Uuid::new_v4();
    runtime.begin_session(MarketVenue::Bybit, session);
    let d = declaration(None, "one", 0, &["BTCUSDT"], "flow-1s-v1", true);
    let first = runtime
        .reconcile(std::slice::from_ref(&d))
        .unwrap()
        .remove(0);
    let off = declaration(Some(&d), "one", 1, &["BTCUSDT"], "flow-1s-v1", false);
    assert!(
        runtime
            .reconcile(std::slice::from_ref(&off))
            .unwrap()
            .is_empty()
    );
    assert_eq!(runtime.candidate("one"), None);
    assert!(runtime.reconcile(std::slice::from_ref(&d)).is_err());
    assert!(runtime.reconcile(&[]).is_err());
    assert!(runtime.acknowledge(&first, true));
    let unsub = runtime
        .reconcile(std::slice::from_ref(&off))
        .unwrap()
        .remove(0);
    let again = declaration(Some(&off), "one", 2, &["BTCUSDT"], "flow-1s-v1", true);
    assert!(
        runtime
            .reconcile(std::slice::from_ref(&again))
            .unwrap()
            .is_empty()
    );
    assert!(runtime.acknowledge(&unsub, true));
    let resub = runtime
        .reconcile(std::slice::from_ref(&again))
        .unwrap()
        .remove(0);
    assert_eq!(resub.operation, Operation::Subscribe);
    assert!(runtime.acknowledge(&resub, false));
    assert!(
        runtime
            .reconcile(std::slice::from_ref(&again))
            .unwrap()
            .is_empty()
    );
    assert_eq!(runtime.candidate("one"), None);
    assert!(!runtime.acknowledge(&resub, true));
    assert!(!runtime.begin_session(MarketVenue::Bybit, Uuid::new_v4()));
    assert!(runtime.end_session(MarketVenue::Bybit, session));
    assert!(runtime.begin_session(MarketVenue::Bybit, Uuid::new_v4()));
    assert_eq!(runtime.reconcile(&[again]).unwrap().len(), 1);
}

#[tokio::test]
async fn complete_snapshot_includes_disabled_heads_and_rejects_stale_snapshot() {
    use whales::subscriptions::{MemoryRepository, Repository, SnapshotFetcher};
    let repo = MemoryRepository::default();
    let mut runtime = Application::new(profiles());
    let session = Uuid::new_v4();
    runtime.begin_session(MarketVenue::Bybit, session);
    let first = declaration(None, "one", 0, &["BTCUSDT"], "flow-1s-v1", true);
    assert!(repo.compare_and_set(0, &first).await.unwrap());
    let fetcher = SnapshotFetcher::new(&repo);
    let snapshot = fetcher.fetch().await.unwrap();
    let physical = runtime.reconcile(&snapshot).unwrap().remove(0);
    assert!(runtime.acknowledge(&physical, true));
    let install = runtime.reconcile(&snapshot).unwrap().remove(0);
    assert!(runtime.acknowledge(&install, true));
    assert_eq!(runtime.candidate("one"), Some(1));
    let off = declaration(Some(&first), "one", 1, &["BTCUSDT"], "flow-1s-v1", false);
    assert!(repo.compare_and_set(1, &off).await.unwrap());
    assert!(repo.active().await.unwrap().is_empty());
    let disabled = fetcher.fetch().await.unwrap();
    assert_eq!(disabled, vec![off]);
    let stop = runtime.reconcile(&disabled).unwrap().remove(0);
    assert_eq!(stop.operation, Operation::StopProfile("flow-1s-v1".into()));
    assert!(runtime.reconcile(&snapshot).is_err());
    assert!(runtime.acknowledge(&stop, true));
    let unsubscribe = runtime.reconcile(&disabled).unwrap().remove(0);
    assert!(runtime.acknowledge(&unsubscribe, true));
    assert_eq!(runtime.candidate("one"), Some(2));

    // A later consumer of the same key cannot invalidate the completed disable.
    let second = declaration(None, "two", 0, &["BTCUSDT"], "flow-2s-v1", true);
    assert!(repo.compare_and_set(0, &second).await.unwrap());
    let both = fetcher.fetch().await.unwrap();
    let again = runtime.reconcile(&both).unwrap().remove(0);
    assert_eq!(again.operation, Operation::Subscribe);
    assert_eq!(runtime.candidate("one"), Some(2));
    assert!(!runtime.acknowledge(&physical, true));
    assert!(runtime.acknowledge(&again, true));
    let profile = runtime.reconcile(&both).unwrap().remove(0);
    assert!(runtime.acknowledge(&profile, true));
    assert_eq!(runtime.candidate("two"), Some(1));
}

#[test]
fn shared_profile_is_installed_once_and_stale_or_failed_snapshot_is_fail_closed() {
    let mut runtime = Application::new(profiles());
    let session = Uuid::new_v4();
    assert!(runtime.begin_session(MarketVenue::Bybit, session));
    let one = declaration(None, "one", 0, &["BTCUSDT"], "flow-1s-v1", true);
    let two = declaration(None, "two", 0, &["BTCUSDT"], "flow-1s-v1", true);
    let first = runtime.reconcile(&[one.clone(), two.clone()]).unwrap();
    assert_eq!(first.len(), 1);
    let mut forged = first[0].clone();
    forged.key = key("ETHUSDT");
    assert!(!runtime.acknowledge(&forged, true));
    assert!(runtime.acknowledge(&first[0], true));
    let install = runtime.reconcile(&[one.clone(), two.clone()]).unwrap();
    assert_eq!(install.len(), 1);
    assert!(runtime.acknowledge(&install[0], true));
    assert_eq!(runtime.candidate("one"), Some(1));
    assert_eq!(runtime.candidate("two"), Some(1));
    runtime.invalidate_snapshot();
    assert_eq!(runtime.candidate("one"), None);
    assert!(!runtime.route_candidate(
        "two",
        1,
        &key("BTCUSDT"),
        "flow-1s-v1",
        EventType::FlowBurst
    ));
    assert!(
        runtime
            .reconcile(&[one.clone(), two.clone()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(runtime.candidate("one"), Some(1));

    let off = declaration(Some(&one), "one", 1, &["BTCUSDT"], "flow-1s-v1", false);
    assert!(
        runtime
            .reconcile(&[off.clone(), two.clone()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(runtime.candidate("one"), Some(2));
    assert_eq!(runtime.candidate("two"), Some(1));
    assert!(runtime.reconcile(&[one, two.clone()]).is_err());
    assert_eq!(runtime.candidate("two"), None);
    assert!(
        runtime
            .reconcile(&[off.clone(), two.clone()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(runtime.candidate("two"), Some(1));

    let off_two = declaration(Some(&two), "two", 1, &["BTCUSDT"], "flow-1s-v1", false);
    let stop = runtime.reconcile(&[off.clone(), off_two.clone()]).unwrap();
    assert_eq!(stop.len(), 1);
    assert_eq!(
        stop[0].operation,
        Operation::StopProfile("flow-1s-v1".into())
    );
    assert!(runtime.acknowledge(&stop[0], true));
    let unsub = runtime.reconcile(&[off.clone(), off_two.clone()]).unwrap();
    assert_eq!(unsub.len(), 1);
    assert_eq!(unsub[0].operation, Operation::Unsubscribe);
    assert!(runtime.acknowledge(&unsub[0], false));
    assert_eq!(runtime.candidate("two"), None);
    assert!(
        runtime
            .reconcile(&[off.clone(), off_two.clone()])
            .unwrap()
            .is_empty()
    );
    assert!(runtime.end_session(MarketVenue::Bybit, session));
    assert_eq!(runtime.candidate("two"), Some(2));
}

#[test]
fn application_waits_for_both_instruments_and_rejects_stale_profile_ack() {
    let mut runtime = Application::new(profiles());
    let session = Uuid::new_v4();
    assert!(runtime.begin_session(MarketVenue::Bybit, session));
    let pair = declaration(None, "pair", 0, &["ETHUSDT", "BTCUSDT"], "flow-1s-v1", true);
    let first = runtime.reconcile(std::slice::from_ref(&pair)).unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].key, key("BTCUSDT"));
    assert_eq!(first[1].key, key("ETHUSDT"));
    assert!(runtime.acknowledge(&first[0], true));
    let btc = runtime
        .reconcile(std::slice::from_ref(&pair))
        .unwrap()
        .remove(0);
    assert!(runtime.acknowledge(&btc, true));
    assert_eq!(runtime.candidate("pair"), None);
    assert!(runtime.acknowledge(&first[1], true));
    let eth = runtime
        .reconcile(std::slice::from_ref(&pair))
        .unwrap()
        .remove(0);
    assert!(runtime.acknowledge(&eth, true));
    assert_eq!(runtime.candidate("pair"), Some(1));
    let changed = declaration(Some(&pair), "pair", 1, &["ETHUSDT"], "flow-1s-v1", true);
    let stop = runtime
        .reconcile(std::slice::from_ref(&changed))
        .unwrap()
        .remove(0);
    assert_eq!(stop.key, key("BTCUSDT"));
    assert_eq!(runtime.candidate("pair"), None);
    assert!(!runtime.acknowledge(&btc, true));
    assert!(runtime.acknowledge(&stop, true));
    let unsubscribe = runtime
        .reconcile(std::slice::from_ref(&changed))
        .unwrap()
        .remove(0);
    assert_eq!(unsubscribe.operation, Operation::Unsubscribe);
    assert!(runtime.acknowledge(&unsubscribe, true));
    assert_eq!(runtime.candidate("pair"), Some(2));
    assert!(!runtime.route_candidate(
        "pair",
        1,
        &key("ETHUSDT"),
        "flow-1s-v1",
        EventType::FlowBurst
    ));
    assert!(!runtime.route_candidate(
        "pair",
        2,
        &key("BTCUSDT"),
        "flow-1s-v1",
        EventType::FlowBurst
    ));
    assert!(runtime.route_candidate(
        "pair",
        2,
        &key("ETHUSDT"),
        "flow-1s-v1",
        EventType::FlowBurst
    ));
}

#[test]
fn actual_catalog_only_advertises_valid_configured_detectors()
-> Result<(), Box<dyn std::error::Error>> {
    use rust_decimal::Decimal;
    use whales::{FlowProfile, ResearchProfile, subscriptions::ProfileCatalog};
    let config = ResearchProfile {
        flow: FlowProfile {
            key: InstrumentKey {
                venue: MarketVenue::Bybit,
                market: MarketKind::LinearPerpetual,
                symbol: "BTCUSDT".into(),
            },
            duration_ms: 1000,
            step_ms: 1000,
            trained_until_ms: 0,
            available_at_ms: 0,
            single: Some(Decimal::from(100)),
            net: None,
        },
        tick_size: Some(Decimal::ONE),
    };
    let instrument = config.flow.key.clone();
    let catalog = ProfileCatalog::new(vec![("single-v1".into(), config.clone())])?;
    assert_eq!(
        catalog.supported()[&(instrument.clone(), "single-v1".into())],
        BTreeSet::from([EventType::LargeTrade])
    );
    assert!(catalog.get(&instrument, "other").is_none());
    assert_eq!(
        catalog.get(&instrument, "single-v1").unwrap().flow.single,
        config.flow.single
    );
    assert!(
        ProfileCatalog::new(vec![
            ("single-v1".into(), config.clone()),
            ("single-v1".into(), config.clone())
        ])
        .is_err()
    );
    let mut invalid = config.clone();
    invalid.flow.step_ms = 250;
    assert!(ProfileCatalog::new(vec![("invalid".into(), invalid)]).is_err());
    let mut empty = config.clone();
    empty.flow.single = None;
    assert!(ProfileCatalog::new(vec![("empty".into(), empty)]).is_err());
    let mut unknown = config;
    unknown.flow.key.symbol = "NOT-A-MARKET".into();
    assert!(ProfileCatalog::new(vec![("unknown".into(), unknown)]).is_err());
    Ok(())
}

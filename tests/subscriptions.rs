use serde_json::{Value, json};
use whales::subscriptions::{
    Command, DemandFetcher, Error, GetFetcher, GetQuery, MemoryRepository, Principal, PutRequest,
    SetHandler,
};

fn caller(id: &str) -> Principal {
    Principal::new(id.to_owned(), false).unwrap()
}

fn body(revision: u64, symbols: &[&str], enabled: bool) -> Value {
    json!({
        "expected_revision": revision,
        "spec": {
            "enabled": enabled, "venue": "bybit", "market": "linear",
            "symbols": symbols, "profile": "flow-1s-v1",
            "events": ["observation.flow_burst.v1", "observation.stream_status.v1"],
            "required_quality": "complete", "max_age_ms": 2000
        }
    })
}

fn command(owner: &str, id: &str, input: Value) -> Command {
    let request: PutRequest = serde_json::from_value(input).unwrap();
    Command {
        principal: caller(owner),
        id: id.into(),
        expected_revision: request.expected_revision,
        spec: request.spec,
    }
}

#[tokio::test]
async fn identical_put_is_normalized_before_revision_check() {
    let repo = MemoryRepository::default();
    let handler = SetHandler::new(&repo);
    let first = handler
        .handle(command(
            "alice",
            "risk-watch",
            body(0, &["ETHUSDT", "BTCUSDT"], true),
        ))
        .await
        .unwrap();
    let mut reordered = body(0, &["btcusdt", "ethusdt", "BTCUSDT"], true);
    reordered["spec"]["events"] =
        json!(["observation.stream_status.v1", "observation.flow_burst.v1"]);
    let same = handler
        .handle(command("alice", "risk-watch", reordered))
        .await
        .unwrap();
    assert_eq!(first, same);
    assert_eq!(same.desired_revision, 1);
    assert_eq!(same.applied_revision, None);
    let rendered = serde_json::to_value(same).unwrap();
    assert_eq!(rendered["spec"]["symbols"], json!(["BTCUSDT", "ETHUSDT"]));
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../shared/contracts/whales/v1/examples");
    if examples.is_dir() {
        let request: Value =
            serde_json::from_slice(&std::fs::read(examples.join("subscription-put.json")).unwrap())
                .unwrap();
        let response: Value = serde_json::from_slice(
            &std::fs::read(examples.join("subscription-state.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(request, body(0, &["BTCUSDT", "ETHUSDT"], true));
        assert_eq!(rendered, response);
    }
}

#[tokio::test]
async fn conflicting_revision_and_concurrent_create_are_atomic() {
    let repo = MemoryRepository::default();
    let handler = SetHandler::new(&repo);
    let (a, b) = tokio::join!(
        handler.handle(command("alice", "risk-watch", body(0, &["BTCUSDT"], true))),
        handler.handle(command("alice", "risk-watch", body(0, &["ETHUSDT"], true))),
    );
    assert!(matches!(
        (&a, &b),
        (Ok(_), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(_))
    ));
    assert!(matches!(
        handler
            .handle(command(
                "alice",
                "risk-watch",
                body(0, &["BTCUSDT", "ETHUSDT"], true)
            ))
            .await,
        Err(Error::Conflict)
    ));
    let updated = handler
        .handle(command(
            "alice",
            "risk-watch",
            body(1, &["ETHUSDT", "BTCUSDT"], true),
        ))
        .await
        .unwrap();
    assert_eq!(updated.desired_revision, 2);
}

#[test]
fn rejects_unknown_fields_and_invalid_declarations() {
    let mut unknown = body(0, &["BTCUSDT"], true);
    unknown["unknown"] = json!(true);
    assert!(serde_json::from_value::<PutRequest>(unknown).is_err());
    let mut request = body(0, &["BTCUSDT"], true);
    request["spec"]["owner"] = json!("alice");
    assert!(serde_json::from_value::<PutRequest>(request).is_err());
    let mut request = body(0, &["BTCUSDT"], true);
    request["spec"]["events"] = json!(["observation.flow_burst.v2"]);
    assert!(serde_json::from_value::<PutRequest>(request).is_err());
}

#[tokio::test]
async fn rejects_unsafe_topic_and_shadow_without_scope() {
    let repo = MemoryRepository::default();
    let handler = SetHandler::new(&repo);
    for id in ["risk.*", "", "foo>"] {
        assert!(matches!(
            handler
                .handle(command("alice", id, body(0, &["BTCUSDT"], true)))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(matches!(
        handler
            .handle(command("alice", "risk", body(0, &["BTC.*"], true)))
            .await,
        Err(Error::Invalid(_))
    ));
    let mut input = body(0, &["BTCUSDT"], true);
    input["spec"]["events"] = json!(["observation.cross_market.v1"]);
    assert!(matches!(
        handler.handle(command("alice", "risk", input)).await,
        Err(Error::Forbidden)
    ));
}

#[tokio::test]
async fn foreign_subscription_cannot_be_read_or_replaced() {
    let repo = MemoryRepository::default();
    let handler = SetHandler::new(&repo);
    handler
        .handle(command("alice", "risk", body(0, &["BTCUSDT"], true)))
        .await
        .unwrap();
    for revision in [0, 1] {
        assert!(matches!(
            handler
                .handle(command("bob", "risk", body(revision, &["BTCUSDT"], true)))
                .await,
            Err(Error::Forbidden)
        ));
    }
    let fetcher = GetFetcher::new(&repo);
    for revision in [None, Some(1)] {
        assert!(matches!(
            fetcher
                .fetch(GetQuery {
                    principal: caller("bob"),
                    id: "risk".into(),
                    revision
                })
                .await,
            Err(Error::Forbidden)
        ));
    }
}

#[tokio::test]
async fn disable_only_removes_last_demand_and_preserves_history() {
    let repo = MemoryRepository::default();
    let handler = SetHandler::new(&repo);
    let initial = handler
        .handle(command("alice", "risk", body(0, &["BTCUSDT"], true)))
        .await
        .unwrap();
    handler
        .handle(command("bob", "second", body(0, &["BTCUSDT"], true)))
        .await
        .unwrap();
    let demands = DemandFetcher::new(&repo);
    let desired = demands.fetch().await.unwrap();
    assert_eq!(desired.len(), 1);
    assert_eq!(desired.values().next().unwrap().len(), 1);
    handler
        .handle(command("alice", "risk", body(1, &["BTCUSDT"], false)))
        .await
        .unwrap();
    assert_eq!(demands.fetch().await.unwrap(), desired);
    let historical = GetFetcher::new(&repo)
        .fetch(GetQuery {
            principal: caller("alice"),
            id: "risk".into(),
            revision: Some(1),
        })
        .await
        .unwrap();
    assert_eq!(historical, initial);
    let current = GetFetcher::new(&repo)
        .fetch(GetQuery {
            principal: caller("alice"),
            id: "risk".into(),
            revision: None,
        })
        .await
        .unwrap();
    assert_eq!(current.desired_revision, 2);
    assert!(!current.spec.enabled);
    handler
        .handle(command("bob", "second", body(1, &["BTCUSDT"], false)))
        .await
        .unwrap();
    assert!(demands.fetch().await.unwrap().is_empty());
}

#[tokio::test]
async fn different_profiles_share_physical_key_not_calculation() {
    let repo = MemoryRepository::default();
    let handler = SetHandler::new(&repo);
    handler
        .handle(command("alice", "one", body(0, &["BTCUSDT"], true)))
        .await
        .unwrap();
    let mut second = body(0, &["BTCUSDT"], true);
    second["spec"]["profile"] = json!("flow-2s-v1");
    handler.handle(command("bob", "two", second)).await.unwrap();
    let demand = DemandFetcher::new(&repo).fetch().await.unwrap();
    assert_eq!(demand.len(), 1);
    let profiles = demand.values().next().unwrap();
    assert_eq!(profiles.len(), 2);
    assert!(profiles.contains("flow-1s-v1") && profiles.contains("flow-2s-v1"));
}

#[tokio::test]
async fn competing_cas_cannot_replace_committed_revision() {
    use whales::subscriptions::{Declaration, Repository};
    let repo = MemoryRepository::default();
    let a: PutRequest = serde_json::from_value(body(0, &["BTCUSDT"], true)).unwrap();
    let b: PutRequest = serde_json::from_value(body(0, &["ETHUSDT"], true)).unwrap();
    let first = Declaration::next(None, &caller("alice"), "same", 0, a.spec).unwrap();
    let second = Declaration::next(None, &caller("bob"), "same", 0, b.spec).unwrap();
    assert!(repo.current("same").await.unwrap().is_none());
    assert!(repo.compare_and_set(0, &first).await.unwrap());
    assert!(!repo.compare_and_set(0, &second).await.unwrap());
    assert_eq!(repo.current("same").await.unwrap(), Some(first));
}

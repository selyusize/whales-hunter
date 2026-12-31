mod proof_support;
use deadpool_postgres::{Manager, Pool, Runtime};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::{
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    str::FromStr,
    time::Duration,
};
use time::OffsetDateTime;
use tokio_postgres::{Config, NoTls};
use whales::delivery::{
    Audience, Channel, DataQuality, Explanation, HistoricalSource, Market, Mode, Payload,
    PostgresRepository, Repository, Signal,
};

const ALICE: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const SHADOW: &str = "3333333333333333333333333333333333333333333333333333333333333333";
const BOB: &str = "2222222222222222222222222222222222222222222222222222222222222222";

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start(
    bind: &str,
    credentials: &Path,
    dsn: &str,
    client: &Client,
    url: &str,
) -> Result<Server, Box<dyn std::error::Error>> {
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_whales"))
            .arg("serve-api")
            .env("WHALES_API_BIND", bind)
            .env("WHALES_API_CREDENTIALS_FILE", credentials)
            .env("WHALES_API_PG_DSN", dsn)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    for _ in 0..100 {
        if server.0.try_wait()?.is_some() {
            return Err("API process exited before readiness".into());
        }
        if let Ok(response) = client.get(url).send().await
            && response.status() == StatusCode::UNAUTHORIZED
            && response.headers().get("www-authenticate").is_some()
        {
            return Ok(server);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("API did not start".into())
}

fn declaration(revision: u64, enabled: bool) -> Value {
    json!({"expected_revision":revision,"spec":{
        "enabled":enabled,"venue":"bybit","market":"linear","symbols":["BTCUSDT"],
        "profile":"flow-1s-v1","events":["observation.flow_burst.v1","observation.stream_status.v1"],
        "required_quality":"complete","max_age_ms":2000
    }})
}

#[tokio::test]
#[ignore = "requires fresh migrated disposable loopback Postgres"]
async fn real_http_process_restart_preserves_authorized_declaration()
-> Result<(), Box<dyn std::error::Error>> {
    let dsn = std::env::var("WHALES_TEST_PG_APP_DSN")?;
    let config = Config::from_str(&dsn)?;
    assert!(
        config
            .get_dbname()
            .is_some_and(|db| db.starts_with("whales_test_"))
    );
    assert!(matches!(config.get_hosts(),[tokio_postgres::config::Host::Tcp(s)] if s=="127.0.0.1"));
    assert!(config.get_hostaddrs().is_empty());
    assert_eq!(config.get_ports().len(), 1);
    assert_eq!(config.get_user(), Some("whales_app"));
    let owner = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    assert!(matches!(
        owner.get_user(),
        Some("test_owner" | "whales_owner")
    ));
    assert_eq!(owner.get_dbname(), config.get_dbname());
    assert_eq!(owner.get_hosts(), config.get_hosts());
    assert_eq!(owner.get_ports(), config.get_ports());
    assert!(owner.get_hostaddrs().is_empty());
    let owner_pool = Pool::builder(Manager::new(owner, NoTls))
        .max_size(2)
        .runtime(Runtime::Tokio1)
        .build()?;
    let pool = Pool::builder(Manager::new(config.clone(), NoTls))
        .max_size(4)
        .runtime(Runtime::Tokio1)
        .build()?;
    let history = PostgresRepository::new(pool);
    let dir = tempfile::tempdir()?;
    let credentials = dir.path().join("credentials.json");
    std::fs::write(
        &credentials,
        serde_json::to_vec(&json!([
            {"owner":"alice","shadow":false,"sha256":hex::encode(Sha256::digest(ALICE))},
            {"owner":"bob","shadow":false,"sha256":hex::encode(Sha256::digest(BOB))},
            {"owner":"alice","shadow":true,"sha256":hex::encode(Sha256::digest(SHADOW))}
        ]))?,
    )?;
    let bind = TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string();
    let url = format!("http://{bind}/api/v1/subscriptions/http-restart");
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()?;
    let server = start(&bind, &credentials, &dsn, &client, &url).await?;
    let first = client
        .put(&url)
        .bearer_auth(ALICE)
        .header("content-type", "application/json")
        .body(declaration(0, true).to_string())
        .send()
        .await?;
    assert_eq!(first.status(), StatusCode::OK);
    let first: Value = serde_json::from_slice(&first.bytes().await?)?;
    assert_eq!(first["desired_revision"], 1);
    assert_eq!(first["applied_revision"], Value::Null);
    let foreign = client
        .put(&url)
        .bearer_auth(BOB)
        .header("content-type", "application/json")
        .body(declaration(1, false).to_string())
        .send()
        .await?;
    assert_eq!(foreign.status(), StatusCode::FORBIDDEN);
    let base = format!("http://{bind}/api/v1/observations");
    let empty = client
        .get(format!("{base}?symbol=BTCUSDT"))
        .bearer_auth(ALICE)
        .send()
        .await?;
    assert_eq!(empty.status(), StatusCode::OK);
    let empty: Value = serde_json::from_slice(&empty.bytes().await?)?;
    assert_eq!(empty, json!({"items":[],"next_cursor":null}));
    let second_declaration = client
        .put(format!(
            "http://{bind}/api/v1/subscriptions/http-restart-second"
        ))
        .bearer_auth(ALICE)
        .header("content-type", "application/json")
        .body(declaration(0, true).to_string())
        .send()
        .await?;
    assert_eq!(second_declaration.status(), StatusCode::OK);
    owner_pool.get().await?.execute("UPDATE whales.subscriptions SET applied_revision=1 WHERE id IN ('http-restart','http-restart-second')",&[]).await?;
    proof_support::refresh(&owner_pool.get().await?).await?;
    let mut first = first;
    first["applied_revision"] = json!(1);
    first["instruments"][0]["state"] = json!("unknown");
    first["instruments"][0]["reason"] = json!("instrument_state_unavailable");
    let first_signal = historical_signal("http-restart", 10, true, Audience::Operational)?;
    let duplicate = historical_signal("http-restart-second", 10, true, Audience::Operational)?;
    let next = historical_signal("http-restart", 20, true, Audience::Operational)?;
    let pending = historical_signal("http-restart", 30, true, Audience::Operational)?;
    let legacy = historical_signal("http-restart", 40, false, Audience::Operational)?;
    let shadow = historical_signal("http-restart", 50, true, Audience::Shadow)?;
    assert!(history.save_with_outbox(&legacy).await.is_err());
    for (signal, seconds) in [
        (&first_signal, 10),
        (&duplicate, 10),
        (&next, 20),
        (&pending, 30),
        (&shadow, 50),
    ] {
        history.save_with_outbox(signal).await?;
        if signal.id() != pending.id() {
            assert!(
                history
                    .prepare(signal.id(), at(seconds + 1))
                    .await?
                    .is_some()
            );
        }
    }
    let page_url = format!("{base}?symbol=BTCUSDT&limit=1");
    let page = client.get(&page_url).bearer_auth(ALICE).send().await?;
    assert_eq!(page.status(), StatusCode::OK);
    let page: Value = serde_json::from_slice(&page.bytes().await?)?;
    assert_eq!(page["items"][0]["observation_id"], next.observation_id());
    let cursor = page["next_cursor"].as_str().unwrap();
    let page = client
        .get(format!("{page_url}&cursor={cursor}"))
        .bearer_auth(ALICE)
        .send()
        .await?;
    assert_eq!(page.status(), StatusCode::OK);
    let page: Value = serde_json::from_slice(&page.bytes().await?)?;
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        page["items"][0]["observation_id"],
        first_signal.observation_id()
    );
    assert_eq!(page["next_cursor"], Value::Null);
    let page = client
        .get(format!("{page_url}&cursor={cursor}"))
        .bearer_auth(BOB)
        .send()
        .await?;
    assert_eq!(page.status(), StatusCode::BAD_REQUEST);
    let page = client
        .get(format!("{base}?symbol=BTCUSDT"))
        .bearer_auth(BOB)
        .send()
        .await?;
    assert_eq!(page.status(), StatusCode::OK);
    let page: Value = serde_json::from_slice(&page.bytes().await?)?;
    assert_eq!(page["items"], json!([]));
    let restricted_cursor = client
        .get(format!("{page_url}&cursor={cursor}"))
        .bearer_auth(SHADOW)
        .send()
        .await?;
    assert_eq!(restricted_cursor.status(), StatusCode::BAD_REQUEST);
    let shadow_page = client
        .get(format!("{base}?symbol=BTCUSDT"))
        .bearer_auth(SHADOW)
        .send()
        .await?;
    assert_eq!(shadow_page.status(), StatusCode::OK);
    let shadow_page: Value = serde_json::from_slice(&shadow_page.bytes().await?)?;
    assert_eq!(shadow_page["items"].as_array().unwrap().len(), 3);
    assert_eq!(
        shadow_page["items"][0]["observation_id"],
        shadow.observation_id()
    );
    let shadow_detail = client
        .get(format!("{base}/{}", shadow.observation_id()))
        .bearer_auth(SHADOW)
        .send()
        .await?;
    assert_eq!(shadow_detail.status(), StatusCode::OK);
    let unauthorized = client.get(format!("{base}?symbol=BTCUSDT")).send().await?;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauthorized.headers().get("www-authenticate").unwrap(),
        "Bearer"
    );
    let wrong_symbol = client
        .get(format!("{base}?symbol=ETHUSDT"))
        .bearer_auth(ALICE)
        .send()
        .await?;
    assert_eq!(wrong_symbol.status(), StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&wrong_symbol.bytes().await?)?["items"],
        json!([])
    );
    let detail_url = format!("{base}/{}", next.observation_id());
    let detail = client.get(&detail_url).bearer_auth(ALICE).send().await?;
    assert_eq!(detail.status(), StatusCode::OK);
    let detail: Value = serde_json::from_slice(&detail.bytes().await?)?;
    assert_eq!(detail["declaration"]["revision"], 1);
    assert_eq!(detail["calculation_parameters"]["window_ms"], "1000");
    assert_eq!(detail["evidence_refs"], json!(["segment/1-2"]));
    assert_eq!(
        detail["observation"]["event"],
        serde_json::to_value(next.event_at(at(21))?)?
    );
    for id in [
        pending.observation_id(),
        legacy.observation_id(),
        shadow.observation_id(),
    ] {
        assert_eq!(
            client
                .get(format!("{base}/{id}"))
                .bearer_auth(ALICE)
                .send()
                .await?
                .status(),
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(
        client
            .get(&detail_url)
            .bearer_auth(BOB)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    for query in [
        "symbol=BTCUSDT&limit=0",
        "symbol=BTCUSDT&limit=101",
        "symbol=BTCUSDT&extra=1",
        "symbol=BTCUSDT&cursor=bogus",
        "symbol=BTCUSDT&symbol=ETHUSDT",
    ] {
        assert_eq!(
            client
                .get(format!("{base}?{query}"))
                .bearer_auth(ALICE)
                .send()
                .await?
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let tied = historical_signal_at(
        "http-restart",
        at(20) + time::Duration::nanoseconds(101),
        true,
        Audience::Operational,
    )?;
    proof_support::refresh(&owner_pool.get().await?).await?;
    history.save_with_outbox(&tied).await?;
    history
        .prepare(tied.id(), at(21) + time::Duration::nanoseconds(123))
        .await?;
    let mut expected = vec![next.observation_id(), tied.observation_id()];
    expected.sort_unstable_by(|a, b| b.cmp(a));
    expected.push(first_signal.observation_id());
    let mut page_path = page_url.clone();
    for (index, id) in expected.iter().enumerate() {
        let response = client.get(&page_path).bearer_auth(ALICE).send().await?;
        assert_eq!(response.status(), StatusCode::OK);
        let page: Value = serde_json::from_slice(&response.bytes().await?)?;
        assert_eq!(page["items"][0]["observation_id"], *id);
        if index + 1 < expected.len() {
            page_path = format!(
                "{page_url}&cursor={}",
                page["next_cursor"].as_str().unwrap()
            );
        } else {
            assert_eq!(page["next_cursor"], Value::Null);
        }
    }
    owner_pool
        .get()
        .await?
        .execute(
            "UPDATE whales.runtime_watermark SET lease_until=clock_timestamp()-interval '1 second'",
            &[],
        )
        .await?;
    drop(server);
    let _server = start(&bind, &credentials, &dsn, &client, &url).await?;
    let read = client.get(&url).bearer_auth(ALICE).send().await?;
    assert_eq!(read.status(), StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&read.bytes().await?)?,
        first
    );
    let same = client
        .put(&url)
        .bearer_auth(ALICE)
        .header("content-type", "application/json")
        .body(declaration(0, true).to_string())
        .send()
        .await?;
    assert_eq!(same.status(), StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&same.bytes().await?)?,
        first
    );
    let updated = client
        .put(&url)
        .bearer_auth(ALICE)
        .header("content-type", "application/json")
        .body(declaration(1, false).to_string())
        .send()
        .await?;
    assert_eq!(updated.status(), StatusCode::OK);
    let updated: Value = serde_json::from_slice(&updated.bytes().await?)?;
    assert_eq!(updated["desired_revision"], 2);
    assert_eq!(updated["spec"]["enabled"], false);
    assert_eq!(updated["applied_revision"], 1);
    let historical = client.get(&detail_url).bearer_auth(ALICE).send().await?;
    assert_eq!(historical.status(), StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&historical.bytes().await?)?,
        detail
    );
    Ok(())
}

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_700_000_000 + seconds).unwrap()
}

fn historical_signal(
    subscription: &str,
    seconds: i64,
    context: bool,
    audience: Audience,
) -> Result<Signal, Box<dyn std::error::Error>> {
    historical_signal_at(subscription, at(seconds), context, audience)
}

fn historical_signal_at(
    subscription: &str,
    occurred: OffsetDateTime,
    context: bool,
    audience: Audience,
) -> Result<Signal, Box<dyn std::error::Error>> {
    let received = occurred + time::Duration::seconds(1);
    let payload: Payload = serde_json::from_value(
        json!({"type":"observation.flow_burst.v1","data":{
            "subscription_id":subscription,"applied_revision":1,"profile":"flow-1s-v1",
            "baseline_id":"baseline-1","episode_id":"episode-1","venue":"bybit","market":"linear","symbol":"BTCUSDT",
            "window_ms":1000,"taker_side":"Buy","buy_usdt":"2600000","sell_usdt":"200000","net_usdt":"2400000",
            "threshold_usdt":"2235934.2233","trade_count":184,"quality":"complete","evidence_ref":"segment/1-2",
            "expires_at":(occurred+time::Duration::seconds(2)).format(&time::format_description::well_known::Rfc3339)?
        }}),
    )?;
    let signal = Signal::new(
        Mode::Live,
        audience,
        "trace-42".into(),
        occurred,
        received,
        payload,
    )?;
    if !context {
        return Ok(signal);
    }
    Ok(proof_support::bound(signal.with_explanation(
        Explanation {
            calculation_parameters: BTreeMap::from([("window_ms".into(), "1000".into())]),
            source_states: vec![HistoricalSource {
                venue: whales::MarketVenue::Bybit,
                market: Market::Linear,
                symbol: "BTCUSDT".into(),
                channel: Channel::Trades,
                quality: DataQuality::Complete,
                last_successful_frame: Some(received),
                reason: None,
            }],
        },
    )?))
}

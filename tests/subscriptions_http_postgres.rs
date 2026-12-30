use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    str::FromStr,
    time::Duration,
};
use tokio_postgres::Config;

const ALICE: &str = "1111111111111111111111111111111111111111111111111111111111111111";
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
    let dir = tempfile::tempdir()?;
    let credentials = dir.path().join("credentials.json");
    std::fs::write(
        &credentials,
        serde_json::to_vec(&json!([
            {"owner":"alice","shadow":false,"sha256":hex::encode(Sha256::digest(ALICE))},
            {"owner":"bob","shadow":false,"sha256":hex::encode(Sha256::digest(BOB))}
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
    assert_eq!(updated["applied_revision"], Value::Null);
    Ok(())
}

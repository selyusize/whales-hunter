use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tower::ServiceExt;
use whales::{
    http_api::{CredentialRegistry, router},
    subscriptions::MemoryRepository,
};

const ALICE: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const BOB: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const SHADOW: &str = "3333333333333333333333333333333333333333333333333333333333333333";

fn credentials() -> Value {
    json!([
        {"owner":"alice","shadow":false,"sha256":hex::encode(Sha256::digest(ALICE))},
        {"owner":"bob","shadow":false,"sha256":hex::encode(Sha256::digest(BOB))},
        {"owner":"research","shadow":true,"sha256":hex::encode(Sha256::digest(SHADOW))}
    ])
}

fn registry() -> CredentialRegistry {
    CredentialRegistry::from_json(&serde_json::to_vec(&credentials()).unwrap()).unwrap()
}

fn app() -> Router {
    router(Arc::new(MemoryRepository::default()), registry())
}

fn body(revision: u64, symbols: &[&str], enabled: bool) -> Value {
    json!({"expected_revision":revision,"spec":{
        "enabled":enabled,"venue":"bybit","market":"linear","symbols":symbols,
        "profile":"flow-1s-v1","events":["observation.flow_burst.v1","observation.stream_status.v1"],
        "required_quality":"complete","max_age_ms":2000
    }})
}

fn request(method: &str, path: &str, token: Option<&str>, body: Body) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    builder.body(body).unwrap()
}

async fn send(app: &Router, request: Request<Body>, status: StatusCode) -> Value {
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), status);
    assert_eq!(
        response.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-store"
    );
    let id = response
        .headers()
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(uuid::Uuid::parse_str(&id).is_ok());
    if status == StatusCode::UNAUTHORIZED {
        assert_eq!(
            response.headers().get(header::WWW_AUTHENTICATE).unwrap(),
            "Bearer"
        );
    }
    let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    if !status.is_success() {
        assert_eq!(value.as_object().unwrap().len(), 3);
        assert!(value["code"].is_string() && value["message"].is_string());
        assert_eq!(value["request_id"], id);
        let wire = String::from_utf8_lossy(&bytes);
        for secret in [ALICE, BOB, SHADOW] {
            assert!(!wire.contains(secret));
        }
    }
    value
}

#[tokio::test]
async fn authenticated_put_get_idempotency_conflict_and_owner() {
    let app = app();
    let path = "/api/v1/subscriptions/risk-watch";
    let first = send(
        &app,
        request(
            "PUT",
            path,
            Some(ALICE),
            Body::from(body(0, &["ETHUSDT", "BTCUSDT"], true).to_string()),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(first["desired_revision"], 1);
    assert_eq!(first["applied_revision"], Value::Null);
    let same = send(
        &app,
        request(
            "PUT",
            path,
            Some(ALICE),
            Body::from(body(0, &["btcusdt", "ETHUSDT", "BTCUSDT"], true).to_string()),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(same, first);
    assert_eq!(
        send(
            &app,
            request("GET", path, Some(ALICE), Body::empty()),
            StatusCode::OK
        )
        .await,
        first
    );
    assert_eq!(
        send(
            &app,
            request(
                "PUT",
                path,
                Some(ALICE),
                Body::from(body(0, &["BTCUSDT"], true).to_string())
            ),
            StatusCode::CONFLICT
        )
        .await["code"],
        "revision_conflict"
    );
    let mut foreign = request("GET", path, Some(BOB), Body::empty());
    foreign
        .headers_mut()
        .insert("x-owner", "alice".parse().unwrap());
    assert_eq!(
        send(&app, foreign, StatusCode::FORBIDDEN).await["code"],
        "forbidden"
    );
    assert_eq!(
        send(
            &app,
            request(
                "PUT",
                path,
                Some(BOB),
                Body::from(body(1, &["BTCUSDT"], false).to_string())
            ),
            StatusCode::FORBIDDEN
        )
        .await["code"],
        "forbidden"
    );
    assert_eq!(
        send(
            &app,
            request("GET", path, Some(ALICE), Body::empty()),
            StatusCode::OK
        )
        .await,
        first
    );
    assert_eq!(
        send(
            &app,
            request(
                "GET",
                "/api/v1/subscriptions/missing",
                Some(ALICE),
                Body::empty()
            ),
            StatusCode::NOT_FOUND
        )
        .await["code"],
        "subscription_not_found"
    );
}

#[tokio::test]
async fn authentication_precedes_json_and_rejects_duplicate_or_bad_bearer() {
    let app = app();
    let path = "/api/v1/subscriptions/risk";
    for token in [
        None,
        Some("wrong"),
        Some("4444444444444444444444444444444444444444444444444444444444444444"),
    ] {
        assert_eq!(
            send(
                &app,
                request("PUT", path, token, Body::from("{bad")),
                StatusCode::UNAUTHORIZED
            )
            .await["code"],
            "unauthenticated"
        );
    }
    let mut duplicated = request("GET", path, Some(ALICE), Body::empty());
    duplicated.headers_mut().append(
        header::AUTHORIZATION,
        format!("Bearer {BOB}").parse().unwrap(),
    );
    assert_eq!(
        send(&app, duplicated, StatusCode::UNAUTHORIZED).await["code"],
        "unauthenticated"
    );
    let mut wrong_scheme = request("GET", path, None, Body::empty());
    wrong_scheme.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Basic {ALICE}").parse().unwrap(),
    );
    send(&app, wrong_scheme, StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn invalid_input_and_shadow_permissions_are_structured() {
    let app = app();
    let path = "/api/v1/subscriptions/risk";
    let mut extra = body(0, &["BTCUSDT"], true);
    extra["owner"] = json!("bob");
    for raw in [extra.to_string(), "{bad".into()] {
        assert_eq!(
            send(
                &app,
                request("PUT", path, Some(ALICE), Body::from(raw)),
                StatusCode::BAD_REQUEST
            )
            .await["code"],
            "invalid_request"
        );
    }
    let mut oversized = body(0, &["BTCUSDT"], true).to_string();
    oversized.push_str(&" ".repeat(20_000));
    send(
        &app,
        request("PUT", path, Some(ALICE), Body::from(oversized)),
        StatusCode::PAYLOAD_TOO_LARGE,
    )
    .await;
    send(
        &app,
        request(
            "PUT",
            "/api/v1/subscriptions/risk.*",
            Some(ALICE),
            Body::from(body(0, &["BTCUSDT"], true).to_string()),
        ),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let mut spec = body(0, &["BTCUSDT"], true);
    spec["spec"]["events"] = json!(["observation.cross_market.v1"]);
    let mut spoof = request("PUT", path, Some(ALICE), Body::from(spec.to_string()));
    spoof
        .headers_mut()
        .insert("x-shadow", "true".parse().unwrap());
    send(&app, spoof, StatusCode::FORBIDDEN).await;
    send(
        &app,
        request("PUT", path, Some(SHADOW), Body::from(spec.to_string())),
        StatusCode::OK,
    )
    .await;
    send(
        &app,
        request("GET", path, Some(ALICE), Body::empty()),
        StatusCode::FORBIDDEN,
    )
    .await;
    send(
        &app,
        request("POST", path, Some(SHADOW), Body::empty()),
        StatusCode::METHOD_NOT_ALLOWED,
    )
    .await;
}

#[test]
fn credential_file_is_strict_and_has_no_default_identity() {
    for invalid in [
        json!([]),
        json!([{"owner":"alice","sha256":"bad","shadow":false}]),
        json!([{"owner":"alice","sha256":hex::encode(Sha256::digest(ALICE)),"shadow":false,"token":ALICE}]),
        json!([credentials()[0].clone(), credentials()[0].clone()]),
    ] {
        assert!(CredentialRegistry::from_json(&serde_json::to_vec(&invalid).unwrap()).is_err());
    }
}

struct BrokenRepository(bool);

#[async_trait::async_trait]
impl whales::subscriptions::Repository for BrokenRepository {
    async fn current(
        &self,
        _: &str,
    ) -> Result<Option<whales::subscriptions::Declaration>, whales::subscriptions::Error> {
        if self.0 {
            Err(whales::subscriptions::Error::Corrupt(
                "secret database row".into(),
            ))
        } else {
            Err(whales::subscriptions::Error::Unavailable(
                "secret connection details".into(),
            ))
        }
    }

    async fn revision(
        &self,
        _: &str,
        _: u64,
    ) -> Result<Option<whales::subscriptions::Declaration>, whales::subscriptions::Error> {
        unreachable!()
    }

    async fn compare_and_set(
        &self,
        _: u64,
        _: &whales::subscriptions::Declaration,
    ) -> Result<bool, whales::subscriptions::Error> {
        unreachable!()
    }

    async fn active(
        &self,
    ) -> Result<Vec<whales::subscriptions::Declaration>, whales::subscriptions::Error> {
        unreachable!()
    }
}

#[tokio::test]
async fn dependency_errors_do_not_expose_internal_details() {
    for (corrupt, status, code) in [
        (true, StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        (
            false,
            StatusCode::SERVICE_UNAVAILABLE,
            "dependency_unavailable",
        ),
    ] {
        let app = router(Arc::new(BrokenRepository(corrupt)), registry());
        let value = send(
            &app,
            request(
                "GET",
                "/api/v1/subscriptions/risk",
                Some(ALICE),
                Body::empty(),
            ),
            status,
        )
        .await;
        assert_eq!(value["code"], code);
        assert!(!value.to_string().contains("secret"));
    }
    let app = app();
    send(
        &app,
        request(
            "GET",
            "/api/v1/subscriptions/risk?revision=1",
            Some(ALICE),
            Body::empty(),
        ),
        StatusCode::BAD_REQUEST,
    )
    .await;
    send(
        &app,
        request("GET", "/api/v1/observations", None, Body::empty()),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    send(
        &app,
        request("GET", "/api/v1/observations", Some(ALICE), Body::empty()),
        StatusCode::NOT_FOUND,
    )
    .await;
}

#[test]
fn cli_fails_closed_without_explicit_loopback_configuration() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_whales"))
        .arg("serve-api")
        .env_remove("WHALES_API_BIND")
        .env_remove("WHALES_API_CREDENTIALS_FILE")
        .env_remove("WHALES_API_PG_DSN")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("WHALES_API_BIND"));
}

use super::error::ApiError;
use crate::observation::command::set_subscription::Principal;
use axum::{
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subtle::ConstantTimeEq;

pub const MAX_CREDENTIALS_BYTES: usize = 65_536;
const MAX_CREDENTIALS: usize = 128;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialInput {
    owner: String,
    shadow: bool,
    sha256: String,
}

struct Credential {
    principal: Principal,
    digest: [u8; 32],
}

#[derive(Clone)]
pub struct CredentialRegistry(Arc<Vec<Credential>>);

#[derive(Debug, thiserror::Error)]
#[error("Некорректная конфигурация учётных данных API")]
pub struct CredentialError;

impl CredentialRegistry {
    pub fn from_json(bytes: &[u8]) -> Result<Self, CredentialError> {
        if bytes.len() > MAX_CREDENTIALS_BYTES {
            return Err(CredentialError);
        }
        let inputs: Vec<CredentialInput> =
            serde_json::from_slice(bytes).map_err(|_| CredentialError)?;
        if inputs.is_empty() || inputs.len() > MAX_CREDENTIALS {
            return Err(CredentialError);
        }
        let mut credentials: Vec<Credential> = Vec::with_capacity(inputs.len());
        for input in inputs {
            let principal =
                Principal::new(input.owner, input.shadow).map_err(|_| CredentialError)?;
            let mut digest = [0; 32];
            hex::decode_to_slice(&input.sha256, &mut digest).map_err(|_| CredentialError)?;
            if credentials.iter().any(|entry| entry.digest == digest) {
                return Err(CredentialError);
            }
            credentials.push(Credential { principal, digest });
        }
        Ok(Self(Arc::new(credentials)))
    }

    fn authenticate(&self, headers: &header::HeaderMap) -> Option<Principal> {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let value = values.next()?.to_str().ok()?;
        if values.next().is_some() {
            return None;
        }
        let (scheme, token) = value.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("Bearer")
            || token.len() != 64
            || !token.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matched = None;
        for credential in self.0.iter() {
            if bool::from(digest.ct_eq(&credential.digest)) {
                matched = Some(credential.principal.clone());
            }
        }
        matched
    }
}

#[derive(Clone)]
pub(crate) struct RequestContext {
    pub request_id: String,
    pub principal: Principal,
}

pub(crate) async fn authenticate(
    State(registry): State<CredentialRegistry>,
    mut request: Request,
    next: Next,
) -> Response {
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut response = if let Some(principal) = registry.authenticate(request.headers()) {
        request.extensions_mut().insert(RequestContext {
            request_id: request_id.clone(),
            principal,
        });
        next.run(request).await
    } else {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "Требуется аутентификация",
            &request_id,
        )
        .into_response()
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    if let Ok(value) = header::HeaderValue::from_str(&request_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

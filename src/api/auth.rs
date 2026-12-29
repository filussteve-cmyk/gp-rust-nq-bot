use anyhow::{anyhow, Result};
use reqwest::Client;
use std::time::{Duration, Instant};
use crate::config::{API, TOKEN_MAX_AGE_SECS};

pub struct TokenHandle {
    pub token: String,
    issued_at: Instant,
    /// True when the session was revoked server-side (GatewayLogout,
    /// Dec 9, 2026). A revoked token is dead even though it has not
    /// expired by time, so it must count as needing a refresh.
    invalidated: bool,
}

impl TokenHandle {
    pub fn new(token: String) -> Self {
        Self { token, issued_at: Instant::now(), invalidated: false }
    }

    pub fn needs_refresh(&self) -> bool {
        self.invalidated
            || self.issued_at.elapsed() >= Duration::from_secs(TOKEN_MAX_AGE_SECS)
    }

    /// Mark the session revoked (GatewayLogout, Dec 9, 2026): the token
    /// is dead even though it is not expired by time. The next loop
    /// iteration re-authenticates instead of reconnecting with it.
    /// Without this the bot would reconnect with the dead token until
    /// TOKEN_MAX_AGE_SECS (12h) elapsed.
    pub fn invalidate(&mut self) {
        self.invalidated = true;
    }

    pub fn bearer(&self) -> String {
        format!("Bearer {}", self.token)
    }
}

pub async fn login(client: &Client) -> Result<TokenHandle> {
    let username = std::env::var("PROJECT_X_USERNAME")
        .map_err(|_| anyhow!("PROJECT_X_USERNAME not set"))?;
    let api_key = std::env::var("PROJECT_X_API_KEY")
        .map_err(|_| anyhow!("PROJECT_X_API_KEY not set"))?;

    let resp: serde_json::Value = client
        .post(format!("{}/Auth/loginKey", API))
        .json(&serde_json::json!({ "userName": username, "apiKey": api_key }))
        .send()
        .await?
        .json()
        .await?;

    if resp["success"].as_bool().unwrap_or(false) {
        let token = resp["token"]
            .as_str()
            .ok_or_else(|| anyhow!("no token in auth response"))?
            .to_string();
        tracing::info!("Authenticated successfully");
        Ok(TokenHandle::new(token))
    } else {
        let code = resp["errorCode"].as_i64().unwrap_or(-1);
        Err(anyhow!("Auth failed (errorCode={code}): {resp}"))
    }
}

/// Try /Auth/validate first (cheaper), fall back to full re-login on failure.
#[allow(dead_code)]
pub async fn refresh_if_needed(client: &Client, handle: &mut TokenHandle) -> Result<()> {
    if !handle.needs_refresh() { return Ok(()); }
    tracing::info!("Token expiring, validating...");
    match validate(client, handle).await {
        Ok(()) => { tracing::info!("Token validated"); }
        Err(e) => {
            tracing::warn!("Validate failed ({e}), falling back to re-login");
            *handle = login(client).await?;
        }
    }
    Ok(())
}

async fn validate(client: &Client, handle: &mut TokenHandle) -> Result<()> {
    let resp: serde_json::Value = client
        .post(format!("{}/Auth/validate", crate::config::API))
        .header("Authorization", handle.bearer())
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await?
        .json()
        .await?;

    if resp["success"].as_bool().unwrap_or(false) {
        if let Some(new_tok) = resp["newToken"].as_str() {
            handle.token = new_tok.to_string();
            handle.issued_at = Instant::now();
            handle.invalidated = false;
        }
        Ok(())
    } else {
        Err(anyhow::anyhow!("validate rejected: {resp}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalidate_forces_refresh() {
        // A fresh token does not need a refresh; after a GatewayLogout
        // invalidation it does, even though it has not expired by time
        // (TOKEN_MAX_AGE_SECS is 12h — without invalidate() a revoked
        // token would be retried dead for up to 12h).
        let mut h = TokenHandle::new("tok".to_string());
        assert!(!h.needs_refresh());
        h.invalidate();
        assert!(h.needs_refresh());
    }
}

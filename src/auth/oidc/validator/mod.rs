use std::collections::HashMap;
use std::fs;
use std::time::Duration;

use jsonwebtoken::jwk::{AlgorithmParameters, Jwk, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode, decode_header};
use reqwest::Client;
use reqwest::header::ACCEPT;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::timeout;
use tracing::{debug, info, warn};
use url::Url;

use crate::auth::Error;
use crate::auth::oidc::Config;
use crate::identity::OidcClaims;
use angos_cache::Cache;

#[derive(Debug, Clone, Deserialize, Serialize)]
struct OpenIdConfiguration {
    issuer: String,
    jwks_uri: String,
}

#[derive(Debug)]
struct CachedJson<T> {
    value: T,
    from_cache: bool,
}

struct CachedJsonRequest<'a> {
    client: &'a Client,
    provider: &'a Config,
    cache: &'a Cache,
    cache_key: &'a str,
    url: &'a str,
    read_cache: bool,
    fetch_timeout: Duration,
}

#[derive(Clone, Copy, PartialEq)]
enum JwksRead {
    PreferCache,
    Refetch,
}

pub async fn validate_oidc_token(
    provider_name: &str,
    provider: &Config,
    token: &str,
    client: &Client,
    cache: &Cache,
) -> Result<OidcClaims, Error> {
    let header = decode_header(token)
        .map_err(|e| Error::Unauthorized(format!("Failed to decode JWT header: {e}")))?;

    let mut jwks = fetch_jwks(provider, client, cache, JwksRead::PreferCache).await?;
    if jwks.from_cache
        && cached_jwks_misses_kid(&jwks.value, &header)
        && let Some(refreshed) = refresh_jwks_rate_limited(provider, client, cache).await?
    {
        jwks = refreshed;
    }

    verify_jwt_with_header(token, &header, &jwks.value, provider_name, provider)
}

fn verify_jwt_with_header(
    token: &str,
    header: &Header,
    jwks: &JwkSet,
    provider_name: &str,
    provider: &Config,
) -> Result<OidcClaims, Error> {
    debug!(
        "JWT header: alg={:?}, kid={:?}, typ={:?}",
        header.alg, header.kid, header.typ
    );

    debug!("Available JWKs: {:?}", jwks.keys);

    let jwk = jwks
        .keys
        .iter()
        .find(|key| key.common.key_id == header.kid)
        .ok_or_else(|| {
            Error::Unauthorized(format!("No matching key found for kid: {:?}", header.kid))
        })?;

    debug!("Found matching JWK: {:?}", jwk);

    let decoding_key = decoding_key(jwk)?;

    let validation = build_validation(provider, header.alg);

    debug!(
        "Validation settings: issuer={:?}, audience={:?}, leeway={}, validate_exp={}, validate_nbf={}, algorithms={:?}",
        validation.iss,
        validation.aud,
        validation.leeway,
        validation.validate_exp,
        validation.validate_nbf,
        validation.algorithms
    );

    let token_data =
        decode::<HashMap<String, Value>>(token, &decoding_key, &validation).map_err(|e| {
            warn!("JWT decode failed with error: {:?}", e);
            Error::Unauthorized(format!("JWT validation failed: {e}"))
        })?;

    provider.verify_required_claims(&token_data.claims)?;

    debug!(
        "Token validated successfully for issuer {}",
        provider.issuer
    );
    Ok(OidcClaims {
        provider_name: provider_name.to_string(),
        claims: token_data.claims,
    })
}

/// A key the provider served but angos cannot use is the provider's failure,
/// not the caller's credential, so it reports the provider unavailable like
/// the JWKS fetch and parse that preceded it. A symmetric key is refused: in a
/// public document, anyone could sign with it.
fn decoding_key(jwk: &Jwk) -> Result<DecodingKey, Error> {
    if matches!(jwk.algorithm, AlgorithmParameters::OctetKey(_)) {
        return Err(Error::ProviderUnavailable(
            "The JWKS serves a symmetric key".to_string(),
        ));
    }
    DecodingKey::from_jwk(jwk)
        .map_err(|e| Error::ProviderUnavailable(format!("Failed to use the JWKS key: {e}")))
}

fn build_validation(provider: &Config, alg: Algorithm) -> Validation {
    let mut validation = Validation::new(alg);
    // `decode` rejects a header algorithm absent from this list, and separately
    // rejects the whole list when an entry belongs to another key family, so
    // only the allowed algorithms of the header's own family may be offered.
    validation.algorithms = provider
        .allowed_algorithms
        .iter()
        .filter(|allowed| allowed.family() == alg.family())
        .copied()
        .collect();
    // `decode` compares `iss` and `aud` only against a claim the token carries,
    // so a pinned claim has to be a required one: without this a token omitting
    // it satisfies the pin.
    validation.set_issuer(&[provider.issuer.as_str()]);
    validation.required_spec_claims.insert("iss".to_string());
    if let Some(aud) = &provider.required_audience {
        validation.set_audience(&[aud.as_str()]);
        validation.required_spec_claims.insert("aud".to_string());
    } else {
        validation.validate_aud = false;
    }
    validation.leeway = provider.clock_skew_tolerance;
    validation.validate_exp = true;
    validation.validate_nbf = true;
    validation
}

fn cached_jwks_misses_kid(jwks: &JwkSet, header: &Header) -> bool {
    let Some(kid) = header.kid.as_deref() else {
        return false;
    };
    jwks.find(kid).is_none()
}

/// The provider's bearer token, when one is configured and `url` sits on the
/// issuer's own origin. `jwks_uri` comes out of the discovery document, so an
/// issuer pointing it at a third party would otherwise be handed the token.
fn issuer_bearer_token(provider: &Config, url: &str) -> Result<Option<String>, Error> {
    let Some(path) = provider.bearer_token_file.as_deref() else {
        return Ok(None);
    };

    // `origin()` recurses into the URL nested in a `blob:` one, so a crafted
    // `jwks_uri` must not reach it.
    let on_issuer_origin = match (Url::parse(&provider.issuer), Url::parse(url)) {
        (Ok(issuer), Ok(target)) if matches!(target.scheme(), "http" | "https") => {
            issuer.origin() == target.origin()
        }
        _ => false,
    };
    if !on_issuer_origin {
        debug!("Withholding the bearer token from {url}: not on the issuer's origin");
        return Ok(None);
    }

    let token = fs::read_to_string(path).map_err(|e| {
        Error::ProviderUnavailable(format!(
            "Failed to read bearer token file {}: {e}",
            path.display()
        ))
    })?;
    Ok(Some(token.trim().to_string()))
}

/// Why a fetch failed, which decides whether it is worth remembering: an
/// issuer that said nothing at all will say nothing to the next request
/// either, while one that answered may answer differently.
enum FetchFailure {
    /// No answer: the connection failed, or the deadline passed.
    Silent(Error),
    /// The issuer answered, or the request could not be built.
    Answered(Error),
}

async fn query_json<T>(
    client: &Client,
    provider: &Config,
    url: &str,
    fetch_timeout: Duration,
) -> Result<T, FetchFailure>
where
    T: DeserializeOwned,
{
    let fetch = async {
        // The body is parsed as JSON whatever the issuer labels it, so anything
        // is acceptable; the listed types only state a preference to an issuer
        // that negotiates. A kube-apiserver serves its JWKS as
        // `application/jwk-set+json`.
        let mut request = client.get(url).header(
            ACCEPT,
            "application/jwk-set+json, application/json;q=0.9, */*;q=0.8",
        );
        if let Some(token) = issuer_bearer_token(provider, url).map_err(FetchFailure::Answered)? {
            request = request.bearer_auth(token);
        }

        let response = request.send().await.map_err(|e| {
            FetchFailure::Silent(Error::ProviderUnavailable(format!(
                "Failed to fetch URL {url}: {e}"
            )))
        })?;

        if !response.status().is_success() {
            let msg = format!("Failed to fetch URL {url}: HTTP {}", response.status());
            return Err(FetchFailure::Answered(Error::ProviderUnavailable(msg)));
        }

        response.json().await.map_err(|e| {
            FetchFailure::Answered(Error::ProviderUnavailable(format!(
                "Failed to parse JSON from {url}: {e}"
            )))
        })
    };

    timeout(fetch_timeout, fetch).await.map_err(|_| {
        FetchFailure::Silent(Error::ProviderUnavailable(format!(
            "Timed out fetching URL {url}"
        )))
    })?
}

/// Shortest interval between forced JWKS refetches for one provider. A cached
/// JWKS missing the token's kid forces a refetch, so without a floor an
/// unauthenticated client sending random kids drives one outbound fetch per
/// request. The cost is that a key rotation can take this long to be picked up.
const JWKS_REFRESH_COOLDOWN_SECS: u64 = 60;

/// A cache key for one `kind` of document about the provider's issuer. The
/// key names the issuer, not the config entry: two entries trusting one issuer
/// describe the same signing keys, so they share the cached document.
fn issuer_key(provider: &Config, kind: &str) -> String {
    format!(
        "oidc:{kind}:{}",
        hex::encode(Sha256::digest(&provider.issuer))
    )
}

async fn fetch_cached_json<T, F>(
    request: CachedJsonRequest<'_>,
    validate_fresh: F,
) -> Result<CachedJson<T>, Error>
where
    T: DeserializeOwned + Serialize,
    F: FnOnce(&T) -> Result<(), Error>,
{
    if request.read_cache {
        match request.cache.retrieve::<T>(request.cache_key).await {
            Ok(Some(value)) => {
                debug!("Using cached OIDC JSON for {}", request.cache_key);
                return Ok(CachedJson {
                    value,
                    from_cache: true,
                });
            }
            Err(err) => {
                warn!(
                    "OIDC cache retrieve failed for {}: {err}",
                    request.cache_key
                );
            }
            Ok(None) => {}
        }
    }

    // An issuer that did not answer is remembered for the cooldown, so a cold
    // cache and an unreachable issuer cost one connection attempt or timeout a
    // cooldown rather than one per request. Only silence is remembered: two
    // entries can share an issuer, and a refusal to the one carrying no bearer
    // token must not block the one that does.
    let silent_key = format!("{}:silent", request.cache_key);
    if request
        .cache
        .retrieve_value(&silent_key)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        return Err(Error::ProviderUnavailable(format!(
            "{} did not answer within the last {JWKS_REFRESH_COOLDOWN_SECS}s",
            request.url
        )));
    }
    let value = match query_json::<T>(
        request.client,
        request.provider,
        request.url,
        request.fetch_timeout,
    )
    .await
    {
        Ok(value) => value,
        Err(FetchFailure::Silent(error)) => {
            let _ = request
                .cache
                .store_value(&silent_key, "1", JWKS_REFRESH_COOLDOWN_SECS)
                .await;
            return Err(error);
        }
        Err(FetchFailure::Answered(error)) => return Err(error),
    };
    validate_fresh(&value)?;

    if let Err(err) = request
        .cache
        .store(
            request.cache_key,
            &value,
            request.provider.jwks_refresh_interval,
        )
        .await
    {
        warn!("OIDC cache store failed for {}: {err}", request.cache_key);
    }

    Ok(CachedJson {
        value,
        from_cache: false,
    })
}

/// Load the provider's JWKS. With `PreferCache` the cached document is preferred
/// under the normal request timeout, and `from_cache` on the result tells the
/// caller whether it may still be stale for a just-rotated key; `Refetch` forces
/// the fetch under the shorter refresh timeout a rotated key id needs.
async fn fetch_jwks(
    provider: &Config,
    client: &Client,
    cache: &Cache,
    read: JwksRead,
) -> Result<CachedJson<JwkSet>, Error> {
    let timeout = Duration::from_secs(match read {
        JwksRead::PreferCache => provider.http_request_timeout_secs,
        JwksRead::Refetch => provider.jwks_refresh_timeout_secs,
    });
    let cache_key = issuer_key(provider, "jwks");
    let jwks_url = match provider.jwks_uri.as_deref() {
        Some(uri) => uri.to_string(),
        None => {
            fetch_oidc_configuration_with_timeout(provider, client, cache, timeout)
                .await?
                .jwks_uri
        }
    };
    let fetched = fetch_cached_json::<JwkSet, _>(
        CachedJsonRequest {
            client,
            provider,
            cache,
            cache_key: &cache_key,
            url: &jwks_url,
            read_cache: read == JwksRead::PreferCache,
            fetch_timeout: timeout,
        },
        |_| Ok(()),
    )
    .await?;

    if !fetched.from_cache {
        info!("Fetched JWKS from {jwks_url}");
    }
    Ok(fetched)
}

/// Force a refetch unless one already ran inside
/// [`JWKS_REFRESH_COOLDOWN_SECS`], returning `None` when it is suppressed so
/// the caller keeps its cached JWKS and the token fails on the missing key.
/// The marker is claimed before fetching, so a burst of unknown-kid requests
/// costs one outbound fetch rather than one each.
async fn refresh_jwks_rate_limited(
    provider: &Config,
    client: &Client,
    cache: &Cache,
) -> Result<Option<CachedJson<JwkSet>>, Error> {
    let cooldown_key = issuer_key(provider, "jwks-refresh");
    if cache
        .retrieve_value(&cooldown_key)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        debug!(
            "Skipping JWKS refresh for issuer {}: one already ran within the cooldown",
            provider.issuer
        );
        return Ok(None);
    }
    let _ = cache
        .store_value(&cooldown_key, "1", JWKS_REFRESH_COOLDOWN_SECS)
        .await;

    info!("Refreshing JWKS for issuer {}", provider.issuer);
    fetch_jwks(provider, client, cache, JwksRead::Refetch)
        .await
        .map(Some)
}

async fn fetch_oidc_configuration_with_timeout(
    provider: &Config,
    client: &Client,
    cache: &Cache,
    fetch_timeout: Duration,
) -> Result<OpenIdConfiguration, Error> {
    let cache_key = issuer_key(provider, "config");
    let config_url = format!(
        "{}/.well-known/openid-configuration",
        provider.issuer.trim_end_matches('/')
    );
    let fetched = fetch_cached_json::<OpenIdConfiguration, _>(
        CachedJsonRequest {
            client,
            provider,
            cache,
            cache_key: &cache_key,
            url: &config_url,
            read_cache: true,
            fetch_timeout,
        },
        |config| {
            if config.issuer == provider.issuer {
                Ok(())
            } else {
                Err(Error::Unauthorized(format!(
                    "OIDC configuration issuer mismatch: expected {}, got {}",
                    provider.issuer, config.issuer
                )))
            }
        },
    )
    .await?;

    if !fetched.from_cache {
        info!("Fetched OIDC configuration from {config_url}");
    }
    Ok(fetched.value)
}

#[cfg(test)]
pub mod tests;

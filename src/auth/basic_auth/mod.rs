#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::available_parallelism;
use std::time::{Duration, Instant};

use argon2::{
    Algorithm, Argon2, Params, PasswordHash as Argon2PasswordHash, PasswordVerifier, Version,
};
use hmac::{Hmac, KeyInit, Mac};
use http::request::Parts;
use serde::{Deserialize, Deserializer, de};
use sha2::Sha256;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use tracing::{debug, instrument};
use uuid::Uuid;

use crate::auth::authorization::basic_credentials;
use crate::auth::{AuthResult, Error};
use crate::identity::ClientIdentity;

/// An Argon2 password hash string, validated at deserialize time.
#[derive(Clone)]
pub struct PasswordHash(Argon2PasswordHash);

impl fmt::Debug for PasswordHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl PasswordHash {
    pub fn as_password_hash(&self) -> &Argon2PasswordHash {
        &self.0
    }
}

impl<'de> Deserialize<'de> for PasswordHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let source = String::deserialize(deserializer)?;
        let hash = Argon2PasswordHash::new(&source)
            .map_err(|e| de::Error::custom(format!("invalid Argon2 password hash: {e}")))?;
        // A PHC string can name another algorithm or carry no hash, and no
        // password would ever match it.
        let verifiable = Algorithm::try_from(hash.algorithm.as_str()).is_ok()
            && hash
                .version
                .is_none_or(|version| Version::try_from(version).is_ok())
            && Params::try_from(&hash).is_ok()
            && hash.hash.is_some();
        if !verifiable {
            return Err(de::Error::custom(
                "invalid Argon2 password hash: it needs an Argon2 variant, valid parameters and a hash",
            ));
        }
        Ok(Self(hash))
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub username: String,
    pub password: PasswordHash,
}

/// A configured identity, keyed by its username.
struct User {
    id: String,
    password: PasswordHash,
}

pub struct BasicAuthValidator {
    users: HashMap<String, User>,
    /// Hash verified on the unknown-username path so a miss costs the same
    /// Argon2 work as a hit and response timing cannot enumerate usernames.
    /// `None` without identities, which leave no username to enumerate.
    timing_guard: Option<PasswordHash>,
    /// Caps concurrent verifications at the core count, so a flood queues here
    /// instead of piling up blocking threads.
    verifications: Arc<Semaphore>,
    /// Keyed with random bytes per validator, so a reload forgets every login.
    login_mac: Hmac<Sha256>,
    /// Logins verified in the last [`VERIFIED_LOGIN_TTL`], by username. Only
    /// successes land here, so it holds at most one entry per identity.
    verified: Mutex<HashMap<String, VerifiedLogin>>,
}

/// When a login passed Argon2, and the MAC of its `username:password`.
struct VerifiedLogin {
    at: Instant,
    mac: Vec<u8>,
}

/// Wall time every rejection takes, so an unknown username and a wrong password
/// are indistinguishable whatever the hashes cost.
const REJECTION_FLOOR: Duration = Duration::from_secs(1);

/// How long a verified login skips Argon2 when a client repeats it.
const VERIFIED_LOGIN_TTL: Duration = Duration::from_secs(60);

/// Keys identities by username, rejecting duplicates: they would otherwise
/// collapse into whichever the map iterates last, changing the identity id
/// across restarts.
fn build_users(identities: &HashMap<String, Config>) -> Result<HashMap<String, User>, Error> {
    let mut users = HashMap::with_capacity(identities.len());
    for (id, config) in identities {
        if users
            .insert(
                config.username.clone(),
                User {
                    id: id.clone(),
                    password: config.password.clone(),
                },
            )
            .is_some()
        {
            return Err(Error::Initialization(format!(
                "duplicate basic-auth username '{}' across [auth.identity] entries",
                config.username
            )));
        }
    }
    Ok(users)
}

impl BasicAuthValidator {
    /// # Errors
    ///
    /// Returns [`Error::Initialization`] when two identities share a username.
    pub fn try_new(identities: &HashMap<String, Config>) -> Result<Self, Error> {
        let mut key = [0; 64];
        for chunk in key.as_chunks_mut::<16>().0 {
            *chunk = Uuid::new_v4().into_bytes();
        }
        Ok(Self {
            users: build_users(identities)?,
            // A configured hash costs what the real verifications cost, whatever
            // parameters the operator hashed with.
            timing_guard: identities
                .values()
                .next()
                .map(|config| config.password.clone()),
            verifications: Arc::new(Semaphore::new(
                available_parallelism().map_or(1, NonZeroUsize::get),
            )),
            login_mac: Hmac::new(&key.into()),
            verified: Mutex::new(HashMap::new()),
        })
    }

    /// Runs Argon2 on the blocking pool so a flood of `Basic` headers cannot
    /// stall the async workers. A login that passed it in the last
    /// [`VERIFIED_LOGIN_TTL`] skips it, compared in constant time.
    #[instrument(skip(self, password))]
    async fn validate_credentials(
        &self,
        username: &str,
        password: String,
    ) -> Result<Option<String>, Error> {
        let user = self.users.get(username);
        let mut mac = self.login_mac.clone();
        mac.update(format!("{username}:{password}").as_bytes());
        if let Some(user) = user
            && self
                .verified
                .lock()
                .await
                .get(username)
                .is_some_and(|login| {
                    login.at.elapsed() < VERIFIED_LOGIN_TTL
                        && mac.clone().verify_slice(&login.mac).is_ok()
                })
        {
            return Ok(Some(user.id.clone()));
        }
        // On a miss, burn the same Argon2 work as a real verification so
        // response timing cannot reveal whether the username exists.
        let Some(hash) = user
            .map(|user| &user.password)
            .or(self.timing_guard.as_ref())
            .cloned()
        else {
            return Ok(None);
        };
        let permit = Arc::clone(&self.verifications)
            .acquire_owned()
            .await
            .map_err(|e| Error::Execution(e.to_string()))?;
        let verified = spawn_blocking(move || {
            // Held here so a dropped request keeps its permit until Argon2 ends.
            let _permit = permit;
            Argon2::default().verify_password(password.as_bytes(), hash.as_password_hash())
        })
        .await
        .map_err(|e| Error::Execution(e.to_string()))?;

        let Some(user) = user else {
            debug!("Username not found in credentials");
            return Ok(None);
        };
        match verified {
            Ok(()) => {
                self.verified.lock().await.insert(
                    username.to_string(),
                    VerifiedLogin {
                        at: Instant::now(),
                        mac: mac.finalize().into_bytes().to_vec(),
                    },
                );
                Ok(Some(user.id.clone()))
            }
            Err(error) => {
                debug!("Password verification failed: {error}");
                Ok(None)
            }
        }
    }

    pub async fn authenticate(
        &self,
        parts: &Parts,
        identity: &mut ClientIdentity,
    ) -> Result<AuthResult, Error> {
        let Some((username, password)) = basic_credentials(&parts.headers) else {
            return Ok(AuthResult::NoCredentials);
        };

        let started = Instant::now();
        if let Some(identity_id) = self.validate_credentials(&username, password).await? {
            identity.id = Some(identity_id);
            identity.username = Some(username);
            return Ok(AuthResult::Authenticated);
        }

        // Held to the floor rather than delayed by it, so every rejection
        // answers at the same moment.
        sleep(REJECTION_FLOOR.saturating_sub(started.elapsed())).await;
        Err(Error::Unauthorized(
            "Invalid basic auth credentials".to_string(),
        ))
    }
}

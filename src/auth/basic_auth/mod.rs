#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::available_parallelism;
use std::time::{Duration, Instant};

use argon2::{Argon2, PasswordHash as Argon2PasswordHash, PasswordVerifier};
use http::request::Parts;
use serde::{Deserialize, Deserializer, de};
use tokio::sync::Semaphore;
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use tracing::{debug, instrument};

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
        Argon2PasswordHash::new(&source)
            .map(Self)
            .map_err(|e| de::Error::custom(format!("invalid Argon2 password hash: {e}")))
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
}

/// Wall time every rejection takes, so an unknown username and a wrong password
/// are indistinguishable whatever the hashes cost, and guessing is throttled.
const REJECTION_FLOOR: Duration = Duration::from_secs(1);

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
    pub fn new(identities: &HashMap<String, Config>) -> Result<Self, Error> {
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
        })
    }

    /// Runs Argon2 on the blocking pool so a flood of `Basic` headers cannot
    /// stall the async workers.
    #[instrument(skip(self, password))]
    async fn validate_credentials(
        &self,
        username: &str,
        password: String,
    ) -> Result<Option<String>, Error> {
        let user = self.users.get(username);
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
            Ok(()) => Ok(Some(user.id.clone())),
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

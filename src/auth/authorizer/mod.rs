use std::collections::HashMap;
use std::sync::Arc;

use http::request::Parts;
use reqwest::Client;
use reqwest::redirect::Policy;
use tracing::{debug, info, instrument, warn};

use angos_oci::Namespace;
use angos_oci::request::BlobMount;

use crate::auth::Error;
use crate::auth::webhook::WebhookAuthorizer;
use crate::configuration::Configuration;
use crate::identity::{Action, ClientIdentity};
use crate::policy::{AccessPolicy, PolicyDecision, RepositoryPolicy};
use crate::registry::{Registry, Repository};
use angos_mtls_client::{ClientTls, build_client};

const ACCESS_DENIED: &str = "Access denied";

pub struct Authorizer {
    global_access_policy: AccessPolicy,
    global_authorization_webhook: Option<Arc<WebhookAuthorizer>>,
    repositories: HashMap<String, AuthorizerRepository>,
}

struct AuthorizerRepository {
    access_policy: Option<AccessPolicy>,
    /// The repository's own webhook, or the global one it inherits.
    authorization_webhook: Option<Arc<WebhookAuthorizer>>,
}

impl Authorizer {
    pub fn try_new(config: &Configuration) -> Result<Self, Error> {
        let global_access_policy = AccessPolicy::new(config.global.access_policy.clone());

        let webhook_authorizers = build_webhooks(config)?;

        let global_authorization_webhook = config
            .global
            .authorization_webhook
            .as_ref()
            .map(|name| lookup_webhook(&webhook_authorizers, name))
            .transpose()?;

        let repositories = build_repositories(
            config,
            &webhook_authorizers,
            global_authorization_webhook.as_ref(),
        )?;

        Ok(Self {
            global_access_policy,
            global_authorization_webhook,
            repositories,
        })
    }

    #[instrument(skip(self, request, registry, identity))]
    pub async fn authorize_request(
        &self,
        action: &Action,
        identity: &ClientIdentity,
        request: &Parts,
        registry: &Registry,
    ) -> Result<(), Error> {
        if let Some(webhook) = self.enforce_policies(action, identity, registry)? {
            enforce_webhook(webhook, action, identity, request).await?;
        }
        Ok(())
    }

    /// The access-policy half of [`Self::authorize_request`]: on an allow, the
    /// webhook that must still agree, if any.
    fn enforce_policies(
        &self,
        action: &Action,
        identity: &ClientIdentity,
        registry: &Registry,
    ) -> Result<Option<&WebhookAuthorizer>, Error> {
        let namespace = action.namespace();
        let repository =
            namespace.and_then(|namespace| registry.repository_for_namespace(namespace));

        debug!("Evaluating global access policy");
        enforce_policy(
            self.global_access_policy.evaluate(
                action,
                identity,
                self.repository_policy(repository),
            ),
            "global",
            identity,
        )?;

        // A namespace no `[repository]` declares has no repository policy and no
        // repository webhook, so the global webhook gates it as it does a request
        // carrying no namespace at all.
        let (Some(repository), Some(namespace)) = (repository, namespace) else {
            return Ok(self.global_authorization_webhook.as_deref());
        };
        self.enforce_namespace_policies(repository, namespace, action, identity)
    }

    /// Resolves a source namespace from which `identity` may already read
    /// `mount.digest`: the precondition for granting a cross-repo blob mount.
    /// Without it a caller could mount, then read, any blob held by any other
    /// namespace, bypassing the source's read policy; `None` means degrade to a
    /// normal upload session.
    #[instrument(skip(self, request, registry, identity))]
    pub async fn authorize_mount_source(
        &self,
        mount: &BlobMount,
        identity: &ClientIdentity,
        request: &Parts,
        registry: &Registry,
    ) -> Result<Option<Namespace>, Error> {
        for source in registry.mount_source_candidates(mount).await? {
            let action = Action::GetBlob {
                namespace: source.clone(),
                digest: mount.digest.clone(),
            };
            let webhook = match self.enforce_policies(&action, identity, registry) {
                Ok(webhook) => webhook,
                Err(Error::Unauthorized(_)) => continue,
                Err(error) => return Err(error),
            };
            // Only the first candidate the policies allow asks the webhook, so
            // a mount costs one round-trip at most.
            let Some(webhook) = webhook else {
                return Ok(Some(source));
            };
            return match enforce_webhook(webhook, &action, identity, request).await {
                Ok(()) => Ok(Some(source)),
                Err(Error::Unauthorized(_)) => Ok(None),
                Err(error) => Err(error),
            };
        }
        Ok(None)
    }

    fn enforce_namespace_policies(
        &self,
        repository: &Repository,
        namespace: &Namespace,
        action: &Action,
        identity: &ClientIdentity,
    ) -> Result<Option<&WebhookAuthorizer>, Error> {
        debug!(
            "Evaluating repository access policy for namespace: {namespace} ({})",
            repository.name
        );

        let auth_repo = self
            .repositories
            .get(repository.name.as_ref())
            .ok_or_else(|| {
                Error::Execution(format!(
                    "Repository '{}' not found in authorizer",
                    repository.name
                ))
            })?;

        if let Some(access_policy) = &auth_repo.access_policy {
            enforce_policy(
                access_policy.evaluate(action, identity, RepositoryPolicy::Declared),
                &format!("repository '{}'", repository.name),
                identity,
            )?;
        }

        // Reject pull-through pushes before the paid webhook round-trip: a
        // pull-through cache never accepts writes whatever a webhook would say.
        if repository.is_pull_through() && action.is_push() {
            return Err(Error::Unauthorized(
                "Push operations are not supported on pull-through cache repositories".to_string(),
            ));
        }

        Ok(auth_repo.authorization_webhook.as_deref())
    }

    /// Whether `identity` may see `namespace` in the catalog listing under the
    /// access policies: the global policy, then the covering repository's when
    /// it declares one. The webhook is deliberately not consulted, since one
    /// call per entry per page would be prohibitive, and hiding a repository is
    /// a policy-visibility concern rather than a per-request authorization.
    #[must_use]
    pub fn allows_catalog_entry(
        &self,
        namespace: &Namespace,
        identity: &ClientIdentity,
        registry: &Registry,
    ) -> bool {
        let repository = registry.repository_for_namespace(namespace);
        // A repository is listable when the client could list its tags: the
        // catalog is a listing, so it gates on the same read.
        let action = Action::ListTags {
            namespace: namespace.clone(),
            n: None,
            last: None,
        };
        let global = self.global_access_policy.evaluate(
            &action,
            identity,
            self.repository_policy(repository),
        );
        if !matches!(global, PolicyDecision::Allow) {
            return false;
        }
        repository
            .and_then(|repository| self.repositories.get(repository.name.as_ref()))
            .and_then(|auth_repo| auth_repo.access_policy.as_ref())
            .is_none_or(|policy| {
                matches!(
                    policy.evaluate(&action, identity, RepositoryPolicy::Declared),
                    PolicyDecision::Allow
                )
            })
    }

    /// Whether the `[repository]` covering the request carries its own access
    /// policy, so that policy decides it after the global one. Global rules read
    /// it as `has_repository_policy()` to hand the decision over instead of
    /// restating every repository rule globally.
    fn repository_policy(&self, repository: Option<&Repository>) -> RepositoryPolicy {
        let declared = repository
            .and_then(|repository| self.repositories.get(repository.name.as_ref()))
            .is_some_and(|auth_repo| auth_repo.access_policy.is_some());
        if declared {
            RepositoryPolicy::Declared
        } else {
            RepositoryPolicy::Undeclared
        }
    }
}

fn build_webhooks(
    config: &Configuration,
) -> Result<HashMap<String, Arc<WebhookAuthorizer>>, Error> {
    let mut webhooks = HashMap::with_capacity(config.auth.webhook.len());
    // Webhooks with the same TLS settings share one client.
    let mut clients: HashMap<ClientTls, Client> = HashMap::new();
    for (name, webhook_config) in &config.auth.webhook {
        let client = if let Some(client) = clients.get(&webhook_config.tls) {
            client.clone()
        } else {
            let client = build_client(
                Client::builder().redirect(Policy::none()),
                &webhook_config.tls,
            )
            .map_err(|e| {
                Error::Initialization(format!("Failed to create webhook '{name}': {e}"))
            })?;
            clients.insert(webhook_config.tls.clone(), client.clone());
            client
        };
        let authorizer = WebhookAuthorizer::new(name.clone(), webhook_config.clone(), client);
        webhooks.insert(name.clone(), Arc::new(authorizer));
    }
    Ok(webhooks)
}

fn build_repositories(
    config: &Configuration,
    webhook_authorizers: &HashMap<String, Arc<WebhookAuthorizer>>,
    global_webhook: Option<&Arc<WebhookAuthorizer>>,
) -> Result<HashMap<String, AuthorizerRepository>, Error> {
    let mut repositories = HashMap::with_capacity(config.repository.len());
    for (name, repo_config) in &config.repository {
        let access_policy = repo_config.access_policy.clone().map(AccessPolicy::new);

        let authorization_webhook = match repo_config.authorization_webhook.as_deref() {
            None => global_webhook.cloned(),
            Some("") => None,
            Some(name) => Some(lookup_webhook(webhook_authorizers, name)?),
        };

        repositories.insert(
            name.clone(),
            AuthorizerRepository {
                access_policy,
                authorization_webhook,
            },
        );
    }
    Ok(repositories)
}

/// Map a policy `decision` for `scope` (e.g. `"global"`, `"repository 'foo'"`)
/// to an authorization result, logging and denying on `Deny` or
/// `Indeterminate`.
fn enforce_policy(
    decision: PolicyDecision,
    scope: &str,
    identity: &ClientIdentity,
) -> Result<(), Error> {
    match decision {
        PolicyDecision::Allow => Ok(()),
        PolicyDecision::Deny => {
            log_denial(&format!("{scope} policy"), identity);
            Err(Error::Unauthorized(ACCESS_DENIED.to_string()))
        }
        PolicyDecision::Indeterminate(err) => {
            warn!("{scope} access policy indeterminate, denying: {err}");
            log_denial(&format!("{scope} policy (indeterminate)"), identity);
            Err(Error::Unauthorized(ACCESS_DENIED.to_string()))
        }
    }
}

/// Evaluate `webhook` for the request, denying when it does not grant access.
async fn enforce_webhook(
    webhook: &WebhookAuthorizer,
    action: &Action,
    identity: &ClientIdentity,
    request: &Parts,
) -> Result<(), Error> {
    debug!("Evaluating webhook authorization: {}", webhook.name());
    if webhook.authorize(action, identity, request).await? {
        return Ok(());
    }
    log_denial(&format!("webhook '{}'", webhook.name()), identity);
    Err(Error::Unauthorized(ACCESS_DENIED.to_string()))
}

/// The audit line names the authenticator's one classification, so it and the
/// request span never disagree.
fn log_denial(reason: &str, identity: &ClientIdentity) {
    info!(
        "Access denied: {reason} | Identity: auth_type={} id={:?} username={:?} client_ip={:?} \
         certificate_organizations={:?} certificate_common_names={:?} oidc_provider_name={:?}",
        identity.auth_method.as_str(),
        identity.id,
        identity.username,
        identity.client_ip,
        identity.certificate.organizations,
        identity.certificate.common_names,
        identity.oidc.as_ref().map(|oidc| &oidc.provider_name),
    );
}

fn lookup_webhook(
    authorizers: &HashMap<String, Arc<WebhookAuthorizer>>,
    name: &str,
) -> Result<Arc<WebhookAuthorizer>, Error> {
    authorizers.get(name).cloned().ok_or_else(|| {
        Error::Initialization(format!(
            "Internal: webhook '{name}' missing from authorizer map",
        ))
    })
}

#[cfg(test)]
mod tests;

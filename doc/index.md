# Angos Documentation

Angos is a container registry. It implements the OCI distribution specification, so Docker, Podman, containerd and other OCI clients work with it unchanged.

## Getting Started

If you haven't used Angos before, start here:

- [Quickstart](tutorials/quickstart.md) - Get a registry running in 5 minutes
- [Your First Private Registry](tutorials/your-first-private-registry.md) - Add authentication and access control
- [Mirror Docker Hub](tutorials/mirror-docker-hub.md) - Set up a pull-through cache

## How-To Guides

Each guide covers one task:

### Deployment
- [Deploy with Docker Compose](how-to/deploy-docker-compose.md)
- [Deploy on Kubernetes](how-to/deploy-kubernetes.md)

### Authentication
- [Configure mTLS](how-to/configure-mtls.md)
- [Configure GitHub Actions OIDC](how-to/configure-github-actions-oidc.md)
- [Push from GitHub Actions](how-to/push-from-github-actions.md)
- [Configure OIDC](how-to/configure-generic-oidc.md)
- [Configure Kubernetes OIDC](how-to/configure-kubernetes-oidc.md)

### Policies
- [Set Up Access Control](how-to/set-up-access-control.md)
- [Configure Retention Policies](how-to/configure-retention-policies.md)
- [Protect Tags with Immutability](how-to/protect-tags-immutability.md)
- [Configure Webhook Authorization](how-to/configure-webhook-authorization.md)

### Events
- [Configure Event Webhooks](how-to/configure-event-webhooks.md)
- [Scan Images with an External Scanner](how-to/scan-images.md)

### Replication
- [Configure Replication](how-to/configure-replication.md)

### Operations
- [Run Storage Maintenance](how-to/run-storage-maintenance.md)
- [Enable Durable Cache Jobs](how-to/durable-cache-jobs.md)
- [Enable the Web UI](how-to/enable-web-ui.md)
- [Explore Image Filesystems](how-to/explore-image-filesystems.md)
- [Upgrade](how-to/upgrade.md)
- [Troubleshoot Common Issues](how-to/troubleshoot-common-issues.md)

## Reference


- [Configuration Reference](reference/configuration.md) - All configuration options
- [CLI Reference](reference/cli.md) - Command-line interface
- [CEL Expressions Reference](reference/cel-expressions.md) - Policy language reference
- [API Endpoints Reference](reference/api-endpoints.md) - OCI and extension APIs
- [Web UI Reference](reference/ui.md) - Web interface
- [Event Webhooks Reference](reference/event-webhooks.md) - Event webhook configuration and payloads
- [Metrics Reference](reference/metrics.md) - Prometheus metrics

## Understanding Angos

These pages explain how Angos works and why:

- [Architecture Overview](explanation/architecture.md) - System design and components
- [Storage Backends](explanation/storage-backends.md) - S3 and filesystem storage options
- [Authentication and Authorization](explanation/authentication-authorization.md) - Security model
- [Pull-Through Caching](explanation/pull-through-caching.md) - How caching works
- [Bi-Directional Replication](explanation/replication.md) - How content mirrors to downstream registries
- [Security Model](explanation/security-model.md) - Trust boundaries and best practices

## Key Features

- Stores container images and other OCI artifacts, following version 1.1 of the OCI Distribution Specification
- Runs natively on Kubernetes: it reads and watches its configuration in ConfigMaps and Secrets, and accepts service-account tokens
- Caches images from upstream registries such as Docker Hub
- Replicates repositories to other registries, one way or both ways
- Decides who can do what with CEL policies, or by asking a webhook you run
- Deletes old tags by the rules you set, and refuses to overwrite the tags you mark as immutable
- Authenticates clients with mTLS certificates, or with OIDC tokens from GitHub Actions, Google, Okta and others
- Exchanges a client's credential for a bearer token the registry signs
- Tells other systems about pushes and deletes through webhooks
- Has images scanned by Grype or Trivy, and stores the report with the image
- Runs its maintenance commands, `scrub` and `prune`, while the server is up
- Has a web UI where you can sign in with OIDC, browse and manage images, and look at the files in each layer

## Getting Help

- [Troubleshoot Common Issues](how-to/troubleshoot-common-issues.md)
- [GitHub Issues](https://github.com/project-angos/angos/issues)

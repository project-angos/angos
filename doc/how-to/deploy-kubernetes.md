---
displayed_sidebar: howto
sidebar_position: 2
title: "Deploy on Kubernetes"
---

# Deploy on Kubernetes

Deploy Angos on Kubernetes as a stateless service. Angos requires only configuration and storage, the binary itself is stateless.

## Prerequisites

- Kubernetes cluster
- `kubectl` configured
- S3-compatible storage (AWS S3, Exoscale SOS, etc.) for production deployments
- Optional: Redis, to share upstream tokens between replicas
- Optional: Ingress controller for external access

---

## Quick Start with Kustomize

### Step 1: Clone the Repository

```bash
git clone https://github.com/project-angos/angos.git
cd angos
```

### Step 2: Fill in the configuration

Set the S3 bucket, the public URL and the repositories in
`contrib/kubernetes/kustomize/base/config.toml`, and the S3 keys, a token
signing key and an identity in `base/credentials-secret.yaml`; the README
beside them lists every value. `config.toml` references each secret by key, so
a rotated one applies without a restart, as the steps below show.

### Step 3: Choose a TLS termination approach

```bash
# TLS terminated by an ingress controller
kubectl apply -k contrib/kubernetes/kustomize/overlays/simple

# TLS terminated at a Gateway, through an HTTPRoute
kubectl apply -k contrib/kubernetes/kustomize/overlays/gateway-api

# TLS passthrough (required for mTLS policy enforcement)
kubectl apply -k contrib/kubernetes/kustomize/overlays/tls

# TLS passthrough at a Gateway, through a TLSRoute, with a client CA
kubectl apply -k contrib/kubernetes/kustomize/overlays/tls-gateway-api
```

Each overlay lists an optional `kubernetes-oidc` component, which lets pods pull
with their own service-account token; [angos-kubelet-credential-provider](https://github.com/project-angos/angos-kubelet-credential-provider)
installs the kubelet plugin those pulls need on every node. See
[Configure Kubernetes OIDC](configure-kubernetes-oidc.md).

---

## Recommended Deployment (S3 + Stateless)

This is the production-ready pattern: stateless Deployment + S3 storage backend.

### Step 1: Create Namespace

```yaml
# namespace.yaml
apiVersion: v1
kind: Namespace
metadata:
  name: registry
```

### Step 2: Create the Configuration and Its Credentials

Angos reads its configuration through the Kubernetes API and watches it there,
so an edit to the ConfigMap, or to a Secret it references, applies without a
restart. The configuration itself holds no secret: it references each
credential, a key of a Secret, with `{ from_secret = "NAME", key = "KEY" }`. See
[Value References](../reference/configuration.md#value-references).

```toml
# config.toml
[server]
bind_address = "0.0.0.0"
port = 8000

[blob_store.s3]
bucket = "my-registry-bucket"
endpoint = "https://s3.amazonaws.com"
region = "us-east-1"
access_key_id = { from_secret = "registry-credentials", key = "s3-access-key-id" }
secret_key = { from_secret = "registry-credentials", key = "s3-secret-key" }

[metadata_store.s3]
bucket = "my-registry-bucket"
endpoint = "https://s3.amazonaws.com"
region = "us-east-1"
access_key_id = { from_secret = "registry-credentials", key = "s3-access-key-id" }
secret_key = { from_secret = "registry-credentials", key = "s3-secret-key" }

[ui]
enabled = true
name = "My Registry"
```

```bash
kubectl create configmap registry-config \
  --namespace registry \
  --from-file=config.toml=config.toml
kubectl create secret generic registry-credentials \
  --namespace registry \
  --from-literal=s3-access-key-id=YOUR_ACCESS_KEY \
  --from-literal=s3-secret-key=YOUR_SECRET_KEY
```

Angos uses a value verbatim, so create a Secret with `--from-literal`, or from
files without a trailing newline.

#### Credentials from External Secrets Operator, Vault or sealed-secrets

Whatever writes the Secret only has to write plain keys; Angos picks up a
rotated value within a second:

```yaml
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: registry-credentials
  namespace: registry
spec:
  secretStoreRef:
    name: vault
    kind: SecretStore
  target:
    name: registry-credentials
  data:
    - secretKey: s3-access-key-id
      remoteRef: { key: registry/s3, property: access_key_id }
    - secretKey: s3-secret-key
      remoteRef: { key: registry/s3, property: secret_key }
```

#### Configuration Snippets by Label

`-c` is repeatable, and a `configmap-selector:` source merges every ConfigMap
carrying a label, in name order, so a team can own a snippet such as its
`[repository]` sections:

```yaml
args:
  - -c
  - configmap:registry-config/config.toml
  - -c
  - configmap-selector:angos.dev/config=registry
  - server
```

Discovery needs `list` and `watch` on every ConfigMap of the namespace, and
whoever may create a labelled ConfigMap there can reconfigure the registry. See
[Kubernetes Sources](../reference/configuration.md#kubernetes-sources).

### Step 3: Grant the Service Account Read Access

The registry reads with its own service account. Grant it `get`, `list` and
`watch` on the ConfigMap and every Secret it references, by name:

```yaml
# rbac.yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: registry
  namespace: registry
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: registry-config
  namespace: registry
rules:
  - apiGroups: [""]
    resources: [configmaps]
    resourceNames: [registry-config]
    verbs: [get, list, watch]
  - apiGroups: [""]
    resources: [secrets]
    resourceNames: [registry-credentials]
    verbs: [get, list, watch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: registry-config
  namespace: registry
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: registry-config
subjects:
  - kind: ServiceAccount
    name: registry
    namespace: registry
```

If the configuration references a Secret this Role does not list, the load
fails with a `403` naming it.

### Step 4: Create stateless Deployment

```yaml
# deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: registry
  namespace: registry
spec:
  replicas: 3
  selector:
    matchLabels:
      app: registry
  template:
    metadata:
      labels:
        app: registry
    spec:
      serviceAccountName: registry
      containers:
        - name: registry
          image: ghcr.io/project-angos/angos:latest
          args: ["-c", "configmap:registry-config/config.toml", "server"]
          ports:
            - containerPort: 8000
          livenessProbe:
            httpGet:
              path: /healthz
              port: 8000
            initialDelaySeconds: 5
            periodSeconds: 10
          readinessProbe:
            httpGet:
              path: /readyz
              port: 8000
            initialDelaySeconds: 5
            periodSeconds: 5
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              cpu: 1000m
              memory: 1Gi
```

The image runs as UID 65534. The S3 deployment above writes nothing locally,
but a pod that mounts a PersistentVolume for `[blob_store.fs]` must make it
writable to that user with a pod-level `securityContext`:

```yaml
    spec:
      securityContext:
        fsGroup: 65534
```

### Step 5: Create Service

```yaml
# service.yaml
apiVersion: v1
kind: Service
metadata:
  name: registry
  namespace: registry
spec:
  selector:
    app: registry
  ports:
    - port: 8000
      targetPort: 8000
```

### Step 6: Create Ingress

```yaml
# ingress.yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: registry
  namespace: registry
  annotations:
    cert-manager.io/cluster-issuer: letsencrypt-prod
spec:
  ingressClassName: nginx
  tls:
    - hosts:
        - registry.example.com
      secretName: registry-tls
  rules:
    - host: registry.example.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: registry
                port:
                  number: 8000
```

### Step 7: Apply Manifests

```bash
kubectl apply -f namespace.yaml
kubectl create configmap registry-config \
  --namespace registry \
  --from-file=config.toml=config.toml
kubectl create secret generic registry-credentials \
  --namespace registry \
  --from-literal=s3-access-key-id=YOUR_ACCESS_KEY \
  --from-literal=s3-secret-key=YOUR_SECRET_KEY
kubectl apply -f rbac.yaml
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml
kubectl apply -f ingress.yaml
```

---

## With Redis for Caching

Replicas need no coordination backend, and no shared cache: every tag, revision and referrer read goes to the metadata store, so a replica never serves what a peer has already moved. The cache holds only upstream tokens, each bounded by a TTL, so a per-replica copy is safe. An optional Redis shares them, so a new replica starts warm.

### Deploy Redis

Create a Secret holding the Redis password and the URL Angos connects with:

```bash
REDIS_PASSWORD=$(openssl rand -hex 32)
kubectl create secret generic registry-redis \
  --namespace registry \
  --from-literal=password="$REDIS_PASSWORD" \
  --from-literal=url="redis://:$REDIS_PASSWORD@redis:6379"
```

```yaml
# redis.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: redis
  namespace: registry
spec:
  replicas: 1
  selector:
    matchLabels:
      app: redis
  template:
    metadata:
      labels:
        app: redis
    spec:
      containers:
        - name: redis
          image: redis:7-alpine
          args: ["--requirepass", "$(REDIS_PASSWORD)"]
          env:
            - name: REDIS_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: registry-redis
                  key: password
          ports:
            - containerPort: 6379
---
apiVersion: v1
kind: Service
metadata:
  name: redis
  namespace: registry
spec:
  selector:
    app: redis
  ports:
    - port: 6379
```

### Update Configuration

Add Redis to `config.toml`:

```toml
[cache.redis]
url = { from_secret = "registry-redis", key = "url" }
key_prefix = "angos"
```

Add `registry-redis` to the `resourceNames` of the `secrets` rule in
`rbac.yaml`, so the registry can read it.

---

## Scheduled Storage Maintenance (CronJob)

Run periodic maintenance to verify storage integrity. For retention enforcement, add a second CronJob with `args: ["-c", "configmap:registry-config/config.toml", "prune"]`; see [Configure Retention Policies](configure-retention-policies.md). The kustomize base ships both, prune at :15 and scrub at :45, so the scrub reclaims what the prune just unreferenced. The `reconcile-replication`, `reconcile-scan` and `reconcile-index` components add a daily run of each `reconcile` pass, to include once the configuration they act on exists; see the [kustomize README](https://github.com/project-angos/angos/tree/main/contrib/kubernetes/kustomize).

**Important:** With S3 storage, the scrub job needs no volume at all: it reads the configuration through the API with the registry's service account.

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: registry-maintenance
  namespace: registry
spec:
  schedule: "0 3 * * *"  # Daily at 3 AM
  jobTemplate:
    spec:
      template:
        spec:
          serviceAccountName: registry
          containers:
            - name: scrub
              image: ghcr.io/project-angos/angos:latest
              args: ["-c", "configmap:registry-config/config.toml", "scrub"]
          restartPolicy: OnFailure
```

---

## Verification

```bash
# Check pods
kubectl get pods -n registry

# View logs
kubectl logs -n registry -l app=registry -f

# Port forward for testing
kubectl port-forward -n registry svc/registry 8000:8000

# Test
curl http://localhost:8000/v2/
```

---

## Backup and Disaster Recovery

### With S3 Storage (Recommended)

Angos is stateless: only configuration and S3 bucket data need protection.

**Protect the S3 Bucket:**

1. **Enable versioning:**
   ```bash
   aws s3api put-bucket-versioning \
     --bucket my-registry-bucket \
     --versioning-configuration Status=Enabled
   ```

2. **Enable cross-region replication:**
   ```bash
   aws s3api put-bucket-replication \
     --bucket my-registry-bucket \
     --replication-configuration file://replication.json
   ```

3. **Enable MFA delete protection** (requires root access):
   ```bash
   aws s3api put-bucket-versioning \
     --bucket my-registry-bucket \
     --versioning-configuration Status=Enabled,MFADelete=Enabled
   ```

**Backup Configuration:**

Store `config.toml` and TLS certificates in version control or a separate secure location:

```bash
# Backup current config and secrets
kubectl get configmap -n registry registry-config -o yaml > config-backup.yaml
kubectl get secret -n registry registry-credentials -o yaml > credentials-backup.yaml
kubectl get secret -n registry registry-tls -o yaml > tls-backup.yaml
```

**Recovery Plan:**

- **Bucket loss:** Restore from cross-region replication or versioning. If the blob store and the metadata store use two buckets, restore both to the same moment, then [run scrub](run-storage-maintenance.md#after-restoring-a-backup)
- **Configuration loss:** Reapply from version control or backup files
- **Complete failure:** Redeploy Deployment manifests, reapply Secrets, data is intact in S3

---

## Troubleshooting

**Pod not starting:**
```bash
kubectl describe pod -n registry -l app=registry
kubectl logs -n registry -l app=registry
```

**S3 connection errors:**
```bash
# Verify S3 credentials
aws s3 ls s3://my-registry-bucket --region us-east-1

# Check access key permissions
aws iam get-user
```

**Ingress not working:**
```bash
kubectl describe ingress -n registry registry
kubectl get events -n registry
```

---

## Next Steps

- [Configure mTLS](configure-mtls.md) with TLS passthrough
- [Configure GitHub Actions OIDC](configure-github-actions-oidc.md) for CI/CD
- [Set Up Access Control](set-up-access-control.md) for policy-based authorization
- [Storage Maintenance](run-storage-maintenance.md) for retention policies and cleanup

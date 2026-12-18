# Kubernetes end-to-end suite

`run.sh` deploys the kustomize `tls` overlay on a kind cluster and checks that
the registry reads its configuration through the Kubernetes API and reloads it
in place. The `Build` workflow
([.github/workflows/build.yaml](../../.github/workflows/build.yaml)) runs it in
the `kubernetes-e2e` job, against the image the conformance suite tests.

`kustomization.yaml` layers what kind needs over the shipped overlay: the image
under test, an in-cluster rustfs for storage (`rustfs.yaml`), test credentials,
and the extra sources the scenarios edit. `run.sh` creates the TLS Secret.

| Scenario                                   | Checks                                                                                        |
|--------------------------------------------|-----------------------------------------------------------------------------------------------|
| Deploy                                     | the registry starts, and the `configmap-selector:` source finds its snippet                   |
| Rotate the TLS Secret                      | the registry serves the new certificate                                                       |
| Rotate the credentials Secret              | the new admin password works, and the old one no longer does                                  |
| Edit a named ConfigMap source              | a new identity signs in                                                                       |
| Add a ConfigMap the selector matches       | its identity signs in                                                                         |
| Reference a Secret the Role does not grant | the reload fails with a `403` naming it, the previous configuration stays, and a fix recovers |
| Edit a ConfigMap mounted as a file         | the file watcher reloads it once the kubelet refreshes the volume                             |
| Push and pull                              | an image pushed through the OCI API pulls back unchanged                                      |
| Run the scrub CronJob                      | a Job created from it reads the configuration and completes                                   |

The registry must not restart during any of these changes.

## Running it locally

```bash
docker build -t localhost/angos:e2e .
conformance/kubernetes/run.sh
```

The script creates the kind cluster `angos-e2e` unless it exists, and runs in
the `angos-e2e` namespace, which it deletes on success and keeps on failure for
inspection. Set `KIND_CLUSTER` to use another cluster, `IMAGE` to test another
image, and `PORT` if `18443` is taken locally.

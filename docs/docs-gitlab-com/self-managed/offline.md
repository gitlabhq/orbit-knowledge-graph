---
stage: Analytics
group: Context Systems
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: Install and license GitLab Orbit on a network that cannot reach the internet.
title: Run GitLab Orbit offline
---

{{< details >}}

- Tier: [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- Offering: GitLab Self-Managed

{{< /details >}}

GitLab Orbit can run on a network with no route to the internet.
An offline installation pulls its images and charts from a registry mirror, verifies the GitLab Orbit chart signature with a local trust file, and gets GitLab Orbit access from a license file.
Without an online cloud license, GitLab Orbit does not report usage or check GitLab Credits, so the webserver does not connect to GitLab billing services.

Before you start, complete [Set up data replication](data-replication.md) and [Set up GitLab Orbit](orbit-setup.md) up to their install steps.
Save `siphon-values.yaml` and `orbit-values.yaml` from those pages, but do not run their install commands.
The steps on this page replace them.

## Mirror the images and charts

Prerequisites:

- A host that can reach your registry, `registry.gitlab.com`, `gitlab.com`, `nats-io.github.io`, `github.com` and `release-assets.githubusercontent.com` for the NATS chart, and `docker.io` for the NATS and Gateway images.
  With `splitTables.volumeMode: initCopy` in the Siphon chart, the host must also reach `gcr.io`.
- [Helm](https://helm.sh/docs/intro/install/) 3.8 or later and [skopeo](https://github.com/containers/skopeo/blob/main/install.md).
- S3-compatible object storage inside the offline network.
- A registry that serves HTTPS.
  Over HTTP, the chart that Helm downloads can differ from the one that `cosign` verified.
  If its certificate comes from a private certificate authority, add the authority's certificate to the host's trust store.
  Or pass the certificate to each tool that contacts the mirror:
  - `skopeo copy`: `--dest-cert-dir <ca_directory>`.
    The directory holds the certificate as a `.crt` file and no `.key` file, because `skopeo` reads a `.key` file as a client key.
  - `cosign verify`: `--registry-cacert <ca_certificate>`.
  - `helm upgrade --install`: `--ca-file <ca_certificate>`.

To mirror the images and charts:

1. Pull the charts.
   For the GitLab Orbit chart version, see [Helm chart](version-requirements.md#helm-chart).
   To list Siphon chart versions, run `helm search repo siphon/siphon --versions` after `helm repo add`.
   The GitLab Orbit chart does not depend on NATS, so it pins no NATS chart version.
   To list NATS chart versions, run `helm search repo nats/nats --versions` after `helm repo add`:

   ```shell
   helm pull oci://registry.gitlab.com/gitlab-org/orbit/orbit-helm-charts/orbit --version <orbit_chart_version>
   helm repo add siphon https://gitlab.com/api/v4/projects/76780115/packages/helm/stable
   helm pull siphon/siphon --version <siphon_chart_version>
   helm repo add nats https://nats-io.github.io/k8s/helm/charts/
   helm pull nats/nats --version <nats_chart_version>
   ```

1. List the images that your values use.
   Include the `--set` flags that you install with.
   For a FIPS deployment, set `global.fips.enabled: true` in `siphon-values.yaml` before you run the Siphon command, and keep it set when you install.
   The chart then appends `-fips` to the Siphon image tag, so the command lists the `-fips` image to mirror:

   ```shell
   helm template orbit orbit-<orbit_chart_version>.tgz -f orbit-values.yaml \
     | grep -E '^\s+image:\s*\S' | sed -E 's/^.*image:[[:space:]]*"?([^"]*)"?$/\1/' | sort -u
   helm template siphon siphon-<siphon_chart_version>.tgz -f siphon-values.yaml \
     | grep -E '^\s+(image|reference):\s*\S' | sed -E 's/^.*(image|reference):[[:space:]]*"?([^"]*)"?$/\2/' | sort -u
   ```

   Do the same for the [NATS Helm chart](https://github.com/nats-io/k8s/tree/main/helm/charts/nats) with your NATS values, and for any object storage chart that you deploy.
   The NATS chart images print without a registry, such as `nats:2.15.3-alpine`, and come from `docker.io`.
   Prefix them with `docker.io/library/` or `docker.io/` when you run `skopeo copy`.
   To point the NATS images at your mirror, set `global.image.registry` in the NATS values.
   With `splitTables.volumeMode: initCopy`, the command does not list every Siphon image. See [Siphon with `splitTables.volumeMode: initCopy`](#siphon-with-splittablesvolumemode-initcopy).

1. Copy each listed image to your registry.
   Replace `<mirror>` with the host and port of your registry, and `<path>` with the image path without its registry:

   ```shell
   skopeo copy --all docker://<image> docker://<mirror>/<path>
   ```

1. Copy the GitLab Orbit chart and its signature.
   The registry stores the signature under the tag `sha256-<chart_digest>`.
   Copy the chart unchanged.
   If you repackage it, for example with `helm pull` and `helm push`, the digest changes and the signature no longer verifies:

   ```shell
   CHART=gitlab-org/orbit/orbit-helm-charts/orbit
   DIGEST=$(skopeo inspect --raw docker://registry.gitlab.com/$CHART:<orbit_chart_version> | sha256sum | cut -d' ' -f1)
   skopeo copy --all --preserve-digests docker://registry.gitlab.com/$CHART:<orbit_chart_version> docker://<mirror>/$CHART:<orbit_chart_version>
   skopeo copy --all --preserve-digests docker://registry.gitlab.com/$CHART:sha256-$DIGEST docker://<mirror>/$CHART:sha256-$DIGEST
   ```

1. Copy `siphon-<siphon_chart_version>.tgz` and `nats-<nats_chart_version>.tgz` into the offline network.

1. Point each image setting in your values files at the mirror:

   | Image | Values file | Setting |
   |-------|-------------|---------|
   | GitLab Orbit | `orbit-values.yaml` | `image.repository` |
   | Dashboards, if `dashboards.enabled: true` | `orbit-values.yaml` | `dashboards.applyImage` |
   | Gateway, if `gateway.enabled: true` | `orbit-values.yaml` | `gateway.image.repository` |
   | Siphon | `siphon-values.yaml` | `image.repository` |
   | `gitlab-siphon-tables` | `siphon-values.yaml` | `splitTables.image.registry`, `splitTables.image.repository` |
   | `kubectl`, if `waitForMigrations.enabled: true` | `siphon-values.yaml` | `waitForMigrations.image.repository` |
   | `kubectl`, if `dashboards.source: image` | `siphon-values.yaml` | `dashboards.image.repository` |

   If the mirror needs credentials, set `imagePullSecrets` in `orbit-values.yaml` and `podSpec.imagePullSecrets` in `siphon-values.yaml`.

### Siphon with `splitTables.volumeMode: initCopy`

With `initCopy`, the `grep` does not list the tables image.
Its reference is `<registry>/<repository>:<tag>`, from `splitTables.image.registry`, `splitTables.image.repository`, and `splitTables.image.tag`.
An empty tag means `v<global.gitlabVersion>`, for example `v19.5.0`.

Also mirror the `crane` and `busybox` images, and set `splitTables.initCopy.fetch.image.repository` and `splitTables.initCopy.extract.image.repository`.
`crane` pulls from inside the pod, so set credentials with `splitTables.initCopy.fetch.dockerConfigSecretName`.

`crane` cannot trust a private certificate authority.
If your mirror uses one and the cluster has no image volume support, set `splitTables.volumeMode: toolbox`.
Then mirror `registry.gitlab.com/gitlab-org/build/cng/gitlab-rails-ee`, tagged `v<global.gitlabVersion>`, with `-fips` when FIPS is on, and set `splitTables.toolbox.image.repository`.

## Verify and install the charts

Prerequisites:

- [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3 or later.

To verify and install the charts:

1. On a host with internet access, run `cosign initialize`.
   Copy `~/.sigstore/root/tuf-repo-cdn.sigstore.dev/targets/trusted_root.json` into the offline network.
   The file is a snapshot.
   Copy it again when Sigstore rotates its keys.
1. Verify the chart in the mirror:

   ```shell
   cosign verify \
     --certificate-identity "https://gitlab.com/gitlab-org/orbit/orbit-helm-charts//.gitlab-ci.yml@refs/tags/v<orbit_chart_version>" \
     --certificate-oidc-issuer https://gitlab.com \
     --trusted-root trusted_root.json \
     <mirror>/gitlab-org/orbit/orbit-helm-charts/orbit:<orbit_chart_version>
   ```

   The command exits with `0` when the signature is valid.
   If the command fails, do not install the chart.

1. Install Siphon from the file:

   ```shell
   helm upgrade --install siphon ./siphon-<siphon_chart_version>.tgz --namespace siphon --values siphon-values.yaml
   ```

1. [Verify replication](data-replication.md#verify-replication).
   [Set up GitLab Orbit](orbit-setup.md) requires replication to run before you install GitLab Orbit.

1. Install GitLab Orbit from the mirror:

   ```shell
   helm upgrade --install orbit oci://<mirror>/gitlab-org/orbit/orbit-helm-charts/orbit \
     --version <orbit_chart_version> --namespace gitlab-orbit --values orbit-values.yaml
   ```

Then complete these steps in order:

1. [Add a license with the GitLab Orbit add-on](#add-a-license-with-the-gitlab-orbit-add-on).
1. [Turn on indexing for a group](orbit-setup.md#turn-on-indexing-for-a-group).
1. [Verify the installation](orbit-setup.md#verify-the-installation).

## Add a license with the GitLab Orbit add-on

Add a license file that includes the GitLab Orbit add-on.
You can't use a trial on an offline instance, because instance trials require an online cloud license.

Prerequisites:

- Administrator access.

To add the license:

- Add the license in the **Admin** area or with the [license API](https://docs.gitlab.com/api/license/#create-a-license).
  GitLab provisions the add-on when you add the license, and the GitLab Orbit page in the **Admin** area no longer shows **Get GitLab Orbit for this instance**.

If you add the license from the Rails console, see [Provision add-on purchases](https://docs.gitlab.com/administration/license_file/#provision-add-on-purchases-for-an-offline-cloud-license).

## Run the GitLab Orbit CLI offline

To use the local graph offline:

1. On a host with internet access, download `glab` and the [standalone `orbit` binary](../cli.md#install-the-standalone-binary), then copy both into the network.
1. Set the binary path and turn off telemetry:

   ```shell
   export GLAB_ORBIT_CLI_BINARY_PATH=<orbit_binary_path>
   export ORBIT_TELEMETRY_ENABLED=false
   export GLAB_CHECK_UPDATE=false
   export GLAB_SEND_TELEMETRY=false
   ```

   Replace `<orbit_binary_path>` with the path where you copied `orbit`.
   `glab` runs this binary and does not download one.

   `GLAB_SEND_TELEMETRY=false` turns off `glab` usage data only.
   `ORBIT_TELEMETRY_ENABLED=false` turns off GitLab Orbit CLI telemetry.

For the persisted setting, see [Settings, storage, and telemetry](../cli.md#settings-storage-and-telemetry).

## Hosts that GitLab Orbit can connect to

This table lists the hosts that the GitLab Orbit and Siphon charts, `cosign`, and the GitLab Orbit CLI can connect to.
It does not include hosts that GitLab connects to.

| Host | Used for | Offline |
|------|----------|---------|
| `registry.gitlab.com` | Images and the GitLab Orbit chart | Use a mirror. |
| `gitlab.com` | Siphon chart, the `orbit` binary download, and the `glab` update check | Copy the files in. Set `GLAB_CHECK_UPDATE=false`. |
| `nats-io.github.io`, `github.com`, `release-assets.githubusercontent.com` | NATS chart | Copy the file in. |
| `docker.io` | NATS chart images, the Gateway image, and `busybox` with `initCopy` | Use a mirror. |
| `gcr.io` | `crane`, with `initCopy` only | Use a mirror. |
| `tuf-repo-cdn.sigstore.dev` | `cosign verify` | Use `--trusted-root`. |
| `customers.gitlab.com`, `billing.prdsub.gitlab.net` | Credits check and usage, from the webserver | Used only with an online cloud license. |
| `snowplowprd.trx.gitlab.net` | Product analytics (`analytics.enabled`) | Off by default. |
| `events.gitlab.net` | GitLab Orbit CLI telemetry | Set `ORBIT_TELEMETRY_ENABLED=false`. |

## Troubleshooting

### Error: `403 Forbidden` on queries

Queries fail with `403 Forbidden`, and the GitLab Orbit page in the **Admin** area shows **Get GitLab Orbit for this instance**.

This issue occurs when the instance has no active GitLab Orbit add-on.

To resolve this issue, confirm that the license file has an unexpired add-on, then add the license again.

### Error: `x509: certificate signed by unknown authority`

A tool that contacts your mirror does not trust the certificate authority that signed the mirror's certificate.

To resolve this issue, add the authority's certificate to the host's trust store, or pass it to the tool as described in [Mirror the images and charts](#mirror-the-images-and-charts).

### Error: `setting trusted material: getting trusted root from TUF`

When `cosign verify` cannot reach `tuf-repo-cdn.sigstore.dev`, it prints:

```plaintext
Error: setting trusted material: getting trusted root from TUF for new bundle verification: error getting live trusted root: failed to create TUF client failed to load metadata: tuf refresh failed: Get "https://tuf-repo-cdn.sigstore.dev/<root_number>.root.json": <network_error>
```

The root number changes between `cosign` releases.

To resolve this issue, add `--trusted-root trusted_root.json` to the command.
The deprecated `--offline` flag does not prevent the connection.

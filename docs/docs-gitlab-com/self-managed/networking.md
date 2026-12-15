---
stage: Analytics
group: Context Systems
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: Configure TLS between GitLab and GitLab Orbit, trust a private certificate authority, encrypt NATS traffic, and send outbound traffic through a proxy.
title: Networking for GitLab Orbit
---

{{< details >}}

- Tier: [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- Offering: GitLab Self-Managed

{{< /details >}}

GitLab Orbit exchanges traffic with your GitLab instance and other services:

- GitLab connects to the GitLab Orbit webserver over gRPC on port 50054.
- GitLab Orbit connects to GitLab, ClickHouse, NATS, and the GitLab billing hosts.

To encrypt the gRPC connection, terminate TLS on the webserver or use a service mesh.
The webserver certificate can be self-signed or come from a private certificate authority (CA).

## TLS and network requirements

Every GitLab node that runs Rails, Sidekiq, or Workhorse must have a route to the gRPC endpoint.

gRPC requires HTTP/2.
Every proxy between GitLab and the webserver must pass HTTP/2 and the `h2` ALPN protocol.
Terminate TLS on the webserver, and forward TCP at the load balancer.
A load balancer that terminates TLS itself must support gRPC.

The webserver certificate must be valid for the host name that GitLab connects to.

- If GitLab runs in the same cluster, use the endpoint `tls://orbit-webserver.gitlab-orbit.svc.cluster.local:50054`.
- If GitLab runs outside the cluster, expose the webserver Service with a method your cluster supports,
  and keep the address on a private network.

### Load balancers on AWS

On AWS, use a Network Load Balancer with a TCP listener.
A Classic Load Balancer does not support HTTP/2.
Without the [AWS Load Balancer Controller](https://kubernetes-sigs.github.io/aws-load-balancer-controller/),
a `LoadBalancer` Service gets a Classic Load Balancer, so install the controller.

When GitLab connects to one fixed load balancer address, turn on cross-zone load balancing.
Otherwise, GitLab cannot reach a webserver pod in a different zone.

This example `orbit-values.yaml` excerpt sets the load balancer type, the scheme, and cross-zone load balancing:

```yaml
webserver:
  service:
    type: LoadBalancer
    annotations:
      service.beta.kubernetes.io/aws-load-balancer-type: external
      service.beta.kubernetes.io/aws-load-balancer-nlb-target-type: ip
      service.beta.kubernetes.io/aws-load-balancer-scheme: internal
      service.beta.kubernetes.io/aws-load-balancer-attributes: load_balancing.cross_zone.enabled=true
```

## Trust the webserver certificate in GitLab

When the webserver certificate is self-signed or comes from a private CA, add the CA certificate to the GitLab trust store.

{{< tabs >}}

{{< tab title="Linux package (Omnibus)" >}}

To trust the webserver certificate:

1. On every node that runs Rails, copy the CA certificate to `/etc/gitlab/trusted-certs/` as a `.crt` file.
1. Reconfigure GitLab:

   ```shell
   sudo gitlab-ctl reconfigure
   ```

For more information, see
[Install custom public certificates](https://docs.gitlab.com/omnibus/settings/ssl/#install-custom-public-certificates).

{{< /tab >}}

{{< tab title="Helm chart (Kubernetes)" >}}

To trust the webserver certificate:

1. Store the CA certificate in a Secret in the GitLab namespace:

   ```shell
   kubectl -n <gitlab_namespace> create secret generic orbit-ca --from-file=orbit-ca.crt=<ca_file>
   ```

   Replace the following values:

   - `<gitlab_namespace>`: The namespace of the GitLab release.
   - `<ca_file>`: The PEM file of the CA certificate.

1. Reference the Secret in the GitLab chart values:

   ```yaml
   global:
     certificates:
       customCAs:
         - secret: orbit-ca
   ```

For more information, see
[Custom Certificate Authorities](https://docs.gitlab.com/charts/charts/globals/#custom-certificate-authorities).

{{< /tab >}}

{{< /tabs >}}

## Use a plaintext connection

Use a plaintext connection when a service mesh, such as Istio, encrypts the traffic between GitLab and GitLab Orbit.
The webserver then does not require a certificate.

Prerequisites:

- A service mesh or a network that encrypts the traffic between GitLab and GitLab Orbit.
- An endpoint host name that resolves only to loopback or private addresses:
  `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, or `fc00::/7`.

To use a plaintext connection:

1. In `orbit-values.yaml`, set `tls.enabled` to `false`.
   This value is the default.
1. In the GitLab configuration, set the gRPC endpoint without a scheme.
   For example, `orbit-webserver.gitlab-orbit.svc.cluster.local:50054`.

If the host name resolves to any other address, GitLab does not send its authorization token,
and every request to GitLab Orbit fails authentication.

## Connect to GitLab over an internal address

Connect GitLab Orbit to an internal GitLab address to keep its traffic off the public internet.
The internal address can be a host name such as `gitlab.internal`, a ClusterIP Service, or an internal load balancer.

To connect to GitLab over an internal address:

- In `orbit-values.yaml`, keep `gitlab.baseUrl` on the host name in the GitLab certificate,
  and set `gitlab.resolveHost` to the internal address:

  ```yaml
  gitlab:
    baseUrl: https://gitlab.example.com
    resolveHost: gitlab.internal
  ```

## Trust a private CA in GitLab Orbit

Trust a private CA when GitLab, ClickHouse, NATS, or an outbound proxy serves a certificate that the CA issued.

To trust a private CA:

1. Store the CA certificate in a Secret in the GitLab Orbit namespace:

   ```shell
   kubectl -n gitlab-orbit create secret generic corp-root-ca --from-file=ca.crt=<ca_file>
   ```

   Replace `<ca_file>` with the CA certificate in PEM format.

1. In `orbit-values.yaml`, add the Secret to `trust.extraCAs`:

   ```yaml
   trust:
     extraCAs:
       - name: corp-root
         secret: corp-root-ca
         key: ca.crt
   ```

1. Run `helm upgrade` with the new values.

After you rotate a CA certificate, restart the GitLab Orbit pods.

## Connect to NATS over TLS

Connect to NATS over TLS when the NATS server serves TLS.

To connect to NATS over TLS:

1. If the NATS server certificate comes from a private CA, add the CA to `trust.extraCAs`.
1. In `orbit-values.yaml`, turn on `nats.tls`:

   ```yaml
   nats:
     url: tls://nats.nats.svc.cluster.local:4222
     tls:
       enabled: true
   ```

1. Optional. For mutual TLS (mTLS), set `nats.tls.existingSecret` to a Secret with `tls.crt` and `tls.key`.
1. Run `helm upgrade` with the new values.

For Siphon, set the certificate paths under `queueing.tls_config` in `siphon-values.yaml`.

## Billing connections

The GitLab Orbit webserver connects to these hosts over HTTPS on port 443:

| Destination                 | Purpose             |
|-----------------------------|---------------------|
| `customers.gitlab.com`      | Subscription checks |
| `billing.prdsub.gitlab.net` | Usage reporting     |

Allow these connections in your firewall, or [send them through a proxy](#send-outbound-traffic-through-a-proxy).
If the webserver cannot reach `customers.gitlab.com`, queries fail with the error `Unable to verify GitLab credits`.

For more information about billing, see [Billing requirements](orbit-setup.md#billing-requirements).

## Send outbound traffic through a proxy

Send outbound traffic through an HTTP proxy when your network blocks direct connections from GitLab Orbit
to GitLab or the billing hosts.

Prerequisites:

- GitLab Orbit Helm chart 9.1.0 or later.
- A direct route from GitLab Orbit to ClickHouse and NATS.
  GitLab Orbit does not send ClickHouse or NATS traffic through the proxy.

To send outbound traffic through a proxy:

1. In `orbit-values.yaml`, set the proxy variables in `extraEnv`:

   ```yaml
   extraEnv:
     - name: HTTPS_PROXY
       value: http://proxy.example.com:3128
     - name: NO_PROXY
       value: .svc,.cluster.local,gitlab.internal.example.com
   ```

   - `HTTPS_PROXY`: The proxy for `https://` connections.
   - `NO_PROXY`: The hosts that GitLab Orbit connects to without the proxy, separated by commas.
     Keep `.svc` and `.cluster.local`, and add the GitLab host if GitLab Orbit reaches GitLab directly.
     If you set `gitlab.resolveHost`, add the host of `gitlab.baseUrl`.

   If `gitlab.baseUrl` uses `http://` and GitLab Orbit reaches GitLab through the proxy, also set `HTTP_PROXY`
   to the proxy URL.

   <!-- TW-Q1: Is a short Service name in NO_PROXY needed only when a URL in the values uses one (such as an http:// gitlab.baseUrl on gitlab-webservice-default), or in other cases too? -->

1. Optional. If the proxy URL contains credentials, store the URL in a Secret in the `gitlab-orbit` namespace
   before you run `helm upgrade`, and set the variable with `valueFrom.secretKeyRef` instead of `value`:

   ```yaml
   extraEnv:
     - name: HTTPS_PROXY
       valueFrom:
         secretKeyRef:
           name: orbit-proxy
           key: url
   ```

1. If the proxy inspects TLS traffic, [add the proxy CA certificate to `trust.extraCAs`](#trust-a-private-ca-in-gitlab-orbit).
1. Run `helm upgrade` with the new values.
1. Run the query from [Verify the installation](orbit-setup.md#verify-the-installation).

## Related topics

- [Internal listener TLS](https://gitlab.com/gitlab-org/orbit/orbit-helm-charts#internal-listener-tls)
- [Troubleshooting GitLab Orbit on GitLab Self-Managed](troubleshooting.md)

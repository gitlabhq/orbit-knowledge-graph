---
stage: Analytics
group: Analytics Instrumentation
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: Collect GitLab Orbit usage events on your cluster and report them through Service Ping.
title: Set up Service Ping for GitLab Orbit
---

{{< details >}}

- Tier: [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- Offering: GitLab Self-Managed

{{< /details >}}

GitLab Orbit reports its usage through [Service Ping](https://docs.gitlab.com/administration/settings/usage_statistics/).
On GitLab Self-Managed, two components next to GitLab Orbit do this:

- The Data Insights Platform (DIP) receives the usage events from GitLab Orbit and stores them in ClickHouse.
- The Service Ping exporter counts them once a week and sends the counts to `version.gitlab.com`.

Raw events are never sent to GitLab. They stay in the ClickHouse database that DIP writes to.
The exporter follows the Service Ping settings of your GitLab instance, so nothing is sent while Service Ping is turned off.
The Service Ping settings control only what the exporter sends.
GitLab Orbit still sends its usage events to DIP, and ClickHouse stores them, until you [stop local collection](#point-gitlab-orbit-at-the-data-insights-platform).

Prerequisites:

- GitLab 19.6 or later.
  On GitLab 19.6.0 to 19.6.2, also turn on {{< ui text="AdminSettings|Enable Registration Features" >}} under {{< ui text="Admin" >}} > {{< ui text="Settings" >}} > {{< ui text="Metrics and profiling" >}} > {{< ui text="Usage statistics" >}}.
  Without it, the exporter sends no GitLab Orbit metrics.
  GitLab 19.6.3 and later do not need it.
- GitLab Orbit 1.3.0 or later, with Helm chart 7.1.0 or later.
- GitLab 19.6 or later.
  The exporter reads the Service Ping settings through an API that earlier versions do not have.
  On GitLab 19.6.0 to 19.6.2, also turn on **Enable Registration Features** under **Admin** > **Settings** > **Metrics and profiling** > **Usage statistics**. Without it, the exporter sends no GitLab Orbit metrics. GitLab 19.6.3 and later do not need it.
- The NATS server and the ClickHouse server that GitLab Orbit uses.
- A ClickHouse account that can create databases and users, for the DIP migrations.
- Outbound HTTPS from the exporter pod to `version.gitlab.com`.
- Outbound access from the DIP pod to `iglucentral.com` and `gitlab-org.gitlab.io`, to resolve event schemas.
  The DIP chart reaches `gitlab-org.gitlab.io` over HTTPS and, by default, `iglucentral.com` over HTTP on port 80.
  To use HTTPS for both, set the Iglu Central entry in `single.pipeline.iglu.repositories` to `https://iglucentral.com`, or point it at an internal Iglu mirror.
  The override replaces the whole list, so list the `Iglu GitLab` entry (`https://gitlab-org.gitlab.io/iglu`, vendor prefix `com.gitlab`) again.

Set up Service Ping for GitLab Orbit in this order:

```mermaid
flowchart LR
    accTitle: GitLab Orbit usage data flow
    accDescr: GitLab Orbit sends events to the Data Insights Platform, which stores them in ClickHouse, and every week the Service Ping exporter counts them and sends the counts to version.gitlab.com only if the Service Ping settings it reads from GitLab allow it.

    subgraph Yours["Your infrastructure"]
        Orbit[GitLab Orbit webserver, indexer, and dispatcher]
        DIP[Data Insights Platform]
        CH[(ClickHouse)]
        Exporter[Service Ping exporter]
        Rails[GitLab, through Workhorse]
        Check{Do the Service Ping settings allow sending?}
        Nothing[Nothing is sent]
    end

DIP and the exporter can run in any namespace.
This page uses `dip` as the namespace and every command below assumes it.
To use another namespace, replace `dip` in the commands and in the collector URL in [Point GitLab Orbit at the Data Insights Platform](#point-gitlab-orbit-at-the-data-insights-platform).
Both components read three Secrets from that namespace:

1. `gitlab-service-ping-key`: the Service Ping key of your GitLab instance.
   The exporter uses it to read the Service Ping settings of your instance.
1. `dip-clickhouse-dsn`: the ClickHouse connection for DIP, as a user that can create databases and users.
   The DIP migrations run with it.
   The DIP pod also connects with it, so keep this Secret in place.
   To keep the pod on a user that cannot create databases and users, give the migrations their own user with `migrate.adminUser` and `migrate.adminSecret`, as described in the [DIP chart README](https://gitlab.com/gitlab-org/analytics-section/platform-insights/data-insights-platform-helm-charts#clickhouse-user-for-the-migrations).
   Either way, limit who can read Secrets in the `dip` namespace, for example with Kubernetes RBAC.
1. `dip-serviceping-exporter`: a new password for the exporter's ClickHouse user.
   The DIP migrations create the user with it, and the exporter connects with it.

To create the Secrets:

1. Create the namespace:

   ```shell
   kubectl create namespace dip
   ```

1. Copy the Service Ping key from GitLab:

   {{< tabs >}}

The payload contains no queries, results, code, or names of users, projects, or groups.

For the full list of metrics that exporter chart 0.1.0 sends, see the [GitLab Orbit metric definitions](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/tree/1914e3fddaf3572b2e770bfdb15a5c81243557df/config/metrics).
The 7-day metrics are in the `counts_7d` folder and the 28-day metrics are in the `counts_28d` folder.
Every GitLab Orbit metric is optional data.
If **Include optional data in Service Ping** is off, the exporter sends nothing.

   {{< /tab >}}

   {{< tab title="Helm chart (Kubernetes)" >}}

   The GitLab chart keeps the key in the Secret `<release>-gitlab-service-ping-secret` in the GitLab namespace, under the entry `secret` by default:

When `analytics.local_collector.enabled` is `true`, GitLab Orbit sends every event to the DIP instance installed next to it.
Turning off [Snowplow analytics](#send-snowplow-analytics-events-to-gitlab) with `analytics.consent` or `analytics.enabled` does not stop local collection, because those keys control only Snowplow analytics.
To stop local collection, set `analytics.local_collector.enabled` to `false`, as described in [Stop sending events to DIP](#stop-sending-events-to-dip).
Only the weekly aggregated payload leaves your cluster through Service Ping.

   {{< /tab >}}

| Table | Contents | Minimum retention |
|-------|----------|-----------|
| `snowplow.enriched_events` | Every event DIP receives | 7 days |
| `snowplow.bad_events` | Events DIP rejects | 7 days |
| `serviceping.events` | A copy of every event, with all its context fields, that the exporter counts from | 63 days |
| `serviceping.pings` | Each weekly payload and whether GitLab received it | 63 days |

ClickHouse deletes expired rows only when every row in a storage part has expired, so rows can stay longer than these periods.

DIP also keeps every event in NATS for 24 hours.

   ```shell
   kubectl -n dip create secret generic dip-clickhouse-dsn \
     --from-literal=CLICKHOUSE_DSN='clickhouse://<dip_user>:<dip_password>@<clickhouse_host>:9000'
   kubectl -n dip create secret generic dip-serviceping-exporter \
     --from-literal=password='<exporter_password>'
   kubectl -n dip create secret generic gitlab-service-ping-key \
     --from-literal=secret='<service_ping_key>'
   ```

   Replace the following values:

   - `<clickhouse_host>`: The host name of your ClickHouse server.
   - `<dip_user>` and `<dip_password>`: The ClickHouse user that DIP runs as, and its password. The DIP migrations create the databases, so this user needs the grants listed in the [DIP chart README](https://gitlab.com/gitlab-org/analytics-section/platform-insights/data-insights-platform-helm-charts#clickhouse-user-for-the-migrations).
   - `<exporter_password>`: A new password. The DIP migrations create the `serviceping_exporter` user with it.
   - `<service_ping_key>`: The Service Ping key of your GitLab instance.

## Install the Data Insights Platform

The DIP chart ships a values file for an install next to GitLab Orbit.

To install DIP:

| Setting | When off |
|---------|----------|
| **Enable Service Ping** | New weeks are never sent. If {{< ui text="AdminSettings\|Enable Service Ping Generation" >}} and **Include optional data in Service Ping** are on, the exporter still builds the payload for each new week and stores it in your cluster. A week that was waiting to be sent before you turned the setting off is sent if you turn it back on in the 35 days after that week ends. |
| {{< ui text="AdminSettings\|Enable Service Ping Generation" >}} | You can turn off this setting only while **Enable Service Ping** is off. The exporter builds no payload for new weeks, and those weeks are never sent. A week whose payload was built before you turned off the setting is still sent while GitLab reports **Enable Service Ping** as on. |
| **Include optional data in Service Ping** | The exporter sends no optional metrics. A week that waits as `pending` for this reason is sent if you turn the setting on in the 35 days after that week ends. |

If your license requires Service Ping, GitLab reports **Enable Service Ping** as on, whatever the setting says.
Offline cloud licenses are an exception: GitLab reports the setting as it is.
To stop GitLab Orbit from sending on such a license, turn off **Include optional data in Service Ping**.

1. Install the chart with that values file and your NATS address:

   ```shell
   helm upgrade --install dip data-insights-platform \
     --repo https://gitlab.com/api/v4/projects/70800837/packages/helm/stable \
     --version 2.10.1 \
     --namespace dip \
     --values data-insights-platform/values-orbit.yaml \
     --set single.pipeline.nats.addr=nats://nats.nats.svc.cluster.local:4222
   ```

   The install runs the ClickHouse migrations first.
   They create the `snowplow` and `serviceping` databases, the `serviceping_exporter` user, and the `serviceping.events` table the exporter reads, with the view that fills it.

1. Confirm that the `platform-single-0` pod is `Running`:

   ```shell
   kubectl -n dip get pods -l app=platform-single
   ```

Adjust the values for your environment.
Put your changes in your own `dip-values.yaml` and add `--values dip-values.yaml` after `values-orbit.yaml`, so that a new download of the chart does not overwrite them:

- If NATS requires TLS client certificates, mount them with `natsClientCertsSecretName` and set `single.pipeline.nats.caCertPath`, `clientCertPath`, and `clientKeyPath`.
  DIP mounts the Secret at `/etc/ssl/certs/custom`, so the paths are, for example, `/etc/ssl/certs/custom/ca.crt`, `tls.crt`, and `tls.key`.
- A NATS server that requires a username and password is not supported. See [issue 225](https://gitlab.com/gitlab-org/analytics-section/platform-insights/core/-/work_items/225).
- For ClickHouse over TLS, such as ClickHouse Cloud, use the secure native port, 9440 by default, and add `?secure=true` to the DSN in the `dip-clickhouse-dsn` Secret, for example `clickhouse://<dip_user>:<dip_password>@<clickhouse_host>:9440?secure=true`.
- On a replicated ClickHouse cluster, set `single.pipeline.clickhouse.selfManaged: true`.
  The DIP migrations then create the databases, tables, and users `ON CLUSTER '{cluster}'` with replicated table engines.
  Every ClickHouse server needs ClickHouse Keeper and the `{cluster}`, `{shard}`, and `{replica}` macros.
  Set it before the first install. If DIP already created its tables on a single node, the migrations stop and name the tables to drop first.

For every value, see the [DIP chart README](https://gitlab.com/gitlab-org/analytics-section/platform-insights/data-insights-platform-helm-charts#rendering-the-pipeline-config-from-values).

## Install the Service Ping exporter

The exporter is a weekly CronJob.
It starts in `dry-run` mode, which builds each payload and logs it without sending anything.

To install the exporter:

1. Save the following as `exporter-values.yaml`:

   ```yaml
   gitlab:
     url: <gitlab_url>
     keySecret:
       name: gitlab-service-ping-key
   clickhouse:
     host: <clickhouse_host>
     passwordSecret:
       secretName: dip-serviceping-exporter
   component:
     version: "<orbit_version>"
   command: dry-run
   ```

   Replace the following values:

   - `<gitlab_url>`: A GitLab address that goes through Workhorse: the public URL of your GitLab instance, or, when the exporter runs in the GitLab cluster, the `webservice` Service's Workhorse port, for example `http://<release>-webservice-default.<gitlab_namespace>.svc:8181`.
     The exporter chart has no setting for a custom CA, host aliases, or a proxy. The exporter pod must resolve this address and trust its certificate with its default settings.
     With the `http://` address inside the cluster, every run logs a warning that the token is sent unencrypted. This is expected.
   - `<clickhouse_host>`: The host name of your ClickHouse server.
   - `<orbit_version>`: The GitLab Orbit version you run, 1.3.0 or later. Use the same value you set as `image.tag` in [Point GitLab Orbit at the Data Insights Platform](#point-gitlab-orbit-at-the-data-insights-platform). To see the version that runs today:

     ```shell
     kubectl -n gitlab-orbit get deployment orbit-webserver -o jsonpath='{.spec.template.spec.containers[0].image}'
     ```

     The output ends with the image tag. Use only the tag.
     If the running version is earlier than 1.3.0, use the version you plan to upgrade to.

1. Install the chart:

   ```shell
   helm upgrade --install serviceping-exporter \
     oci://registry.gitlab.com/gitlab-org/analytics-section/analytics-instrumentation/serviceping-exporter/charts/serviceping-exporter \
     --version 0.1.0 --namespace dip --values exporter-values.yaml
   ```

Keep `command: dry-run` until [Verify the setup](#verify-the-setup) shows a payload for a closed week with your events.
Then set `command: run` and upgrade the release.
From then on the CronJob posts every Monday at 03:00 UTC.

For ClickHouse over TLS, store a full DSN for the `serviceping_exporter` user under the key `CLICKHOUSE_DSN` in a Secret, for example `clickhouse://serviceping_exporter:<exporter_password>@<clickhouse_host>:9440?secure=true`. Then set `clickhouse.existingSecret` to its name instead of `clickhouse.host` and `clickhouse.passwordSecret`.
The exporter cannot trust a private CA for ClickHouse either, so the ClickHouse certificate must be signed by a public CA.
For every value, see the [exporter chart](https://gitlab.com/gitlab-org/analytics-section/analytics-instrumentation/serviceping-exporter/-/tree/main/charts/serviceping-exporter).

## Point GitLab Orbit at the Data Insights Platform

GitLab Orbit sends its usage events to DIP when `analytics.local_collector.enabled` is `true`.

To point GitLab Orbit at DIP:

1. Add the values to `orbit-values.yaml`:

   ```yaml
   image:
     tag: "<orbit_version>"

   analytics:
     local_collector:
       enabled: true
       url: http://platform-single.dip.svc:8082
   ```

   Replace `<orbit_version>` with GitLab Orbit 1.3.0 or later.
   The chart fails to render with an older version.

1. Run the `helm upgrade` command from [Install GitLab Orbit](orbit-setup.md#install-gitlab-orbit).

The webserver, indexer, and dispatcher pods restart, and GitLab Orbit sends every usage event to DIP from then on.
To stop local collection, set `enabled: false` and upgrade again.
The URL can stay.

GitLab Orbit sends events to DIP over HTTP inside the cluster.
To limit which pods can reach DIP, add a NetworkPolicy that allows only the GitLab Orbit namespace on port 8082.

## Verify the setup

To verify the setup:

1. Run a query in GitLab Orbit, for example the one from [Verify the installation](orbit-setup.md#verify-the-installation).

1. Count the events DIP stored, with your ClickHouse client:

   ```sql
   SELECT count() FROM serviceping.events WHERE app_id = 'gkg-server'
   ```

   The count is greater than zero about a minute after the query.

1. Run the exporter once and read its log:

   ```shell
   kubectl -n dip create job --from=cronjob/serviceping-exporter serviceping-exporter-check
   kubectl -n dip logs -f job/serviceping-exporter-check
   ```

   In `dry-run` mode the log shows the JSON payload for each closed weekly window, followed by `dry run complete`.
   A window closes on Monday at 00:00 UTC, so the first payload appears after the first Monday that follows your first event.
   Until then, the log shows `nothing to send`.
   If **Include optional data in Service Ping** is off in GitLab, the log shows `nothing to send, the Service Ping settings allow no metrics`, because every GitLab Orbit metric is optional.
   On GitLab 19.6.0 to 19.6.2, the log shows the same line while **Enable Registration Features** is off.
   If Service Ping itself is off, `dry-run` still prints the payloads, except on GitLab 19.6.0 to 19.6.2.
   `run` sends nothing and keeps each new window as `held`.
   The exporter never sends a held window, even after you turn Service Ping back on, so make sure Service Ping is on before you set `command: run`.
   To change the Service Ping settings, see [Usage statistics](https://docs.gitlab.com/administration/settings/usage_statistics/).

## Upgrade

Upgrade the DIP and exporter releases with the `helm upgrade` commands above, with the new chart versions in `--version`, and GitLab Orbit as in [Upgrade GitLab Orbit](orbit-setup.md#upgrade-gitlab-orbit).
Download the new DIP chart again to get its `values-orbit.yaml`.
When you upgrade GitLab Orbit, set the new version as `image.tag` in `orbit-values.yaml`, because a pinned tag is not changed by a chart upgrade.
Then set `component.version` in `exporter-values.yaml` to the same version and upgrade the exporter release.
The DIP migrations run again on every upgrade.

## Remove Service Ping for GitLab Orbit

To remove Service Ping for GitLab Orbit:

1. Set `analytics.local_collector.enabled` to `false` in `orbit-values.yaml` and upgrade GitLab Orbit.
1. Uninstall the exporter and DIP:

   ```shell
   helm uninstall serviceping-exporter --namespace dip
   helm uninstall dip --namespace dip
   ```

1. Delete the namespace, which removes the Secrets and the migration Job and ConfigMap that Helm leaves behind:

   ```shell
   kubectl delete namespace dip
   ```

The `snowplow` and `serviceping` databases, the `serviceping_exporter` user, and the `serviceping_reader` role stay in ClickHouse.
If you no longer need them, drop them with your ClickHouse client.
The `RAW_EVENTS_*` and `ENRICHED_EVENTS_*` streams that DIP created also stay on the NATS server. If you no longer need them, delete them with the NATS CLI.

## Troubleshooting

### The exporter log shows `403 Forbidden` from GitLab

DIP makes these connections to resolve event schemas:

| Destination | Port | Purpose |
|-------------|------|---------|
| `iglucentral.com` | 80 | Resolves the Snowplow schemas. The DIP chart's default address for Iglu Central uses HTTP. |
| `gitlab-org.gitlab.io` | 443 | Resolves the GitLab Orbit event schemas. |

To avoid the HTTP connection, change the Iglu repositories in the DIP values, as described in the prerequisites of [Set up Service Ping for GitLab Orbit](service-ping.md).

GitLab answers the Service Ping settings request only through Workhorse.
Set `gitlab.url` in `exporter-values.yaml` to an address that goes through Workhorse, not to the Rails port.

The exporter authenticates to GitLab with a JWT signed with the Service Ping secret.
GitLab accepts each token for five minutes.
The token lets the holder read your instance's IDs, host name, GitLab version, and Service Ping settings, and nothing else.
The Service Ping secret itself is never sent.
Inside the GitLab cluster, the exporter can reach Workhorse over HTTP on port 8181.
The token then travels unencrypted inside the cluster, and every run logs a warning.
To keep the token off the network unencrypted, set `gitlab.url` to the HTTPS address of your GitLab instance.
To limit which pods can reach port 8181, turn on the `webservice` NetworkPolicy in the GitLab chart (`gitlab.webservice.networkpolicy`) with Ingress rules.
Add the exporter's namespace to those rules, next to the sources that GitLab already needs.
For more information, see [Configuring the networkpolicy](https://docs.gitlab.com/charts/charts/gitlab/webservice/#configuring-the-networkpolicy).
If the `webservice` NetworkPolicy is on and the exporter's namespace is not allowed, the request times out.

If the GitLab chart's `webservice` NetworkPolicy is on, allow the exporter's namespace on port 8181.

### `serviceping.events` stays empty

1. Check that `analytics.local_collector.enabled` is `true` and that the URL matches the DIP Service:

   ```shell
   kubectl -n dip get service platform-single
   ```

1. Check the DIP pod log for errors:

   ```shell
   kubectl -n dip logs platform-single-0
   ```

Then run the `helm upgrade` command from [Install GitLab Orbit](orbit-setup.md#install-gitlab-orbit) to apply the change.

To remove DIP, see [Remove Service Ping for GitLab Orbit](service-ping.md#remove-service-ping-for-gitlab-orbit).

   ```sql
   SELECT count() FROM snowplow.bad_events
   ```

To stop what GitLab Orbit sends to GitLab, use the Service Ping settings in [Control what GitLab Orbit sends](#control-what-gitlab-orbit-sends).

## Send Snowplow analytics events to GitLab

GitLab Orbit can also send each event directly to the GitLab Snowplow collector.
Snowplow analytics is separate from Service Ping and off by default.
When it is on, GitLab Orbit sends every event individually, with its context fields, not aggregated.
The Service Ping settings in [Control what GitLab Orbit sends](#control-what-gitlab-orbit-sends) do not apply to these events.

Each event contains these fields:

- For every event: your GitLab instance's IDs and host name.
- For a query:
  - The ID of the organization, and the ID of the top-level group that the user's GitLab Orbit usage belongs to.
  - A user ID and the IDs of the groups the user can query.
    The user ID is a hash of your instance's UUID and the user's ID in GitLab.
  - Details of the caller: the client name and version from the User-Agent, the coding agent, the session ID, the user type, the token type, and whether the user is a GitLab team member.
  - Details of the query: the entity types, relationship types, filter fields, and columns that the query uses.
    They also include how long the query took and how many rows it returned.
- For an indexing run: the ID of the indexed group or project, and the ID of its top-level group.
  The event also counts the rows and bytes processed.
  For code indexing, it also contains the ID of the project's group, the branch name, the commit SHA, and the number of files processed.
- Every day: the size of the graph and the number of rows for each entity type.
  The event also counts the indexed projects and the top-level groups with GitLab Orbit turned on.
  A separate event for each top-level group contains the group's ID and the same figures for that group.

For the full list of fields, see the [GitLab Orbit event schemas](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/tree/main/config/schemas/iglu).

The events contain no filter values, query results, file contents, or usernames.
Code indexing events contain the branch name and commit SHA as they are in the repository, so a branch name that includes a username or an unreleased feature name is sent as it is.

To choose whether and when GitLab Orbit sends Snowplow analytics events to GitLab, set `analytics.consent` in `orbit-values.yaml` to one of these values:

- `never` (default): GitLab Orbit sends no Snowplow analytics events. Local collection to DIP is not affected.
- `always`: GitLab Orbit sends every event.
- `follow_gitlab`: GitLab Orbit sends events only while {{< ui text="AdminSettings|Enable event tracking" >}} is on in your GitLab instance.
  For more information, see [Event data](https://docs.gitlab.com/administration/settings/event_data/).

`analytics.consent` needs Helm chart 8.1.0 or later.
On earlier charts, set `analytics.enabled: true` instead.
`analytics.enabled` is deprecated from chart 8.1.0, and the chart fails to render if you set both keys.

Then run the `helm upgrade` command from [Install GitLab Orbit](orbit-setup.md#install-gitlab-orbit) to apply the change.

## GitLab Orbit CLI telemetry

The GitLab Orbit CLI sends its own usage events.
To turn them off, see [Settings, storage, and telemetry](../cli.md#settings-storage-and-telemetry).

## Related topics

- [Set up GitLab Orbit](orbit-setup.md)
- [Networking for GitLab Orbit](networking.md)
- [Service Ping](https://docs.gitlab.com/administration/settings/usage_statistics/)

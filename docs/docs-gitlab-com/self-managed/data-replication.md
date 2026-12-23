---
stage: Analytics
group: Context Systems
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: Configure PostgreSQL logical replication and install Siphon so GitLab data reaches ClickHouse.
title: Set up data replication
---

{{< details >}}

- Tier: [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- Offering: GitLab Self-Managed

{{< /details >}}

GitLab Orbit reads GitLab data from a copy of the GitLab database in ClickHouse, not from the GitLab database itself.
[Siphon](https://gitlab.com/gitlab-org/analytics-section/siphon) keeps that copy up to date.

Siphon runs as three deployments on Kubernetes:

| Deployment | Role |
|------------|------|
| Producer | Reads the PostgreSQL write-ahead log and publishes each changed row to NATS. |
| Consumer | Reads NATS and writes the rows into ClickHouse. |
| Reconciler | Recomputes derived columns, such as the namespace traversal path, on a schedule, and republishes the affected rows through NATS. |

Prerequisites:

- The prerequisites in [Get started with GitLab Orbit on GitLab Self-Managed](getting-started.md).
- Superuser access to the GitLab PostgreSQL server.
- Helm 3 and `kubectl` access to the cluster.

Use the latest [Siphon release](https://gitlab.com/gitlab-org/analytics-section/siphon/-/releases) and the latest [Siphon Helm chart](https://gitlab.com/gitlab-org/analytics-section/platform-insights/siphon-helm-charts/-/releases).

Set up replication in this order:

1. Turn on logical replication in PostgreSQL.
1. Create the Siphon PostgreSQL users.
1. Create the publication and grants.
1. Create the Siphon ClickHouse user.
1. Make the passwords available to Siphon.
1. Install Siphon.

## Turn on logical replication in PostgreSQL

The Siphon producer stops at startup unless `wal_level` is `logical`.
Changes to `wal_level`, `max_replication_slots`, and `max_wal_senders` all require a full PostgreSQL restart, not a reload, and `gitlab-ctl reconfigure` does not restart PostgreSQL.

To turn on logical replication:

{{< tabs >}}

{{< tab title="Linux package (Omnibus)" >}}

1. Edit `/etc/gitlab/gitlab.rb`:

   ```ruby
   postgresql['wal_level'] = 'logical'
   postgresql['max_replication_slots'] = 10
   postgresql['max_wal_senders'] = 10

   postgresql['listen_address'] = '<private_ip>'
   postgresql['md5_auth_cidr_addresses'] = ['<cluster_cidr>']

   # Keep GitLab and the container registry on the local socket. Without these lines,
   # setting listen_address also repoints them at that address, and they lose their
   # database connection.
   gitlab_rails['db_host'] = '/var/opt/gitlab/postgresql'
   registry['database']['host'] = '/var/opt/gitlab/postgresql'
   ```

   Replace the following values:

   - `<private_ip>`: The private IP address of the PostgreSQL server that the cluster reaches.
     Do not use `0.0.0.0`, because PostgreSQL then listens on every interface, public interfaces included.
   - `<cluster_cidr>`: The address range that Siphon connects from, such as the node or pod CIDR of the cluster.

   For more information, see [Configure packaged PostgreSQL server to listen on TCP/IP](https://docs.gitlab.com/omnibus/settings/database/#configure-packaged-postgresql-server-to-listen-on-tcpip).

1. Save the file and reconfigure GitLab:

   ```shell
   sudo gitlab-ctl reconfigure
   ```

1. Restart PostgreSQL:

   ```shell
   sudo gitlab-ctl restart postgresql
   ```

1. In your firewall or security group, allow only the cluster address range to reach port 5432.

1. Confirm the settings:

   ```shell
   sudo gitlab-psql -c "SELECT name, setting, pending_restart FROM pg_settings WHERE name IN ('wal_level','max_wal_senders','max_replication_slots')"
   ```

   `wal_level` returns `logical`, the other two match `gitlab.rb`, and no row reports `pending_restart = t`.
   A partially applied combination leaves PostgreSQL unable to start at its next restart.
   To recover, correct `/etc/gitlab/gitlab.rb`, reconfigure, and confirm the service is running.

{{< /tab >}}

{{< tab title="Helm chart (Kubernetes)" >}}

The GitLab Helm chart does not manage a production PostgreSQL, so apply these settings on your own server or managed database.

1. Set the following parameters:

   | Parameter | Value |
   |-----------|-------|
   | `wal_level` | `logical` |
   | `max_replication_slots` | `10` or more |
   | `max_wal_senders` | `10` or more |

   On a managed database, set them through the parameter group of the provider rather than in `postgresql.conf`.
   Some providers expose `wal_level` under a different name, such as a logical replication flag.

1. Restart the server.

1. Expose PostgreSQL on a private network interface only, and allow only the cluster address range to reach port 5432.

1. Confirm the settings:

   ```shell
   psql -h <postgresql_host> -U <admin_user> -d gitlabhq_production \
     -c "SELECT name, setting, pending_restart FROM pg_settings WHERE name IN ('wal_level','max_wal_senders','max_replication_slots')"
   ```

   Replace the following values:

   - `<postgresql_host>`: The PostgreSQL host name.
   - `<admin_user>`: A PostgreSQL administrator user.

   `wal_level` returns `logical`, the other two match the values you set, and no row reports `pending_restart = t`.

{{< /tab >}}

{{< /tabs >}}

## Create the Siphon PostgreSQL users

Siphon uses three roles.
Create them as a superuser.
A role can grant `REPLICATION` only if it already has the `REPLICATION` attribute, and the GitLab application role does not have it.

Connect to `gitlabhq_production` as a superuser and run:

```sql
CREATE USER siphon WITH PASSWORD '<your_password>'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
CREATE USER siphon_replicator WITH REPLICATION LOGIN PASSWORD '<your_password>'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
CREATE USER siphon_snapshot WITH PASSWORD '<your_password>'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
```

The three roles can use the same password.
Siphon connects as `siphon_replicator`, and the Rake task in the next step grants read access to all three roles.

## Create the publication and grants

GitLab includes a Rake task that prepares PostgreSQL for Siphon.
The task is idempotent and creates:

- The publication.
- The helper function Siphon calls to add tables to the publication.
- Read access to every GitLab schema.

To run the Rake task:

{{< tabs >}}

{{< tab title="Linux package (Omnibus)" >}}

1. Confirm that the task exists:

   ```shell
   sudo gitlab-rake -T | grep gitlab:siphon:setup
   ```

1. Run the task:

   ```shell
   sudo gitlab-rake gitlab:siphon:setup
   ```

{{< /tab >}}

{{< tab title="Helm chart (Kubernetes)" >}}

1. Find the toolbox deployment:

   ```shell
   kubectl -n <gitlab_namespace> get deploy -l app=toolbox
   ```

1. Confirm that the task exists:

   ```shell
   kubectl -n <gitlab_namespace> exec -it deploy/<release>-toolbox -- gitlab-rake -T | grep gitlab:siphon:setup
   ```

1. Run the task:

   ```shell
   kubectl -n <gitlab_namespace> exec -it deploy/<release>-toolbox -- gitlab-rake gitlab:siphon:setup
   ```

Replace the following values:

- `<gitlab_namespace>`: The namespace of the GitLab release.
- `<release>`: The name of the GitLab Helm release.

{{< /tab >}}

{{< /tabs >}}

The task creates a publication named `siphon_publication_main_1` and grants `EXECUTE` on `public.siphon_alter_publication` to the `siphon` role.
The producer calls the function on the `siphon_replicator` connection, so grant the same `EXECUTE` permission to `siphon_replicator`.
As a superuser, run:

```sql
GRANT EXECUTE ON FUNCTION public.siphon_alter_publication(text, text, integer)
  TO siphon_replicator;
```

The publication is empty until the producer starts.
Siphon then adds tables to the publication through the same function.

## Create the Siphon ClickHouse user

Siphon writes into the same database GitLab already uses.
Siphon requires no schema rights, because the GitLab ClickHouse migrations create the target tables.

Connect to ClickHouse as an administrator and run:

```sql
CREATE USER siphon IDENTIFIED WITH sha256_password BY '<your_password>';
CREATE ROLE siphon_app;
GRANT SELECT, INSERT, dictGet ON gitlab_clickhouse_main_production.* TO siphon_app;
GRANT siphon_app TO siphon;
```

On a managed ClickHouse that restricts the `system` database, also run:

```sql
GRANT SELECT ON system.tables, SELECT ON system.columns TO siphon_app;
```

## Make the passwords available to Siphon

Siphon reads both passwords from a Kubernetes Secret named `siphon-secrets`.

To create the Secret:

1. Create the namespace:

   ```shell
   kubectl create namespace siphon
   ```

1. Create the Secret:

   ```shell
   kubectl -n siphon create secret generic siphon-secrets \
     --from-literal=pg-password='<postgresql_password>' \
     --from-literal=ch-siphon-password='<clickhouse_password>'
   ```

   Replace the following values:

   - `<postgresql_password>`: The password of the `siphon`, `siphon_replicator`, and `siphon_snapshot` roles.
   - `<clickhouse_password>`: The password of the ClickHouse `siphon` user.

In production, sync the Secret from your secret manager, for example with the External Secrets Operator.

## Install Siphon

In split mode, Siphon reads the GitLab table definitions from the `gitlab-siphon-tables` image, which GitLab publishes for recent releases.
`global.gitlabVersion` selects the image tag, so the replicated tables match your GitLab version.
Siphon mounts the image as an [image volume](getting-started.md#image-volumes).
Before you install, confirm that the [`gitlab-siphon-tables` registry](https://gitlab.com/gitlab-org/build/CNG/container_registry/11611957) has a tag for your GitLab version.

To install Siphon:

1. Save the following as `siphon-values.yaml`:

   ```yaml
   configMode: split

   global:
     gitlabVersion: <gitlab_version>

   image:
     repository: registry.gitlab.com/gitlab-org/analytics-section/siphon
     tag: <siphon_version>

   waitForMigrations:
     enabled: false

   siphonConnectionConfigMap:
     create: true
     data:
       prometheus:
         port: 8080
       connection:
         queueing:
           driver: nats
           url: nats://nats.nats.svc.cluster.local:4222
           stream_name: siphon_stream_main_db
           nats_config:
             replicas: 1
             max_age_seconds: 1296000
           object_storage_config:
             identifier: siphon-object-storage
             type: s3
             bucket_name: <bucket_name>
         clickhouse:
           host: <clickhouse_host>
           # Native protocol, not the HTTP port GitLab uses.
           port: 9000
           ssl: false
           username: siphon
           password: "${CLICKHOUSE_SIPHON_PASSWORD}"
           database: gitlab_clickhouse_main_production
         internal_events:
           target_table: siphon_internal_events
         databases:
           main:
             host: <postgresql_host>
             port: 5432
             database: gitlabhq_production
             user: siphon_replicator
             password: "${SIPHON_DB_PASSWORD}"
             ssl_mode: require
             advisory_lock_id: 1
             application_name: siphon_main_1
             advisory_lock_timeout_ms: 100
             advisory_lock_timeout_fuzziness_ms: 50
             lock_timeout_ms: 500
             lock_timeout_fuzziness_ms: 300
       overrides:
         siphon_main_1:
           database_ref: main

   siphonLayoutConfigMap:
     create: true
     data:
       stream_name: siphon_stream_main_db
       refresh_mode: inline
       partitions_monitoring_interval_in_seconds: 3600
       max_column_size_in_bytes: 10485760
       producers:
         main:
           - siphon_main_1
       consumers:
         - siphon_consumer_1
       reconcilers:
         - siphon_reconciler_1
       # Point the producer at the publication the Rake task created. Without this
       # override, the producer derives the name from the application identifier
       # and tries to create its own.
       replication_overrides:
         siphon_main_1:
           publication_name: siphon_publication_main_1
       # GitLab splits its schema three ways even on one database. Map ci and sec onto main.
       database_mapping:
         ci: main
         sec: main

   deployments:
     postgres-producer:
       configMode: split
       split:
         role: producer
       envFromSecrets:
         - {name: SIPHON_DB_PASSWORD, secretName: siphon-secrets, secretKey: pg-password}
         - {name: CLICKHOUSE_SIPHON_PASSWORD, secretName: siphon-secrets, secretKey: ch-siphon-password}
     clickhouse-consumer:
       configMode: split
       split:
         role: consumer
       envFromSecrets:
         - {name: SIPHON_DB_PASSWORD, secretName: siphon-secrets, secretKey: pg-password}
         - {name: CLICKHOUSE_SIPHON_PASSWORD, secretName: siphon-secrets, secretKey: ch-siphon-password}
     reconciler:
       configMode: split
       split:
         role: reconciler
       envFromSecrets:
         - {name: SIPHON_DB_PASSWORD, secretName: siphon-secrets, secretKey: pg-password}
         - {name: CLICKHOUSE_SIPHON_PASSWORD, secretName: siphon-secrets, secretKey: ch-siphon-password}
   ```

   Replace the following values:

   - `<gitlab_version>`: Your GitLab version, for example `19.5.0`.
   - `<siphon_version>`: The Siphon release tag.
   - `<bucket_name>`: The bucket for Siphon. For bucket types and credentials, see [Object storage for large rows](#object-storage-for-large-rows).
   - `<clickhouse_host>`: The ClickHouse host name.
   - `<postgresql_host>`: The PostgreSQL host name.

1. Add the Siphon chart repository:

   ```shell
   helm repo add siphon https://gitlab.com/api/v4/projects/76780115/packages/helm/stable
   ```

1. Update the repository index:

   ```shell
   helm repo update
   ```

1. Install the chart:

   ```shell
   helm upgrade --install siphon siphon/siphon --namespace siphon --values siphon-values.yaml
   ```

1. Confirm that all three deployments are running:

   ```shell
   kubectl -n siphon get pods
   ```

   The output lists the `postgres-producer`, `clickhouse-consumer`, and `reconciler` pods in the `Running` state.

Siphon does not restart its pods when you change the values file.
To apply a change, restart the deployments:

```shell
kubectl -n siphon rollout restart deployment
```

### Values file settings

The following settings in `siphon-values.yaml` have requirements.
For all chart values, see the [Siphon Helm chart README](https://gitlab.com/gitlab-org/analytics-section/platform-insights/siphon-helm-charts).

| Setting | Requirement |
|---------|-------------|
| `database_mapping` | Required. The GitLab schema is split across three logical databases (`main`, `ci`, and `sec`), whether or not your instance stores them separately. Without the mapping, the generator fails. Do not remove the table definitions that reference `ci` and `sec` instead, because that silently drops every CI, vulnerability, and dependency table. |
| `waitForMigrations.enabled` | Set to `false` for a Linux package instance. Otherwise, Siphon pods wait for a GitLab migrations job in the cluster that does not exist, and never start. For the GitLab Helm chart, you can set it to `true` and set `waitForMigrations.namespace` to the GitLab namespace. Siphon then starts only after GitLab completes the database migrations for `global.gitlabVersion`. |
| `stream_name` | Must match the stream name GitLab Orbit reads. For the full list of values both sides share, see [Get started with GitLab Orbit on GitLab Self-Managed](getting-started.md). |
| `advisory_lock_id` and the lock timeouts | Required. The producer stops at startup without them. |
| `nats_config.replicas` | Must match your NATS cluster size. A single NATS server supports only one replica. |
| `object_storage_config` | Set it to an S3-compatible or Google Cloud Storage bucket. When the block is present, `identifier`, `type`, and `bucket_name` are all required. |
| `ssl_mode` | Must match what the PostgreSQL server offers. The example uses `require`, which works with a Linux package PostgreSQL because it serves TLS by default. A server that does not serve TLS refuses the connection, and the producer stops at startup with `server refused TLS connection`. |
| `connection.replication.use_alter_publication_function` | Must stay `true`, which is the chart default. The `EXECUTE` grant on `public.siphon_alter_publication` exists for this setting: the publication belongs to the GitLab database user, so a direct `ALTER PUBLICATION` from a Siphon role fails. |
| `connection.clickhouse.connection_settings` | Required on a replicated ClickHouse cluster: `insert_quorum: "auto"`, `insert_quorum_parallel: "0"`, and `async_insert: "0"`. Siphon reads with `select_sequential_consistency` by default, and these three make its delete and refresh queries safe against a lagging replica. Leave them out on a single node and on ClickHouse Cloud. For more information, see [ClickHouse for GitLab Orbit](clickhouse.md). |
| `internal_events.target_table` | Required. Must be `siphon_internal_events`. GitLab detects Siphon from the rows Siphon writes to this table. Without this setting, data still replicates, but GitLab treats Siphon as not enabled: analytics panels that require Siphon return an error, and features that can read from Siphon use their non-Siphon path instead. |
| `max_age_seconds` | Controls how far back a consumer can replay. The example keeps 15 days of changed rows, so size the NATS volume for the full window, or lower the value. |

### Object storage for large rows

Give every Siphon pod credentials for the bucket:

- With `type: s3`, Siphon uses the standard AWS SDK credential chain.
  Set `AWS_REGION`, then attach an instance role or pass `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` through `env` and `envFromSecrets`.
- For an S3-compatible service, also set `AWS_ENDPOINT_URL_S3`.
- With `type: gcs`, Siphon uses application default credentials.
- For workload identity, set `serviceAccount.annotations` on each deployment.

## Verify replication

The first copy processes one table at a time and pauses replication while ClickHouse merges each table.
The duration therefore depends on the number of tables, not on the amount of data.
These checks confirm that replication is running.
They do not confirm that the first copy is complete.

To verify replication:

1. Confirm that Siphon is reading PostgreSQL.
   The slot must be active, and `confirmed_flush_lsn` must advance after a write in GitLab:

   ```sql
   SELECT slot_name, active, wal_status, confirmed_flush_lsn
   FROM pg_replication_slots
   WHERE slot_name = 'siphon_main_1_slot';
   ```

1. Confirm that rows are arriving in ClickHouse:

   ```sql
   SELECT count() FROM gitlab_clickhouse_main_production.siphon_namespaces FINAL;
   SELECT count() FROM gitlab_clickhouse_main_production.siphon_projects FINAL;
   ```

   Compare the counts with the same tables in PostgreSQL.
   `FINAL` is required, because the tables are `ReplacingMergeTree` and an updated row appears more than once until a background merge completes.
   The ClickHouse counts are usually slightly higher, because a table can receive a placeholder row on first write.

1. Confirm that GitLab detects Siphon.
   Make a change in GitLab, wait a few seconds, and run:

   ```sql
   SELECT count() FROM gitlab_clickhouse_main_production.siphon_internal_events;
   ```

   The count must be greater than `0`.
   If the count stays at `0`, check that `internal_events.target_table` is set in `siphon-values.yaml`, then restart the Siphon deployments:

   ```shell
   kubectl -n siphon rollout restart deployment
   ```

> [!warning]
> An inactive replication slot holds write-ahead log on the GitLab PostgreSQL disk and can fill it.
> If you stop Siphon for longer than your disk headroom allows, drop the slot with
> `SELECT pg_drop_replication_slot('siphon_main_1_slot');` and take a fresh snapshot later.

## Next step

- [Set up GitLab Orbit](orbit-setup.md)

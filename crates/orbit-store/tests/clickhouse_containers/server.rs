use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clickhouse::Client;
use testcontainers::core::{ContainerPort, ImageExt};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage};

const CLICKHOUSE_IMAGE: &str = "clickhouse/clickhouse-server";
const CLICKHOUSE_TAG: &str = "26.6";
const CLICKHOUSE_HTTP_PORT: u16 = 8123;
const READY_ATTEMPTS: u32 = 120;
const READY_DELAY: Duration = Duration::from_millis(100);

static DB_COUNTER: AtomicU64 = AtomicU64::new(0);

pub struct ClickHouseHarness {
    pub client: Client,
    _container: Option<ContainerAsync<GenericImage>>,
}

pub async fn connect_to_fresh_database() -> ClickHouseHarness {
    let (url, container) = match std::env::var("STORE_TEST_CLICKHOUSE_URL") {
        Ok(url) => (url, None),
        Err(_) => {
            let container = GenericImage::new(CLICKHOUSE_IMAGE, CLICKHOUSE_TAG)
                .with_exposed_port(ContainerPort::Tcp(CLICKHOUSE_HTTP_PORT))
                .with_env_var("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
                .with_env_var("CLICKHOUSE_PASSWORD", "")
                .start()
                .await
                .expect("the ClickHouse container starts");
            let host = container
                .get_host()
                .await
                .expect("the container has a host");
            let port = container
                .get_host_port_ipv4(CLICKHOUSE_HTTP_PORT)
                .await
                .expect("the container maps the HTTP port");
            (format!("http://{host}:{port}"), Some(container))
        }
    };

    wait_until_ready(&url).await;

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_micros();
    let seq = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    let database = format!("orbit_store_test_{stamp}_{seq}");

    let admin = Client::default().with_url(&url).with_user("default");
    admin
        .query(&format!("CREATE DATABASE {database}"))
        .execute()
        .await
        .expect("create isolated test database");

    let client = Client::default()
        .with_url(&url)
        .with_user("default")
        .with_database(&database);

    ClickHouseHarness {
        client,
        _container: container,
    }
}

async fn wait_until_ready(url: &str) {
    let client = Client::default().with_url(url).with_user("default");
    for _ in 0..READY_ATTEMPTS {
        if client.query("SELECT 1").fetch_one::<u8>().await.is_ok() {
            return;
        }
        tokio::time::sleep(READY_DELAY).await;
    }
    panic!("ClickHouse at {url} did not become ready in time");
}

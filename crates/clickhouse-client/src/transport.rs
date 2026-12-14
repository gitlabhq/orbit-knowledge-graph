use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http::Uri;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::connect::proxy::Tunnel;
use hyper_util::client::proxy::matcher::Matcher;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpStream;
use tower::Service;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const TCP_KEEPALIVE: Duration = Duration::from_secs(60);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn proxy_aware_client() -> clickhouse::Client {
    http_client_with_proxy(Matcher::from_system())
}

fn http_client_with_proxy(proxy: Matcher) -> clickhouse::Client {
    let mut tcp = HttpConnector::new();
    tcp.set_keepalive(Some(TCP_KEEPALIVE));
    tcp.enforce_http(false);

    let connector = ProxyConnector {
        tcp,
        proxy: Arc::new(proxy),
    };
    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_native_roots(rustls::crypto::aws_lc_rs::default_provider())
        .expect("the OS trust store has no root CA certificates")
        .https_or_http()
        .enable_http1()
        .wrap_connector(connector);

    let hyper = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build(https);
    clickhouse::Client::with_http_client(hyper)
}

#[derive(Clone)]
struct ProxyConnector {
    tcp: HttpConnector,
    proxy: Arc<Matcher>,
}

impl Service<Uri> for ProxyConnector {
    type Response = TokioIo<TcpStream>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.tcp.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        let Some(intercept) = self.proxy.intercept(&dst) else {
            let connecting = self.tcp.call(dst);
            return Box::pin(async move { Ok(connecting.await?) });
        };

        let mut tunnel = Tunnel::new(intercept.uri().clone(), self.tcp.clone());
        if let Some(auth) = intercept.basic_auth() {
            tunnel = tunnel.with_auth(auth.clone());
        }
        Box::pin(async move { Ok(tunnel.call(dst).await?) })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
    use tokio::net::TcpListener;

    use super::*;

    async fn empty_ok_server() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0; 64 * 1024];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                    .await;
            }
        });
        format!("http://{addr}")
    }

    async fn recording_connect_proxy() -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let recorded = targets.clone();
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let mut buf = vec![0; 4096];
                let n = client.read(&mut buf).await.unwrap();
                let head = String::from_utf8_lossy(&buf[..n]).to_string();
                let target = head.split_whitespace().nth(1).unwrap().to_string();
                recorded.lock().unwrap().push(target.clone());
                let mut upstream = TcpStream::connect(target).await.unwrap();
                client
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .unwrap();
                let _ = copy_bidirectional(&mut client, &mut upstream).await;
            }
        });
        (format!("http://{addr}"), targets)
    }

    #[tokio::test]
    async fn tunnels_through_the_configured_proxy() {
        let clickhouse_url = empty_ok_server().await;
        let (proxy_url, targets) = recording_connect_proxy().await;
        let proxy = Matcher::builder().all(proxy_url).build();

        let client = http_client_with_proxy(proxy).with_url(&clickhouse_url);
        client.query("SELECT 1").execute().await.unwrap();

        let expected = clickhouse_url.trim_start_matches("http://").to_string();
        assert_eq!(*targets.lock().unwrap(), vec![expected]);
    }

    #[tokio::test]
    async fn connects_directly_to_a_no_proxy_host() {
        let clickhouse_url = empty_ok_server().await;
        let (proxy_url, targets) = recording_connect_proxy().await;
        let proxy = Matcher::builder().all(proxy_url).no("127.0.0.1").build();

        let client = http_client_with_proxy(proxy).with_url(&clickhouse_url);
        client.query("SELECT 1").execute().await.unwrap();

        assert!(targets.lock().unwrap().is_empty());
    }
}

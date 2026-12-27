//! A server on the loopback that answers what a test says and keeps what it was asked.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use quantstratum_flow::{ApiKey, FlowClient, FlowClientBuilder};
use reqwest::Url;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

pub const SECRET: &str = "qsk_example_not_a_real_key";

#[derive(Clone)]
pub enum Reply {
    /// The raw bytes of an answer. The connection closes after them.
    Send(Vec<u8>),
    /// No answer.
    Hang,
}

/// An answer with its length.
pub fn reply(status: u16, headers: &[(&str, &str)], body: impl AsRef<[u8]>) -> Reply {
    let body = body.as_ref();
    let mut head = format!("HTTP/1.1 {status} Example\r\nConnection: close\r\n");
    if status != 204 {
        head += &format!("Content-Length: {}\r\n", body.len());
    }
    for (name, value) in headers {
        head += &format!("{name}: {value}\r\n");
    }
    Reply::Send([head.as_bytes(), b"\r\n", body].concat())
}

#[derive(Clone, Debug)]
pub struct Request {
    pub method: String,
    pub target: String,
    pub headers: BTreeMap<String, String>,
    pub at: Instant,
}

impl Request {
    fn url(&self) -> Url {
        Url::parse(&format!("http://localhost{}", self.target)).unwrap()
    }

    pub fn path(&self) -> String {
        self.url().path().to_owned()
    }

    pub fn query(&self) -> BTreeMap<String, String> {
        self.url().query_pairs().into_owned().collect()
    }
}

pub struct Server {
    pub base: String,
    requests: Arc<Mutex<Vec<Request>>>,
    /// Signalled when a request arrives.
    pub arrived: Arc<Notify>,
    /// Signalled when the client leaves a request without an answer.
    pub left: Arc<Notify>,
}

impl Server {
    /// Give these answers in order, and the last one again after them.
    pub async fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            requests: Arc::default(),
            arrived: Arc::default(),
            left: Arc::default(),
        };
        let (requests, arrived, left) = (
            server.requests.clone(),
            server.arrived.clone(),
            server.left.clone(),
        );
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let Some(request) = read_request(&mut stream).await else {
                    continue;
                };
                let index = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len() - 1
                };
                arrived.notify_one();
                match replies.get(index).or(replies.last()).unwrap().clone() {
                    Reply::Send(bytes) => {
                        // The client can leave early, for example when a body is too large.
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.shutdown().await;
                    }
                    Reply::Hang => {
                        let left = left.clone();
                        tokio::spawn(async move {
                            let _ = stream.read(&mut [0]).await;
                            left.notify_one();
                        });
                    }
                }
            }
        });
        server
    }

    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    pub fn builder(&self) -> FlowClientBuilder {
        FlowClient::builder(ApiKey::new(SECRET).unwrap()).base_url(format!("{}/api/v1", self.base))
    }
}

pub async fn read_request(stream: &mut TcpStream) -> Option<Request> {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        bytes.push(stream.read_u8().await.ok()?);
    }
    let text = String::from_utf8(bytes).unwrap();
    let mut lines = text.lines();
    let mut first = lines.next()?.split(' ');
    Some(Request {
        method: first.next()?.to_owned(),
        target: first.next()?.to_owned(),
        headers: lines
            .filter_map(|line| line.split_once(": "))
            .map(|(name, value)| (name.to_lowercase(), value.to_owned()))
            .collect(),
        at: Instant::now(),
    })
}

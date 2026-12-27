//! The stream, against a WebSocket server that plays a script.

use std::pin::pin;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use quantstratum_flow::{
    ApiKey, Channel, Error, FlowClient, FlowClientBuilder, FlowStream, RetryPolicy, StreamMessage,
    Subscription,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::{Bytes, Message};

use crate::conformance::{examples, name, read};
use crate::support::{Reply, SECRET, read_request, reply};

const PATIENCE: Duration = Duration::from_secs(5);
const FAST: RetryPolicy = RetryPolicy {
    attempts: 3,
    base: Duration::from_millis(1),
    cap: Duration::from_millis(5),
};

enum Step {
    /// The client must send this.
    Expect(Value),
    Send(String),
    Ping,
    Pause(u64),
    Close(u16),
    /// Wait until the client closes the connection. It must send nothing else.
    UntilLeft,
}
use Step::{Close, Expect, Pause, Ping, Send, UntilLeft};

/// One connection: a refused opening, or a script. After a script the connection is cut.
enum Visit {
    Refuse(Reply),
    Open(Vec<Step>),
}
use Visit::{Open, Refuse};

struct Server {
    base: String,
    script: JoinHandle<()>,
}

impl Server {
    async fn start(visits: Vec<Visit>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/api/v1", listener.local_addr().unwrap());
        let script = tokio::spawn(async move {
            for visit in visits {
                let (stream, _) = listener.accept().await.unwrap();
                play(stream, visit).await;
            }
        });
        Self { base, script }
    }

    fn builder(&self) -> FlowClientBuilder {
        let key = ApiKey::new(SECRET).unwrap();
        FlowClient::builder(key).base_url(&self.base).retry(FAST)
    }

    fn follow(&self, subscriptions: impl IntoIterator<Item = Subscription>) -> FlowStream {
        self.builder()
            .build()
            .unwrap()
            .stream(subscriptions)
            .unwrap()
    }

    /// The whole script was played, and nothing else came.
    async fn done(self) {
        timeout(PATIENCE, self.script)
            .await
            .expect("the script waits")
            .unwrap();
    }
}

async fn play(mut stream: TcpStream, visit: Visit) {
    let request = read_request(&mut stream).await.unwrap();
    assert_eq!(request.target, "/api/v1/stream");
    assert_eq!(request.headers["authorization"], format!("Bearer {SECRET}"));
    let steps = match visit {
        Refuse(Reply::Send(bytes)) => {
            stream.write_all(&bytes).await.unwrap();
            return;
        }
        Refuse(Reply::Hang) => {
            let _ = stream.read(&mut [0]).await;
            return;
        }
        Open(steps) => steps,
    };
    let accept = derive_accept_key(request.headers["sec-websocket-key"].as_bytes());
    let head = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
    for step in steps {
        match step {
            Expect(wanted) => {
                let frame = socket.next().await.unwrap().unwrap();
                let sent: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
                assert_eq!(sent, wanted);
            }
            Send(text) => socket.send(Message::text(text)).await.unwrap(),
            Ping => {
                socket
                    .send(Message::Ping(Bytes::from_static(b"x")))
                    .await
                    .unwrap();
                assert!(socket.next().await.unwrap().unwrap().is_pong());
            }
            Pause(ms) => sleep(Duration::from_millis(ms)).await,
            Close(code) => {
                let frame = CloseFrame {
                    code: code.into(),
                    reason: "why".into(),
                };
                socket.close(Some(frame)).await.unwrap();
                // Without this the system can throw the frame away.
                while let Some(Ok(_)) = socket.next().await {}
            }
            UntilLeft => match socket.next().await {
                None | Some(Err(_) | Ok(Message::Close(_))) => {}
                Some(Ok(frame)) => panic!("the client sent {frame:?}"),
            },
        }
    }
}

fn subscribe(id: &str, channel: &str, market: &str) -> Step {
    Expect(json!({"op": "subscribe", "id": id, "channel": channel, "market": market}))
}

fn resume(id: &str, epoch: &str, after: u64) -> Step {
    Expect(json!({
        "op": "resume", "id": id, "stream": "trades:ETH", "epoch": epoch, "after": after,
    }))
}

fn resumed(id: &str) -> Step {
    Send(
        json!({"type": "resumed", "id": id, "stream": "trades:ETH", "epoch": "e", "after": 1})
            .to_string(),
    )
}

fn data(kind: &str, stream: &str, sequence: u64) -> Step {
    let data = if stream.starts_with("book") {
        json!({"book": null})
    } else {
        json!({"trades": []})
    };
    Send(
        json!({
            "type": kind, "stream": stream, "epoch": "e", "sequence": sequence,
            "generated_ms": 1, "data": data,
        })
        .to_string(),
    )
}

fn error(id: Value, code: &str, retryable: bool, retry_after_ms: Value) -> Step {
    Send(
        json!({"type": "error", "id": id, "stream": null, "error": {
            "code": code, "message": "m", "retryable": retryable,
            "retry_after_ms": retry_after_ms, "details": {},
        }})
        .to_string(),
    )
}

fn refusal(status: u16, code: &str, retryable: bool, retry_after_ms: Value) -> Visit {
    let body = json!({"request_id": "r", "error": {
        "code": code, "message": "m", "retryable": retryable,
        "retry_after_ms": retry_after_ms, "details": {},
    }});
    Refuse(reply(status, &[], body.to_string()))
}

async fn next(stream: &mut FlowStream) -> Result<Option<StreamMessage>, Error> {
    let next = timeout(PATIENCE, stream.next_message()).await;
    next.expect("no message came")
}

/// The next message in short.
async fn told(stream: &mut FlowStream) -> String {
    match next(stream).await {
        Ok(None) => "end".to_owned(),
        Ok(Some(message)) => short(&message),
        Err(Error::StreamClosed { code, .. }) => format!("error {code}"),
        Err(Error::Api(error)) => format!("error {}", error.code.unwrap()),
        Err(error) => format!("error {error}"),
    }
}

fn short(message: &StreamMessage) -> String {
    match message {
        StreamMessage::TradesSnapshot(data) => format!("trades snapshot {}", data.sequence),
        StreamMessage::TradesUpdate(data) => format!("trades update {}", data.sequence),
        StreamMessage::BookSnapshot(data) => format!("book snapshot {}", data.sequence),
        StreamMessage::BookUpdate(data) => format!("book update {}", data.sequence),
        StreamMessage::Gap {
            from_ms,
            to_ms,
            reason,
            ..
        } => {
            format!("gap {from_ms} {to_ms:?} {reason}")
        }
        StreamMessage::Disconnected { .. } => "disconnected".to_owned(),
        StreamMessage::Resumed {
            channel, market, ..
        } => format!("resumed {channel}:{market}"),
        StreamMessage::Refused { market, error, .. } => format!("refused {market} {}", error.code),
        _ => panic!("{message:?}"),
    }
}

async fn silent(stream: &mut FlowStream) {
    let next = timeout(Duration::from_millis(30), stream.next_message()).await;
    assert!(next.is_err(), "{next:?}");
}

/// Play one example. Each action must be seen, and the connection after it says what was applied.
async fn play_example(example: &str, case: &Value) {
    let mut steps = Vec::new();
    let mut wanted = Vec::new();
    let mut market = String::new();
    let mut epoch = String::new();
    let mut applied = None;
    let mut goes_on = true;
    for frame in case["frames"].as_array().unwrap() {
        let action = frame["action"].as_str();
        let mut body = Value::Null;
        if let Some(code) = frame["close"].as_u64() {
            steps.push(Close(u16::try_from(code).unwrap()));
        } else {
            // The example of too many streams is of a later request than ours.
            let text = frame["text"]
                .as_str()
                .unwrap()
                .replace(r#""id":"21""#, r#""id":"1""#);
            body = serde_json::from_str(&text).unwrap_or_default();
            if frame["from"] == "client" {
                if let Some(asked) = body["market"].as_str() {
                    asked.clone_into(&mut market);
                }
                steps.push(Expect(body));
                continue;
            }
            steps.push(Send(text));
        }
        applied = frame["applied"].as_u64().or(applied);
        let sequence = body["sequence"].as_u64();
        match action.unwrap() {
            "none" | "ignore" | "resume" | "wait_snapshot" => {}
            "replace" => {
                assert_eq!(sequence, applied, "{example}");
                body["epoch"].as_str().unwrap().clone_into(&mut epoch);
                wanted.push(format!("trades snapshot {}", applied.unwrap()));
            }
            "apply" => wanted.push(format!("trades update {}", applied.unwrap())),
            "mark_gap" => wanted.push(format!(
                "gap {} {:?} {}",
                body["from_ms"],
                body["to_ms"].as_u64(),
                body["reason"].as_str().unwrap()
            )),
            "fail_request" => {
                let code = body["error"]["code"].as_str().unwrap();
                wanted.extend([format!("refused {market} {code}"), "end".to_owned()]);
                goes_on = false;
            }
            "stop" => {
                wanted.extend([format!("error {}", frame["close"]), "end".to_owned()]);
                goes_on = false;
            }
            "reconnect_and_resume" => {}
            other => panic!("{example}: unknown action {other}"),
        }
    }
    let mut visits = vec![];
    if goes_on {
        if case["frames"].as_array().unwrap().last().unwrap()["action"] != "reconnect_and_resume" {
            steps.push(Close(1012));
        }
        wanted.push("disconnected".to_owned());
        visits.push(Open(vec![resume("1", &epoch, applied.unwrap()), UntilLeft]));
    }
    visits.insert(0, Open(steps));

    let server = Server::start(visits).await;
    let mut stream = server.follow([Subscription::trades(market)]);
    for wanted in wanted {
        assert_eq!(told(&mut stream).await, wanted, "{example}");
    }
    if goes_on {
        silent(&mut stream).await;
        drop(stream);
    }
    server.done().await;
}

#[tokio::test]
async fn every_stream_example() {
    let paths = examples("stream-");
    assert_eq!(paths.len(), 13);
    for path in paths {
        play_example(&name(&path), &read(&path)).await;
    }
}

#[tokio::test]
async fn messages_have_their_exact_values() {
    let trade = json!({"event_ms": 1, "received_ms": 2, "trade_id": 3, "side": "new",
        "price": "2999.10", "size": "1"});
    let level = json!({"price": "1.50", "size": "2", "orders": null});
    let message = |stream: &str, data: Value| {
        Send(
            json!({"type": "snapshot", "stream": stream, "epoch": "e", "sequence": 7,
                "generated_ms": 9, "data": data})
            .to_string(),
        )
    };
    let server = Server::start(vec![Open(vec![
        subscribe("1", "trades", "xyz:NVDA"),
        subscribe("2", "book", "xyz:NVDA"),
        message("trades:xyz:NVDA", json!({"trades": [trade]})),
        Ping,
        message(
            "book:xyz:NVDA",
            json!({"book": {"event_ms": 1, "received_ms": 2, "bids": [level], "asks": []}}),
        ),
        data("update", "book:xyz:NVDA", 8),
        UntilLeft,
    ])])
    .await;
    let mut stream = server.follow([
        Subscription::trades("xyz:NVDA"),
        Subscription::book("xyz:NVDA"),
    ]);
    let Some(StreamMessage::TradesSnapshot(got)) = next(&mut stream).await.unwrap() else {
        panic!("not a snapshot of trades");
    };
    assert_eq!((got.market.as_str(), got.epoch.as_str()), ("xyz:NVDA", "e"));
    assert_eq!((got.sequence, got.generated_ms), (7, 9));
    assert_eq!(got.trades[0].price.to_string(), "2999.10");
    assert_eq!(got.trades[0].side, "new");
    let Some(StreamMessage::BookSnapshot(got)) = next(&mut stream).await.unwrap() else {
        panic!("not a snapshot of a book");
    };
    assert_eq!(got.book.unwrap().bids[0].price.to_string(), "1.50");
    let Some(StreamMessage::BookUpdate(got)) = next(&mut stream).await.unwrap() else {
        panic!("not an update of a book");
    };
    assert_eq!(got.book, None);
    drop(stream);
    server.done().await;
}

#[test]
fn wrong_subscriptions_are_refused_before_any_connection() {
    let flow = FlowClient::new(ApiKey::new(SECRET).unwrap()).unwrap();
    let trades = Subscription::trades;
    for (subscriptions, text) in [
        (vec![], "needs"),
        (vec![trades("")], "market"),
        (vec![trades(&"é".repeat(65))], "market"),
        (
            vec![trades("ETH"), Subscription::book("ETH"), trades("ETH")],
            "repeated",
        ),
    ] {
        let error = flow.stream(subscriptions).unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(_)));
        assert!(error.to_string().contains(text), "{error}");
    }
}

#[tokio::test]
async fn a_final_refusal_of_the_opening_ends_the_stream() {
    for (status, code) in [(401, "unauthorized"), (403, "forbidden")] {
        let server = Server::start(vec![refusal(status, code, false, Value::Null)]).await;
        let mut stream = server.follow([Subscription::trades("ETH")]);
        let error = next(&mut stream).await.unwrap_err();
        let Error::Api(error) = error else {
            panic!("{error:?}");
        };
        assert_eq!((error.status, error.code.as_deref()), (status, Some(code)));
        assert_eq!(told(&mut stream).await, "end");
        server.done().await;
    }
}

#[tokio::test]
async fn a_redirect_does_not_open_the_stream() {
    let away = reply(302, &[("Location", "http://127.0.0.1:1/")], "");
    let server = Server::start(vec![Refuse(away)]).await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    let error = next(&mut stream).await.unwrap_err();
    assert!(matches!(error, Error::Api(error) if error.status == 302));
    server.done().await;
}

#[tokio::test]
async fn the_first_opening_has_the_retries_and_the_deadline_of_a_read() {
    let busy = || refusal(503, "unavailable", true, json!(1));
    let server = Server::start(vec![
        busy(),
        busy(),
        Open(vec![
            subscribe("1", "trades", "ETH"),
            data("snapshot", "trades:ETH", 1),
            UntilLeft,
        ]),
    ])
    .await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    assert_eq!(told(&mut stream).await, "trades snapshot 1");
    drop(stream);
    server.done().await;

    let server = Server::start(vec![busy(), busy(), busy()]).await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    assert_eq!(told(&mut stream).await, "error unavailable");
    assert_eq!(told(&mut stream).await, "end");
    server.done().await;

    let server = Server::start(vec![Refuse(Reply::Hang)]).await;
    let builder = server.builder().deadline(Duration::from_millis(50));
    let mut stream = builder
        .build()
        .unwrap()
        .stream([Subscription::trades("ETH")])
        .unwrap();
    let error = next(&mut stream).await.unwrap_err();
    assert!(matches!(error, Error::DeadlineExceeded(_)));
    server.done().await;
}

#[tokio::test]
async fn after_a_loss_trades_resume_and_a_book_subscribes_again() {
    let server = Server::start(vec![
        Open(vec![
            subscribe("1", "book", "ETH"),
            subscribe("2", "trades", "ETH"),
            subscribe("3", "trades", "eth"),
            data("snapshot", "book:ETH", 5),
            data("snapshot", "trades:ETH", 1),
            error(json!("3"), "unknown_market", false, Value::Null),
        ]),
        refusal(503, "unavailable", true, json!(20)),
        Open(vec![
            subscribe("1", "book", "ETH"),
            resume("2", "e", 1),
            data("update", "book:ETH", 6),
            resumed("2"),
            data("update", "trades:ETH", 2),
            data("snapshot", "book:ETH", 0),
            Close(4408),
        ]),
        Open(vec![subscribe("1", "book", "ETH"), resume("2", "e", 2)]),
        refusal(401, "unauthorized", false, Value::Null),
    ])
    .await;
    let trades = Subscription::trades;
    let mut stream = server.follow([Subscription::book("ETH"), trades("ETH"), trades("eth")]);
    for wanted in [
        "book snapshot 5",
        "trades snapshot 1",
        "refused eth unknown_market",
    ] {
        assert_eq!(told(&mut stream).await, wanted);
    }
    assert_eq!(told(&mut stream).await, "disconnected");
    let Some(StreamMessage::Disconnected {
        error, retry_in, ..
    }) = next(&mut stream).await.unwrap()
    else {
        panic!("the second opening was refused");
    };
    assert!(matches!(error, Error::Api(error) if error.status == 503));
    assert_eq!(retry_in, Duration::from_millis(20));
    for wanted in [
        "resumed trades:ETH",
        "trades update 2",
        "book snapshot 0",
        "disconnected",
        "disconnected",
        "error unauthorized",
        "end",
    ] {
        assert_eq!(told(&mut stream).await, wanted);
    }
    server.done().await;
}

#[tokio::test]
async fn a_loss_while_resuming_is_told_when_it_resumes() {
    let server = Server::start(vec![
        Open(vec![
            subscribe("1", "trades", "ETH"),
            data("snapshot", "trades:ETH", 1),
            data("update", "trades:ETH", 5),
            // Only one request goes out for a hole.
            data("update", "trades:ETH", 6),
            resume("2", "e", 1),
            Close(1001),
        ]),
        Open(vec![resume("1", "e", 1), resumed("1"), UntilLeft]),
    ])
    .await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    for wanted in ["trades snapshot 1", "disconnected", "resumed trades:ETH"] {
        assert_eq!(told(&mut stream).await, wanted);
    }
    drop(stream);
    server.done().await;
}

#[tokio::test]
async fn a_passing_refusal_subscribes_again_while_the_others_go_on() {
    let server = Server::start(vec![Open(vec![
        subscribe("1", "trades", "ETH"),
        subscribe("2", "book", "ETH"),
        data("snapshot", "book:ETH", 1),
        error(json!("1"), "unavailable", true, json!(100)),
        data("update", "book:ETH", 2),
        subscribe("3", "trades", "ETH"),
        error(json!("3"), "unavailable", true, Value::Null),
        subscribe("4", "trades", "ETH"),
        data("snapshot", "trades:ETH", 1),
        UntilLeft,
    ])])
    .await;
    let start = Instant::now();
    let mut stream = server.follow([Subscription::trades("ETH"), Subscription::book("ETH")]);
    assert_eq!(told(&mut stream).await, "book snapshot 1");
    assert_eq!(told(&mut stream).await, "book update 2");
    assert!(start.elapsed() < Duration::from_millis(100));
    assert_eq!(told(&mut stream).await, "trades snapshot 1");
    assert!(start.elapsed() >= Duration::from_millis(100));
    drop(stream);
    server.done().await;
}

async fn lost(stream: &mut FlowStream) -> (Error, Duration) {
    match next(stream).await.unwrap() {
        Some(StreamMessage::Disconnected {
            error, retry_in, ..
        }) => (error, retry_in),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn the_waits_grow_until_a_connection_lasts() {
    let mut visits = vec![Open(vec![
        subscribe("1", "trades", "ETH"),
        data("snapshot", "trades:ETH", 1),
        Close(1001),
    ])];
    for pause in [0, 0, 0, 0, 0, 0, 0, 450] {
        visits.push(Open(vec![
            resume("1", "e", 1),
            resumed("1"),
            Pause(pause),
            Close(1001),
        ]));
    }
    let server = Server::start(visits).await;
    let retry = RetryPolicy {
        attempts: 1,
        base: Duration::from_millis(10),
        cap: Duration::from_millis(400),
    };
    let client = server.builder().retry(retry).build().unwrap();
    let mut stream = client.stream([Subscription::trades("ETH")]).unwrap();
    let mut waits = Vec::new();
    while waits.len() < 9 {
        if let Some(StreamMessage::Disconnected { retry_in, .. }) = next(&mut stream).await.unwrap()
        {
            waits.push(retry_in);
        }
    }
    // They are random: three small ones in a row by chance happen once in 60,000 runs.
    let small = Duration::from_millis(20);
    assert!(waits[5..8].iter().any(|wait| *wait > small), "{waits:?}");
    assert!(waits[8] <= small, "{waits:?}");
    server.done().await;
}

#[tokio::test]
async fn a_loss_does_not_shorten_the_wait_of_a_subscription() {
    let server = Server::start(vec![
        Open(vec![
            subscribe("1", "trades", "ETH"),
            error(json!("1"), "unavailable", true, json!(300)),
            Close(1001),
        ]),
        Open(vec![
            subscribe("1", "trades", "ETH"),
            data("snapshot", "trades:ETH", 1),
            UntilLeft,
        ]),
    ])
    .await;
    let start = Instant::now();
    let mut stream = server.follow([Subscription::trades("ETH")]);
    assert_eq!(told(&mut stream).await, "disconnected");
    assert_eq!(told(&mut stream).await, "trades snapshot 1");
    assert!(start.elapsed() >= Duration::from_millis(300));
    drop(stream);
    server.done().await;
}

#[tokio::test]
async fn too_many_connections_wait_what_the_last_error_says_or_a_minute() {
    let server = Server::start(vec![
        Open(vec![
            subscribe("1", "trades", "ETH"),
            error(Value::Null, "rate_limited", true, json!(80)),
            Close(4429),
        ]),
        // The service can close before it reads the request.
        Open(vec![
            error(Value::Null, "rate_limited", true, json!(70)),
            Close(4429),
        ]),
        Open(vec![subscribe("1", "trades", "ETH"), Close(4429)]),
    ])
    .await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    let (error, wait) = lost(&mut stream).await;
    assert!(matches!(error, Error::StreamClosed { code: 4429, .. }));
    assert_eq!(wait, Duration::from_millis(80));
    let start = Instant::now();
    assert_eq!(lost(&mut stream).await.1, Duration::from_millis(70));
    assert_eq!(lost(&mut stream).await.1, Duration::from_secs(60));
    assert!(start.elapsed() >= wait);
    server.done().await;
}

#[tokio::test]
async fn a_final_close_ends_the_stream() {
    for code in [4400, 4401] {
        let server = Server::start(vec![Open(vec![
            subscribe("1", "trades", "ETH"),
            Close(code),
        ])])
        .await;
        let mut stream = server.follow([Subscription::trades("ETH")]);
        assert_eq!(told(&mut stream).await, format!("error {code}"));
        assert_eq!(told(&mut stream).await, "end");
        server.done().await;
    }
}

#[tokio::test]
async fn a_message_that_breaks_the_contract_ends_the_stream() {
    let update = |stream: &str, data: Value| {
        json!({"type": "snapshot", "stream": stream, "epoch": "e", "sequence": 1,
            "generated_ms": 1, "data": data})
    };
    for (message, text) in [
        (
            update("trades:ETH", json!({"book": null})),
            "data.trades is missing",
        ),
        (
            update("book:ETH", json!({"trades": []})),
            "data.book is missing",
        ),
        (
            update("trades:ETH", json!({"trades": [{}]})),
            "data.trades.0.event_ms",
        ),
        (
            json!({"type": "gap", "stream": "trades:ETH", "epoch": "e"}),
            "sequence",
        ),
        (json!({"stream": "trades:ETH"}), "type is missing"),
        (json!({"type": "heartbeat"}), "generated_ms"),
        (json!([1]), "not an object"),
        (json!({"type": "x".repeat(2_000)}), "size limit"),
    ] {
        let server = Server::start(vec![Open(vec![
            subscribe("1", "trades", "ETH"),
            subscribe("2", "book", "ETH"),
            Send(message.to_string()),
            UntilLeft,
        ])])
        .await;
        let flow = server.builder().max_body_bytes(1_000).build().unwrap();
        let mut stream = flow
            .stream([Subscription::trades("ETH"), Subscription::book("ETH")])
            .unwrap();
        let error = next(&mut stream).await.unwrap_err();
        assert!(
            matches!(
                error,
                Error::Protocol {
                    retryable: false,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(error.to_string().contains(text), "{error}");
        assert_eq!(told(&mut stream).await, "end");
        server.done().await;
    }
}

/// The clock of the test jumps when nothing else can happen, so these are the real 45 seconds.
#[tokio::test]
async fn a_silent_connection_is_lost_after_the_time_that_the_client_waited() {
    let server = Server::start(vec![
        Open(vec![
            subscribe("1", "trades", "ETH"),
            data("snapshot", "trades:ETH", 1),
            UntilLeft,
        ]),
        Open(vec![resume("1", "e", 1), UntilLeft]),
    ])
    .await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    assert_eq!(told(&mut stream).await, "trades snapshot 1");
    tokio::time::pause();
    // The time of the caller does not count.
    tokio::time::advance(Duration::from_secs(300)).await;
    // A wait that the caller leaves does count.
    for _ in 0..4 {
        let wait = timeout(Duration::from_secs(10), stream.next_message()).await;
        assert!(wait.is_err(), "{wait:?}");
    }
    let start = Instant::now();
    let message = stream.next_message().await.unwrap().unwrap();
    let waited = start.elapsed();
    tokio::time::resume();
    assert_eq!(short(&message), "disconnected");
    assert!(
        waited > Duration::from_secs(4) && waited < Duration::from_secs(6),
        "{waited:?}"
    );
    silent(&mut stream).await;
    drop(stream);
    server.done().await;
}

#[tokio::test]
async fn a_dropped_wait_loses_no_message() {
    let mut steps = vec![subscribe("1", "trades", "ETH")];
    steps.push(data("snapshot", "trades:ETH", 0));
    for sequence in 1..20 {
        steps.extend([Pause(3), data("update", "trades:ETH", sequence)]);
    }
    steps.push(UntilLeft);
    let server = Server::start(vec![Refuse(reply(503, &[], "")), Open(steps)]).await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    let mut sequences = Vec::new();
    while sequences.len() < 20 {
        let Ok(message) = timeout(Duration::from_millis(1), stream.next_message()).await else {
            continue;
        };
        match message.unwrap().unwrap() {
            StreamMessage::TradesSnapshot(data) | StreamMessage::TradesUpdate(data) => {
                sequences.push(data.sequence);
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(sequences.into_iter().eq(0..20));
    drop(stream);
    server.done().await;
}

#[tokio::test]
async fn dropping_the_stream_stops_it() {
    // While it reads, also from another task.
    let server = Server::start(vec![Open(vec![subscribe("1", "trades", "ETH"), UntilLeft])]).await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    let task = tokio::spawn(async move { stream.next_message().await.map(|_| ()) });
    sleep(Duration::from_millis(50)).await;
    task.abort();
    server.done().await;

    // While it waits to connect again.
    let busy = || refusal(503, "unavailable", true, json!(100));
    let server = Server::start(vec![
        Open(vec![subscribe("1", "trades", "ETH")]),
        busy(),
        busy(),
    ])
    .await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    assert_eq!(told(&mut stream).await, "disconnected");
    assert_eq!(told(&mut stream).await, "disconnected");
    silent(&mut stream).await;
    drop(stream);
    let mut script = pin!(server.script);
    let more = timeout(Duration::from_millis(200), script.as_mut()).await;
    assert!(more.is_err(), "another connection came");
    script.abort();
}

#[tokio::test]
async fn no_text_shows_the_key() {
    let server = Server::start(vec![
        Open(vec![subscribe("1", "trades", "ETH"), Close(1012)]),
        Open(vec![subscribe("1", "trades", "ETH")]),
        refusal(503, "unavailable", true, json!(1)),
        Open(vec![subscribe("1", "trades", "ETH"), Close(4401)]),
    ])
    .await;
    let mut stream = server.follow([Subscription::trades("ETH")]);
    let mut shown = format!("{stream:?}");
    for _ in 0..3 {
        let (error, _) = lost(&mut stream).await;
        shown += &format!("{error} {error:?} {stream:?}");
    }
    let error = next(&mut stream).await.unwrap_err();
    shown += &format!("{error} {error:?} {stream:?} {:?}", Channel::Trades);
    assert!(!shown.contains(SECRET), "{shown}");
    server.done().await;
}

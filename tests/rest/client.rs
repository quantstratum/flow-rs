//! Deadlines, retries, limits, wrong arguments and the secrecy of the key.

use std::io::Write;
use std::time::{Duration, Instant};

use crate::support::{Reply, SECRET, Server, reply};
use flate2::Compression;
use flate2::write::GzEncoder;
use quantstratum_flow::{ApiError, ApiKey, Error, FlowClient, RetryPolicy};
use serde_json::{Value, json};

const FAST: RetryPolicy = RetryPolicy {
    attempts: 3,
    base: Duration::ZERO,
    cap: Duration::ZERO,
};
const MARKETS: &str = r#"{"meta":{"request_id":"r","generated_ms":1,"source":"recorded",
    "calculation":null},"catalog_ms":1,"markets":[]}"#;

fn page(next: Value) -> Reply {
    let body = json!({
        "meta": {"request_id": "r", "generated_ms": 1, "source": "recorded", "calculation": null},
        "market": "ETH",
        "window": {"from_ms": 1, "to_ms": 2},
        "coverage": {"dataset": "trades", "complete": true, "through_ms": null, "gaps": []},
        "trades": [],
        "page": {"next": next},
    });
    reply(200, &[], body.to_string())
}

fn flow_error(code: &str, retryable: bool, retry_after_ms: Value) -> String {
    json!({"request_id": "r", "error": {
        "code": code, "message": "m", "retryable": retryable,
        "retry_after_ms": retry_after_ms, "details": {"reset_ms": 5},
    }})
    .to_string()
}

fn gzip(body: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(body).unwrap();
    encoder.finish().unwrap()
}

fn api(error: Error) -> ApiError {
    match error {
        Error::Api(error) => *error,
        _ => panic!("{error:?}"),
    }
}

/// Ask for the markets with fast retries. Gives the failure and how many requests arrived.
async fn failure(replies: Vec<Reply>) -> (Error, usize) {
    let server = Server::start(replies).await;
    let flow = server
        .builder()
        .retry(FAST)
        .max_body_bytes(1_000)
        .build()
        .unwrap();
    let error = flow.markets().await.unwrap_err();
    (error, server.requests().len())
}

#[tokio::test]
async fn the_key_goes_only_in_the_header() {
    let server = Server::start(vec![reply(200, &[], MARKETS)]).await;
    let flow = server.builder().build().unwrap();
    flow.markets_with_delisted().await.unwrap();
    let sent = &server.requests()[0];
    assert_eq!(sent.target, "/api/v1/markets?delisted=true");
    assert_eq!(sent.headers["authorization"], format!("Bearer {SECRET}"));
    assert_eq!(sent.headers["accept-encoding"], "gzip");
    let with_key = sent.headers.values().filter(|value| value.contains(SECRET));
    assert_eq!(with_key.count(), 1);
}

#[tokio::test]
async fn nothing_shows_the_key() {
    let key = ApiKey::new(SECRET).unwrap();
    let builder = FlowClient::builder(key.clone());
    let flow = builder.clone().build().unwrap();
    let mut shown = format!("{key:?} {builder:?} {flow:?} {:?}", flow.coverage("ETH"));
    shown += &format!("{:?} {:?}", flow.trades("ETH"), flow.trades("ETH").pages());
    let cut = Reply::Send(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{".to_vec());
    for answer in [
        Reply::Send(vec![]),
        cut,
        reply(401, &[], ""),
        reply(200, &[], "{}"),
    ] {
        let (error, _) = failure(vec![answer]).await;
        shown += &format!("{error} {error:?}");
    }
    assert!(!shown.contains(SECRET), "{shown}");
}

#[test]
fn a_broken_key_is_refused_without_showing_it() {
    for secret in [
        "",
        "secret\r\nX: y",
        "secret key",
        "secret\u{e9}",
        "secret\u{7f}",
    ] {
        let error = ApiKey::new(secret).unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(_)));
        assert!(!format!("{error} {error:?}").contains("secret"));
    }
}

#[test]
fn an_unsafe_base_address_is_refused() {
    let build = |url: &str| {
        FlowClient::builder(ApiKey::new(SECRET).unwrap())
            .base_url(url)
            .build()
    };
    for url in [
        "http://flow.test",
        "http://localhost.flow.test",
        "ftp://flow.test",
        "https://a:b@flow.test",
        "https://flow.test?k=1",
        "https://flow.test#k",
        "flow.test",
    ] {
        assert!(
            matches!(build(url), Err(Error::InvalidArgument(_))),
            "{url}"
        );
    }
    for url in [
        "https://flow.test",
        "http://localhost:1",
        "http://127.0.0.1",
        "http://[::1]:1",
    ] {
        assert!(build(url).is_ok(), "{url}");
    }
}

#[tokio::test]
async fn a_passing_failure_is_tried_again() {
    for status in [429, 502, 503, 504] {
        let server = Server::start(vec![reply(status, &[], ""), reply(200, &[], MARKETS)]).await;
        let flow = server.builder().retry(FAST).build().unwrap();
        flow.markets().await.unwrap();
        assert_eq!(server.requests().len(), 2);
    }
}

#[tokio::test]
async fn any_other_status_is_an_error_at_once() {
    for status in [204, 400, 401, 403, 404, 410, 413, 500] {
        let (error, requests) = failure(vec![reply(status, &[("X-Request-Id", "r7")], "")]).await;
        let error = api(error);
        assert_eq!(
            (error.status, error.retryable, requests),
            (status, false, 1)
        );
        assert_eq!(
            (error.code, error.request_id.as_deref()),
            (None, Some("r7"))
        );
    }
}

#[tokio::test]
async fn a_redirect_is_not_followed() {
    let elsewhere = Server::start(vec![reply(200, &[], MARKETS)]).await;
    for status in [301, 302, 303, 307, 308] {
        let (error, requests) =
            failure(vec![reply(status, &[("Location", &elsewhere.base)], "")]).await;
        assert_eq!((api(error).status, requests), (status, 1));
    }
    assert!(elsewhere.requests().is_empty());
}

#[tokio::test]
async fn attempts_are_bounded() {
    let (error, requests) = failure(vec![Reply::Send(vec![])]).await;
    assert!(matches!(error, Error::Transport(_)));
    assert_eq!(requests, 3);
}

#[tokio::test]
async fn a_cut_or_broken_body_is_tried_again_and_a_wrong_one_is_not() {
    let cut = Reply::Send(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{".to_vec());
    let (error, requests) = failure(vec![cut]).await;
    assert!(matches!(error, Error::Transport(_)), "{error:?}");
    assert_eq!(requests, 3);

    let zipped = [("Content-Encoding", "gzip")];
    let mut cut_gzip = gzip(MARKETS.as_bytes());
    cut_gzip.truncate(40);
    let cases = [
        (reply(200, &[], "<html>"), true, "JSON"),
        (reply(200, &zipped, cut_gzip), true, "JSON"),
        (reply(200, &zipped, "not gzip at all"), false, "encoding"),
        (reply(200, &[], " ".repeat(1_001)), false, "exceeds"),
        (
            reply(200, &zipped, gzip(&[b' '; 100_000])),
            false,
            "exceeds",
        ),
        (reply(200, &[], r#"{"meta": {}}"#), false, "meta.request_id"),
    ];
    for (answer, again, text) in cases {
        let (error, requests) = failure(vec![answer]).await;
        let Error::Protocol {
            message, retryable, ..
        } = error
        else {
            panic!("{error:?}");
        };
        assert!(message.contains(text), "{message}");
        assert_eq!(
            (retryable, requests),
            (again, if again { 3 } else { 1 }),
            "{message}"
        );
    }
}

#[tokio::test]
async fn a_compressed_answer_is_read() {
    let body = gzip(MARKETS.as_bytes());
    let server = Server::start(vec![reply(200, &[("Content-Encoding", "gzip")], body)]).await;
    let list = server.builder().build().unwrap().markets().await.unwrap();
    assert_eq!(list.catalog_ms, 1);
    assert_eq!(list.limits.rate_limit, None);
}

#[tokio::test]
async fn a_wait_past_the_deadline_gives_the_reason_at_once() {
    for wait in ["3600", "Fri, 31 Dec 2100 00:00:00 GMT"] {
        let (error, requests) = failure(vec![reply(429, &[("Retry-After", wait)], "")]).await;
        assert!(api(error).retry_after_ms.unwrap() >= 3_600_000);
        assert_eq!(requests, 1);
    }
}

#[tokio::test]
async fn retry_after_is_respected() {
    let busy = reply(503, &[("Retry-After", "1")], "");
    let server = Server::start(vec![busy, reply(200, &[], MARKETS)]).await;
    let start = Instant::now();
    let flow = server.builder().retry(FAST).build().unwrap();
    flow.markets().await.unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1));
}

#[tokio::test]
async fn the_delay_of_the_body_wins_over_the_header() {
    let body = flow_error("rate_limited", true, json!(1));
    let busy = reply(429, &[("Retry-After", "3600")], body);
    let server = Server::start(vec![busy, reply(200, &[], MARKETS)]).await;
    server.builder().build().unwrap().markets().await.unwrap();
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn the_body_decides_that_an_error_is_final() {
    let body = flow_error("quota_exceeded", false, Value::Null);
    let (error, requests) = failure(vec![reply(429, &[("X-Quota-Remaining", "0")], body)]).await;
    let error = api(error);
    assert_eq!(requests, 1);
    assert_eq!(Value::Object(error.details), json!({"reset_ms": 5}));
    assert_eq!(error.limits.quota_remaining, Some(0));
}

#[tokio::test]
async fn the_deadline_covers_a_request_and_its_retries() {
    let deadline = Duration::from_millis(300);
    let busy = reply(503, &[], "");
    for replies in [vec![Reply::Hang], vec![busy, Reply::Hang]] {
        let server = Server::start(replies.clone()).await;
        let flow = server
            .builder()
            .retry(FAST)
            .deadline(deadline)
            .build()
            .unwrap();
        let start = Instant::now();
        let error = flow.markets().await.unwrap_err();
        assert!(matches!(error, Error::DeadlineExceeded(_)), "{error:?}");
        assert!(start.elapsed() >= deadline);
        assert_eq!(server.requests().len(), replies.len());
        server.left.notified().await;
    }
}

#[tokio::test]
async fn dropping_a_read_cancels_its_request() {
    let server = Server::start(vec![Reply::Hang]).await;
    let flow = server.builder().build().unwrap();
    let read = tokio::spawn(async move { flow.markets().await });
    server.arrived.notified().await;
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    let left = tokio::time::timeout(Duration::from_secs(5), server.left.notified());
    left.await.expect("the connection must close");
}

#[tokio::test]
async fn dropping_a_read_cancels_its_wait() {
    let server = Server::start(vec![reply(503, &[("Retry-After", "1")], "")]).await;
    let flow = server.builder().build().unwrap();
    let read = tokio::time::timeout(Duration::from_millis(500), flow.markets());
    assert!(read.await.is_err());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn pages_keep_the_parameters_and_end_only_with_null() {
    let long = "c".repeat(600);
    let replies = vec![page(json!("c1")), page(json!(long)), page(Value::Null)];
    let server = Server::start(replies).await;
    let flow = server.builder().build().unwrap();
    let mut pages = flow.trades("xyz:NVDA").from_ms(1).to_ms(2).limit(3).pages();
    let mut count = 0;
    while pages.next_page().await.unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 3);
    assert!(pages.next_page().await.unwrap().is_none());
    let same = "/api/v1/history/trades?market=xyz%3ANVDA&from=1&to=2&limit=3";
    let targets: Vec<_> = server
        .requests()
        .into_iter()
        .map(|sent| sent.target)
        .collect();
    let expected = [
        same.to_owned(),
        format!("{same}&cursor=c1"),
        format!("{same}&cursor={long}"),
    ];
    assert_eq!(targets, expected);
}

#[tokio::test]
async fn a_repeated_cursor_stops_the_pages() {
    let server = Server::start(vec![page(json!("c1"))]).await;
    let flow = server.builder().build().unwrap();
    for (request, requests) in [
        (flow.trades("ETH"), 2),
        (flow.trades("ETH").cursor("c1"), 3),
    ] {
        let mut pages = request.pages();
        let error = loop {
            match pages.next_page().await {
                Ok(page) => assert!(page.is_some()),
                Err(error) => break error,
            }
        };
        assert!(error.to_string().contains("cursor"));
        assert!(pages.next_page().await.is_err());
        assert_eq!(server.requests().len(), requests);
    }
}

#[tokio::test]
async fn an_expired_cursor_does_not_start_again() {
    let expired = reply(410, &[], flow_error("cursor_expired", false, Value::Null));
    let server = Server::start(vec![page(json!("c1")), expired]).await;
    let mut pages = server.builder().build().unwrap().trades("ETH").pages();
    pages.next_page().await.unwrap();
    for requests in [2, 3] {
        let error = api(pages.next_page().await.unwrap_err());
        assert_eq!(error.code.as_deref(), Some("cursor_expired"));
        let sent = server.requests();
        assert_eq!(sent.len(), requests);
        assert_eq!(sent[requests - 1].query()["cursor"], "c1");
    }
}

#[tokio::test]
async fn an_event_id_is_one_segment() {
    let server = Server::start(vec![reply(200, &[], "{}")]).await;
    let flow = server.builder().build().unwrap();
    for id in ["a/b?c", "a\t%2e#"] {
        assert!(matches!(flow.event(id).await, Err(Error::Protocol { .. })));
    }
    let long = "a".repeat(97);
    for id in ["", ".", "..", &long] {
        assert!(matches!(
            flow.event(id).await,
            Err(Error::InvalidArgument(_))
        ));
    }
    let targets: Vec<_> = server
        .requests()
        .into_iter()
        .map(|sent| sent.target)
        .collect();
    assert_eq!(
        targets,
        ["/api/v1/events/a%2Fb%3Fc", "/api/v1/events/a%09%252e%23"]
    );
}

#[tokio::test]
async fn wrong_arguments_do_not_reach_the_service() {
    let server = Server::start(vec![page(Value::Null)]).await;
    let flow = server.builder().build().unwrap();
    let long = "é".repeat(65);
    let wrong = [
        (flow.trades(""), "market"),
        (flow.trades(long), "market"),
        (flow.trades("ETH").from_ms(2).to_ms(2), "before"),
        (flow.trades("ETH").from_ms(1 << 53), "from_ms"),
        (flow.trades("ETH").to_ms(1 << 53), "to_ms"),
        (flow.trades("ETH").limit(0), "limit"),
        (flow.trades("ETH").cursor(""), "cursor"),
    ];
    for (request, text) in wrong {
        for error in [
            request.page().await.unwrap_err(),
            request.clone().pages().next_page().await.unwrap_err(),
        ] {
            assert!(matches!(error, Error::InvalidArgument(_)));
            assert!(error.to_string().contains(text), "{error}");
        }
    }
    assert!(flow.candles("ETH", "").page().await.is_err());
    assert!(flow.events().kind("").page().await.is_err());
    assert!(
        flow.coverage("ETH")
            .from_ms(3)
            .to_ms(2)
            .send()
            .await
            .is_err()
    );
    assert!(server.requests().is_empty());

    flow.trades("é".repeat(64)).page().await.unwrap();
    assert_eq!(server.requests().len(), 1);
}

#[test]
fn settings_of_zero_are_refused() {
    let builder = || FlowClient::builder(ApiKey::new(SECRET).unwrap());
    let none = RetryPolicy {
        attempts: 0,
        ..RetryPolicy::default()
    };
    assert!(builder().deadline(Duration::ZERO).build().is_err());
    assert!(builder().max_body_bytes(0).build().is_err());
    assert!(builder().retry(none).build().is_err());
}

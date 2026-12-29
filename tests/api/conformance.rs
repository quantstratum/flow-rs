//! Every REST example of the contract, through the public client. `CONTRACT` names its commit.
//!
//! `stream-*.json` is read in `stream.rs`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::support::{Reply, SECRET, Server};
use quantstratum_flow::{
    CoverageReport, Error, EventAnswer, FlowClient, ListRequest, MarketList, Page, RetryPolicy,
};
use serde_json::{Map, Value, json};

pub fn examples(prefix: &str) -> Vec<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut paths: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| name(path).starts_with(prefix))
        .collect();
    paths.sort();
    paths
}

pub fn name(path: &Path) -> String {
    path.file_name().unwrap().to_string_lossy().into_owned()
}

pub fn read(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// What an example can look at in a correct answer.
struct Seen {
    rows: Option<usize>,
    end: Option<bool>,
    complete: Option<bool>,
    gaps: Option<usize>,
    quota_reset_ms: Option<u64>,
    values: BTreeMap<String, Value>,
}

impl Seen {
    fn page<T>(page: &Page<T>) -> Self {
        let reasons = page.coverage.gaps.iter().enumerate();
        Self {
            rows: Some(page.rows.len()),
            end: Some(page.next_cursor.is_none()),
            complete: Some(page.coverage.complete),
            gaps: Some(page.coverage.gaps.len()),
            quota_reset_ms: page.limits.quota_reset_ms,
            values: reasons
                .map(|(index, gap)| (format!("coverage.gaps.{index}.reason"), json!(gap.reason)))
                .collect(),
        }
    }

    fn other(rows: Option<usize>, quota_reset_ms: Option<u64>) -> Self {
        Self {
            rows,
            end: None,
            complete: None,
            gaps: None,
            quota_reset_ms,
            values: BTreeMap::new(),
        }
    }
}

impl From<MarketList> for Seen {
    fn from(list: MarketList) -> Self {
        Self::other(Some(list.markets.len()), list.limits.quota_reset_ms)
    }
}

impl From<CoverageReport> for Seen {
    fn from(report: CoverageReport) -> Self {
        Self::other(Some(report.datasets.len()), report.limits.quota_reset_ms)
    }
}

impl From<EventAnswer> for Seen {
    fn from(answer: EventAnswer) -> Self {
        Self::other(None, answer.limits.quota_reset_ms)
    }
}

fn string(value: impl ToString) -> Value {
    Value::String(value.to_string())
}

/// Read the list with the parameters of the example. With `all`, read every page.
async fn list<T>(
    mut request: ListRequest<T>,
    query: &Map<String, Value>,
    all: bool,
    values: fn(&T) -> Vec<(&'static str, Value)>,
) -> Result<Seen, Error> {
    for (name, value) in query {
        request = match name.as_str() {
            "market" | "interval" | "kind" => request,
            "from" => request.from_ms(value.as_u64().unwrap()),
            "to" => request.to_ms(value.as_u64().unwrap()),
            "limit" => request.limit(u32::try_from(value.as_u64().unwrap()).unwrap()),
            "cursor" => request.cursor(value.as_str().unwrap()),
            _ => panic!("unknown parameter {name}"),
        };
    }
    if all {
        let mut pages = request.clone().pages();
        let mut count = 0;
        while pages.next_page().await?.is_some() {
            count += 1;
        }
        assert_eq!(count, 2);
    }
    // The pages come first, so that the first two requests are theirs.
    let page = request.page().await?;
    let mut seen = Seen::page(&page);
    for (index, row) in page.rows.iter().enumerate() {
        for (field, value) in values(row) {
            seen.values.insert(format!("{index}.{field}"), value);
        }
    }
    Ok(seen)
}

async fn call(flow: &FlowClient, request: &Value, all: bool) -> Result<Seen, Error> {
    let query = request["query"].as_object().unwrap();
    let text = |name: &str| query.get(name).and_then(Value::as_str).unwrap_or_default();
    let market = text("market");
    let path = request["path"].as_str().unwrap();
    if let Some(id) = path.strip_prefix("/events/") {
        return flow.event(id).await.map(Seen::from);
    }
    match path {
        "/markets" => flow.markets().await.map(Seen::from),
        "/coverage" => flow.coverage(market).send().await.map(Seen::from),
        "/history/trades" => {
            list(flow.trades(market), query, all, |row| {
                vec![
                    ("trade_id", json!(row.trade_id)),
                    ("side", json!(row.side)),
                    ("price", string(row.price)),
                    ("size", string(row.size)),
                ]
            })
            .await
        }
        "/history/book" => list(flow.books(market), query, all, |_| vec![]).await,
        "/history/contexts" => {
            list(flow.contexts(market), query, all, |row| {
                vec![
                    (
                        "funding_hourly",
                        row.funding_hourly.map_or(Value::Null, string),
                    ),
                    ("volume_24h", row.volume_24h.map_or(Value::Null, string)),
                ]
            })
            .await
        }
        "/history/candles" => {
            list(
                flow.candles(market, text("interval")),
                query,
                all,
                |_| vec![],
            )
            .await
        }
        "/history/funding" => {
            list(flow.funding(market), query, all, |row| {
                vec![("rate_hourly", string(row.rate_hourly))]
            })
            .await
        }
        "/events" => {
            let mut events = flow.events();
            if query.contains_key("market") {
                events = events.market(market);
            }
            if query.contains_key("kind") {
                events = events.kind(text("kind"));
            }
            list(events, query, all, |_| vec![]).await
        }
        _ => panic!("unknown operation {path}"),
    }
}

fn reply(response: &Value) -> Reply {
    let headers: Vec<_> = response["headers"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str().unwrap()))
        .collect();
    let status = u16::try_from(response["status"].as_u64().unwrap()).unwrap();
    crate::support::reply(status, &headers, response["body"].as_str().unwrap())
}

fn strings(query: &Value) -> BTreeMap<String, String> {
    let text = |value: &Value| {
        value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_owned)
    };
    let query = query.as_object().unwrap().iter();
    query
        .map(|(name, value)| (name.clone(), text(value)))
        .collect()
}

/// Compare every key of `expected`. An unknown one fails.
fn check(result: Result<Seen, Error>, expected: &Value, example: &str) {
    let keys = expected.as_object().unwrap().iter();
    let keys =
        keys.filter(|(key, _)| !["next_query", "attempts", "waits_ms"].contains(&key.as_str()));
    match result {
        Ok(seen) => {
            assert_eq!(seen.quota_reset_ms, Some(1_798_416_000_000), "{example}");
            for (key, value) in keys {
                let found = match key.as_str() {
                    "result" => json!("ok"),
                    "rows" => json!(seen.rows),
                    "end" => json!(seen.end),
                    "complete" => json!(seen.complete),
                    "gaps" => json!(seen.gaps),
                    "values" => {
                        for (path, value) in value.as_object().unwrap() {
                            let row = path.split_once('.').unwrap().1;
                            let found = seen.values.get(path).or(seen.values.get(row));
                            assert_eq!(found, Some(value), "{example} {path}");
                        }
                        continue;
                    }
                    _ => panic!("{example}: unknown key {key}"),
                };
                assert_eq!(&found, value, "{example} {key}");
            }
        }
        Err(error) => {
            let (status, code, retryable, retry_after_ms) = match &error {
                Error::Api(e) => (e.status, e.code.clone(), e.retryable, e.retry_after_ms),
                Error::Protocol { retryable, .. } => (200, None, *retryable, None),
                _ => panic!("{example}: {error:?}"),
            };
            for (key, value) in keys {
                let found = match key.as_str() {
                    "result" => json!("error"),
                    "status" => json!(status),
                    "code" => json!(code),
                    "retryable" => json!(retryable),
                    "retry_after_ms" => json!(retry_after_ms),
                    _ => panic!("{example}: unknown key {key}"),
                };
                assert_eq!(&found, value, "{example} {key}");
            }
        }
    }
}

#[tokio::test]
async fn every_rest_example() {
    let paths = examples("rest-");
    assert_eq!(paths.len(), 41);
    for path in paths {
        let example = name(&path);
        let case = read(&path);
        let (request, expected) = (&case["request"], &case["expected"]);
        let mut replies = vec![reply(&case["response"])];
        let next = expected.get("next_query");
        if next.is_some() {
            let mut last: Value =
                serde_json::from_str(case["response"]["body"].as_str().unwrap()).unwrap();
            last["page"]["next"] = Value::Null;
            let mut response = case["response"].clone();
            response["body"] = Value::String(last.to_string());
            replies.push(reply(&response));
            replies.push(reply(&case["response"]));
        }
        let server = Server::start(replies).await;
        let once = RetryPolicy {
            attempts: 1,
            ..RetryPolicy::default()
        };
        let flow = server.builder().retry(once).build().unwrap();
        check(
            call(&flow, request, next.is_some()).await,
            expected,
            &example,
        );

        let sent = server.requests();
        assert_eq!(sent.len(), if next.is_some() { 3 } else { 1 }, "{example}");
        assert_eq!(sent[0].method, request["method"], "{example}");
        let path = format!("/api/v1{}", request["path"].as_str().unwrap());
        assert_eq!(sent[0].path(), path, "{example}");
        assert_eq!(sent[0].query(), strings(&request["query"]), "{example}");
        assert_eq!(sent[0].headers["authorization"], format!("Bearer {SECRET}"));
        if let Some(next) = next {
            assert_eq!(sent[1].query(), strings(next), "{example}");
        }
        if let Some(targets) = request.get("targets") {
            let target = sent[0].target.strip_prefix("/api/v1").unwrap();
            assert!(
                targets.as_array().unwrap().contains(&json!(target)),
                "{example}"
            );
        }
    }
}

#[tokio::test]
async fn the_kinds_that_were_not_examined() {
    let path = examples("rest-events-kind-not-examined").remove(0);
    let response = read(&path)["response"].clone();
    let whole: Value = serde_json::from_str(response["body"].as_str().unwrap()).unwrap();
    for (listed, count) in [("one", Some(1)), ("none", Some(0)), ("absent", None)] {
        let mut body = whole.clone();
        let coverage = body["coverage"].as_object_mut().unwrap();
        match listed {
            "none" => drop(coverage.insert("not_examined".to_owned(), json!([]))),
            "absent" => drop(coverage.remove("not_examined")),
            _ => {}
        }
        let mut response = response.clone();
        response["body"] = Value::String(body.to_string());
        let server = Server::start(vec![reply(&response)]).await;
        let flow = server.builder().build().unwrap();
        let request = flow.events().market("SOL").kind("depth-shock");
        let found = request.page().await.unwrap().coverage.not_examined;
        assert_eq!(found.as_ref().map(Vec::len), count, "{listed}");
        for one in found.iter().flatten() {
            assert_eq!(one.kind, "depth-shock");
            assert_eq!(one.from_ms, 1_798_286_400_000);
            assert_eq!(one.to_ms, 1_798_372_800_000);
            assert_eq!(one.reason, "not_applied");
        }
    }
}

#[tokio::test]
async fn every_retry_example() {
    let paths = examples("retry-");
    assert_eq!(paths.len(), 2);
    for path in paths {
        let example = name(&path);
        let case = read(&path);
        let (request, expected) = (&case["request"], &case["expected"]);
        let server = Server::start(
            case["responses"]
                .as_array()
                .unwrap()
                .iter()
                .map(reply)
                .collect(),
        )
        .await;
        let flow = server.builder().build().unwrap();
        check(call(&flow, request, false).await, expected, &example);

        let sent = server.requests();
        assert_eq!(json!(sent.len()), expected["attempts"], "{example}");
        let waits = expected["waits_ms"].as_array().unwrap();
        assert_eq!(waits.len(), sent.len() - 1, "{example}");
        for (pair, least) in sent.windows(2).zip(waits) {
            assert_eq!(pair[1].query(), strings(&request["query"]), "{example}");
            let wait = pair[1].at - pair[0].at;
            assert!(
                wait.as_millis() >= u128::from(least.as_u64().unwrap()),
                "{example}"
            );
        }
    }
}

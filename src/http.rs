//! HTTP reads with a deadline, bounded retries and a key that is never shown.

use std::time::{Duration, SystemTime};
use std::{fmt, io};

use reqwest::header::{
    ACCEPT, AUTHORIZATION, AsHeaderName, CONNECTION, HeaderMap, HeaderValue, RETRY_AFTER,
    SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE,
};
use reqwest::redirect::Policy;
use reqwest::{Client, Response, StatusCode, Upgraded, Url};
use serde_json::{Map, Value};
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::handshake::client::generate_key;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

use crate::decode::{Fields, Read, decode_json};
use crate::error::{ApiError, Error, Limits, Result, StreamError};

/// A key. Its debug form is always redacted.
#[derive(Clone)]
pub struct ApiKey(HeaderValue);

impl ApiKey {
    /// Take a key of visible ASCII without spaces.
    ///
    /// # Errors
    ///
    /// `Error::InvalidArgument` for any other text. The message does not have it.
    pub fn new(secret: &str) -> Result<Self> {
        let wrong =
            || Error::InvalidArgument("the key must be visible ASCII without spaces".to_owned());
        if secret.is_empty() || !secret.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(wrong());
        }
        let mut header = HeaderValue::from_str(&format!("Bearer {secret}")).map_err(|_| wrong())?;
        header.set_sensitive(true);
        Ok(Self(header))
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(redacted)")
    }
}

/// Attempts in total and the bounds of the random wait between them.
///
/// The wait that the service asks for wins over the random one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts in total, the first one included. At least 1.
    pub attempts: u32,
    /// The shortest wait.
    pub base: Duration,
    /// The longest wait.
    pub cap: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempts: 4,
            base: Duration::from_millis(500),
            cap: Duration::from_secs(30),
        }
    }
}

impl RetryPolicy {
    /// A random wait after the attempt with this number, counted from 1.
    pub(crate) fn wait(&self, attempt: u32) -> Duration {
        let low = self.base.min(self.cap);
        let high = self
            .base
            .saturating_mul(2_u32.saturating_pow(attempt))
            .min(self.cap);
        low + (high - low).mul_f64(fastrand::f64())
    }
}

/// A correct answer, decoded but not read yet.
pub(crate) struct Answer {
    pub(crate) body: Value,
    pub(crate) limits: Limits,
}

pub(crate) struct HttpClient {
    client: Client,
    base: String,
    deadline: Duration,
    retry: RetryPolicy,
    max_body_bytes: usize,
}

impl HttpClient {
    pub(crate) fn new(
        base_url: &str,
        key: ApiKey,
        deadline: Duration,
        retry: RetryPolicy,
        max_body_bytes: usize,
    ) -> Result<Self> {
        let url = safe_base(base_url).map_err(|why| Error::InvalidArgument(why.to_owned()))?;
        if deadline.is_zero() || max_body_bytes == 0 || retry.attempts == 0 {
            return Err(Error::InvalidArgument(
                "the deadline, the size limit and the attempts must be positive".to_owned(),
            ));
        }
        let headers = HeaderMap::from_iter([
            (AUTHORIZATION, key.0),
            (ACCEPT, HeaderValue::from_static("application/json")),
        ]);
        // A redirect is not followed: the key must not reach another host.
        // The stream starts as an upgrade, which only HTTP/1.1 has.
        let mut builder = Client::builder()
            .http1_only()
            .default_headers(headers)
            .redirect(Policy::none());
        if url.scheme() == "http" {
            // Without TLS the key must not leave this machine through a proxy.
            builder = builder.no_proxy();
        }
        Ok(Self {
            client: builder.build().map_err(transport)?,
            base: url.as_str().trim_end_matches('/').to_owned(),
            deadline,
            retry,
            max_body_bytes,
        })
    }

    pub(crate) fn deadline(&self) -> Duration {
        self.deadline
    }

    pub(crate) fn retry(&self) -> RetryPolicy {
        self.retry
    }

    pub(crate) fn max_body_bytes(&self) -> usize {
        self.max_body_bytes
    }

    pub(crate) fn base(&self) -> &str {
        &self.base
    }

    fn url(&self, path: &str, query: &[(&str, String)]) -> String {
        let mut url = format!("{}{path}", self.base);
        for (index, (name, value)) in query.iter().enumerate() {
            url.push(if index == 0 { '?' } else { '&' });
            url.push_str(name);
            url.push('=');
            url.push_str(&encode(value));
        }
        url
    }

    /// Read one JSON answer. The deadline covers every attempt and wait.
    pub(crate) async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<Answer> {
        let url = self.url(path, query);
        self.retrying(|| self.once(&url)).await
    }

    /// Open the stream, with the retries and the deadline of a read.
    pub(crate) async fn open_with_retries(&self) -> Result<Upgraded> {
        self.retrying(|| self.open()).await
    }

    async fn retrying<T, F: Future<Output = Result<T>>>(&self, read: impl Fn() -> F) -> Result<T> {
        timeout(self.deadline, self.attempts(read))
            .await
            .unwrap_or(Err(Error::DeadlineExceeded(self.deadline)))
    }

    async fn attempts<T, F: Future<Output = Result<T>>>(&self, read: impl Fn() -> F) -> Result<T> {
        let start = Instant::now();
        let mut attempt = 1;
        loop {
            let failure = match read().await {
                Err(error) if error.retryable() && attempt < self.retry.attempts => error,
                done => return done,
            };
            let wait = failure
                .retry_after()
                .unwrap_or_else(|| self.retry.wait(attempt));
            // The caller learns the real reason now instead of a deadline later.
            if start.elapsed().saturating_add(wait) >= self.deadline {
                return Err(failure);
            }
            sleep(wait).await;
            attempt += 1;
        }
    }

    async fn once(&self, url: &str) -> Result<Answer> {
        let mut response = self.client.get(url).send().await.map_err(transport)?;
        let body = self.body(&mut response).await?;
        if response.status() != StatusCode::OK {
            return Err(refused(&response, &body));
        }
        Ok(Answer {
            body: decode_json(&body)?,
            limits: limits(response.headers()),
        })
    }

    /// Ask once for the stream. A refused opening is an answer as any other error.
    pub(crate) async fn open(&self) -> Result<Upgraded> {
        let key = generate_key();
        let request = self
            .client
            .get(self.url("/stream", &[]))
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_VERSION, "13")
            .header(SEC_WEBSOCKET_KEY, &key);
        let mut response = request.send().await.map_err(transport)?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            let body = self.body(&mut response).await?;
            return Err(refused(&response, &body));
        }
        let accept = header(response.headers(), SEC_WEBSOCKET_ACCEPT);
        if accept != Some(derive_accept_key(key.as_bytes()).as_str()) {
            return Err(Error::protocol("the answer does not open a WebSocket"));
        }
        response.upgrade().await.map_err(transport)
    }

    async fn body(&self, response: &mut Response) -> Result<Vec<u8>> {
        let mut body = Vec::new();
        while let Some(chunk) = next_chunk(response).await? {
            if body.len() + chunk.as_ref().len() > self.max_body_bytes {
                return Err(Error::protocol(format!(
                    "the answer exceeds {} bytes",
                    self.max_body_bytes
                )));
            }
            body.extend_from_slice(chunk.as_ref());
        }
        Ok(body)
    }
}

fn refused(response: &Response, body: &[u8]) -> Error {
    let status = response.status().as_u16();
    Error::Api(Box::new(api_error(status, response.headers(), body)))
}

fn safe_base(text: &str) -> std::result::Result<Url, &'static str> {
    let url = Url::parse(text).map_err(|_| "the base address is not valid")?;
    let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
        return Err("the base address must use https");
    }
    let user = !url.username().is_empty() || url.password().is_some();
    if user || url.query().is_some() || url.fragment().is_some() {
        return Err("the base address must have no user, query or fragment");
    }
    Ok(url)
}

/// Encode all but the characters that never need it.
pub(crate) fn encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn transport(error: reqwest::Error) -> Error {
    Error::Transport(Box::new(error.without_url()))
}

/// reqwest calls every failure of a body a decoding one. The cause tells them apart.
async fn next_chunk(response: &mut Response) -> Result<Option<impl AsRef<[u8]> + use<>>> {
    let error = match response.chunk().await {
        Ok(chunk) => return Ok(chunk),
        Err(error) => error,
    };
    let cause = std::error::Error::source(&error);
    match cause.and_then(|cause| cause.downcast_ref::<io::Error>()) {
        // The compressed data was cut. What there is will not be valid JSON.
        Some(cause) if cause.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
        Some(_) => Err(Error::protocol("the answer has a broken content encoding")),
        None => Err(transport(error)),
    }
}

/// The value of a header that comes once.
fn header(headers: &HeaderMap, name: impl AsHeaderName) -> Option<&str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn whole_number(text: &str, longest: usize) -> Option<u64> {
    let digits = text.len() <= longest && text.bytes().all(|byte| byte.is_ascii_digit());
    text.parse().ok().filter(|_| digits)
}

fn retry_after_ms(headers: &HeaderMap) -> Option<u64> {
    let text = header(headers, RETRY_AFTER)?.trim();
    if let Some(seconds) = whole_number(text, 9) {
        return Some(seconds * 1000);
    }
    let moment = httpdate::parse_http_date(text).ok()?;
    let wait = moment.duration_since(SystemTime::now()).unwrap_or_default();
    u64::try_from(wait.as_millis()).ok()
}

fn limits(headers: &HeaderMap) -> Limits {
    let number = |name: &str| whole_number(header(headers, name)?, 16);
    Limits {
        rate_limit: number("x-ratelimit-limit"),
        rate_remaining: number("x-ratelimit-remaining"),
        rate_reset_s: number("x-ratelimit-reset"),
        quota_limit: number("x-quota-limit"),
        quota_remaining: number("x-quota-remaining"),
        quota_reset_ms: number("x-quota-reset-ms"),
    }
}

fn api_error(status: u16, headers: &HeaderMap, body: &[u8]) -> ApiError {
    let header_ms = retry_after_ms(headers);
    let limits = limits(headers);
    let read = |answer: &Fields<'_>| -> Read<ApiError> {
        let request_id = answer.text("request_id")?;
        let error = answer.child("error", StreamError::read)?;
        Ok(ApiError {
            status,
            code: Some(error.code),
            message: error.message,
            retryable: error.retryable,
            retry_after_ms: error.retry_after_ms.or(header_ms),
            details: error.details,
            request_id: Some(request_id),
            limits,
        })
    };
    let value = decode_json(body).unwrap_or_default();
    Fields::of(&value)
        .and_then(|answer| read(&answer))
        .unwrap_or_else(|_| ApiError {
            status,
            code: None,
            message: "the answer is not an error of Flow".to_owned(),
            // Only without an error of Flow. Otherwise its body decides.
            retryable: matches!(status, 429 | 502 | 503 | 504),
            retry_after_ms: header_ms,
            details: Map::new(),
            request_id: header(headers, "x-request-id").map(str::to_owned),
            limits,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_has_each_value_encoded_once() {
        let http = HttpClient::new(
            "https://flow.test/api/v1/",
            ApiKey::new("test").unwrap(),
            Duration::from_secs(1),
            RetryPolicy::default(),
            1,
        )
        .unwrap();
        let query = [
            ("market", "xyz:NVDA".to_owned()),
            ("cursor", "a+b/c=&é".to_owned()),
        ];
        assert_eq!(
            http.url("/history/trades", &query),
            "https://flow.test/api/v1/history/trades?market=xyz%3ANVDA&cursor=a%2Bb%2Fc%3D%26%C3%A9"
        );
    }

    #[test]
    fn a_wait_grows_within_its_bounds() {
        let policy = RetryPolicy::default();
        for attempt in 1..100 {
            let wait = policy.wait(attempt);
            assert!(wait >= policy.base && wait <= policy.cap);
            assert!(wait <= policy.base.saturating_mul(2_u32.saturating_pow(attempt)));
        }
    }

    #[test]
    fn a_wrong_or_repeated_header_is_none() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-ratelimit-limit", "5"),
            ("x-ratelimit-remaining", "-1"),
            ("x-ratelimit-reset", "+1"),
            ("x-quota-limit", "12345678901234567"),
            ("x-quota-remaining", "7"),
            ("x-quota-remaining", "8"),
            ("x-quota-reset-ms", ""),
        ] {
            headers.append(name, HeaderValue::from_static(value));
        }
        let expected = Limits {
            rate_limit: Some(5),
            ..Limits::default()
        };
        assert_eq!(limits(&headers), expected);
    }

    #[test]
    fn a_retry_after_is_seconds_or_a_date() {
        let read = |text| {
            let headers = HeaderMap::from_iter([(RETRY_AFTER, HeaderValue::from_static(text))]);
            retry_after_ms(&headers)
        };
        assert_eq!(read("3"), Some(3_000));
        assert_eq!(read("Thu, 01 Jan 2015 00:00:00 GMT"), Some(0));
        assert!(read("Fri, 31 Dec 2100 00:00:00 GMT").unwrap() > 3_600_000);
        assert_eq!(read("soon"), None);
        assert_eq!(read("-3"), None);
    }
}

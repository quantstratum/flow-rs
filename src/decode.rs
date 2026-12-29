//! Strict reading of JSON. Unknown fields are ignored; a missing or wrong one is an error.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::decimal::Decimal;
use crate::error::Error;

pub(crate) const MAX_INTEGER: u64 = (1 << 53) - 1;

/// A field that breaks the contract. The path grows on the way out.
#[derive(Debug)]
pub(crate) struct Wrong {
    path: String,
    what: &'static str,
}

impl Wrong {
    fn new(name: &str, what: &'static str) -> Self {
        Self {
            path: name.to_owned(),
            what,
        }
    }

    fn within(mut self, parent: &str) -> Self {
        self.path = format!("{parent}.{}", self.path);
        self
    }
}

impl From<Wrong> for Error {
    fn from(wrong: Wrong) -> Self {
        Self::protocol(format!("{} {}", wrong.path, wrong.what))
    }
}

pub(crate) type Read<T> = Result<T, Wrong>;

pub(crate) fn decode_json(body: &[u8]) -> Result<Value, Error> {
    serde_json::from_slice(body).map_err(|_| Error::Protocol {
        message: "the answer is not valid JSON".to_owned(),
        retryable: true,
    })
}

/// The fields of one JSON object.
pub(crate) struct Fields<'a>(&'a Map<String, Value>);

impl<'a> Fields<'a> {
    pub(crate) fn of(value: &'a Value) -> Read<Self> {
        Self::named("answer", value)
    }

    fn named(name: &str, value: &'a Value) -> Read<Self> {
        value
            .as_object()
            .map(Self)
            .ok_or_else(|| Wrong::new(name, "is not an object"))
    }

    fn get(&self, name: &str) -> Read<&'a Value> {
        self.0
            .get(name)
            .ok_or_else(|| Wrong::new(name, "is missing"))
    }

    fn convert<T>(
        &self,
        name: &str,
        what: &'static str,
        convert: impl FnOnce(&'a Value) -> Option<T>,
    ) -> Read<T> {
        convert(self.get(name)?).ok_or_else(|| Wrong::new(name, what))
    }

    pub(crate) fn text(&self, name: &str) -> Read<String> {
        self.convert(name, "is not a string", |value| {
            value.as_str().map(str::to_owned)
        })
    }

    pub(crate) fn boolean(&self, name: &str) -> Read<bool> {
        self.convert(name, "is not a boolean", Value::as_bool)
    }

    pub(crate) fn integer(&self, name: &str) -> Read<u64> {
        self.convert(name, "is not an integer from 0 to 2^53 - 1", |value| {
            value.as_u64().filter(|number| *number <= MAX_INTEGER)
        })
    }

    pub(crate) fn decimal(&self, name: &str) -> Read<Decimal> {
        self.convert(
            name,
            "is not a decimal string of at most 38 digits",
            |value| value.as_str()?.parse().ok(),
        )
    }

    /// Null is none. A missing field is still an error.
    pub(crate) fn or_null<T>(
        &self,
        name: &str,
        read: impl FnOnce(&Self, &str) -> Read<T>,
    ) -> Read<Option<T>> {
        if self.get(name)?.is_null() {
            return Ok(None);
        }
        read(self, name).map(Some)
    }

    pub(crate) fn child<T>(
        &self,
        name: &str,
        read: impl FnOnce(&Fields<'_>) -> Read<T>,
    ) -> Read<T> {
        let fields = Self::named(name, self.get(name)?)?;
        read(&fields).map_err(|wrong| wrong.within(name))
    }

    pub(crate) fn rows<T>(
        &self,
        name: &str,
        read: impl Fn(&Fields<'_>) -> Read<T>,
    ) -> Read<Vec<T>> {
        let rows = self.convert(name, "is not a list", Value::as_array)?;
        rows.iter()
            .enumerate()
            .map(|(index, row)| {
                Fields::named("row", row)
                    .and_then(|fields| read(&fields))
                    .map_err(|wrong| wrong.within(&format!("{name}.{index}")))
            })
            .collect()
    }

    /// None when the field is not there. Null is still an error.
    pub(crate) fn rows_if_there<T>(
        &self,
        name: &str,
        read: impl Fn(&Fields<'_>) -> Read<T>,
    ) -> Read<Option<Vec<T>>> {
        if self.0.contains_key(name) {
            self.rows(name, read).map(Some)
        } else {
            Ok(None)
        }
    }

    pub(crate) fn map<T>(
        &self,
        name: &str,
        read: impl Fn(&Self, &str) -> Read<T>,
    ) -> Read<BTreeMap<String, T>> {
        let fields = Self::named(name, self.get(name)?)?;
        let keys = fields.0.keys();
        keys.map(|key| Ok((key.clone(), read(&fields, key)?)))
            .collect::<Read<_>>()
            .map_err(|wrong| wrong.within(name))
    }

    pub(crate) fn raw_map(&self, name: &str) -> Read<Map<String, Value>> {
        self.convert(name, "is not an object", |value| value.as_object().cloned())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn message(wrong: Wrong) -> String {
        Error::from(wrong).to_string()
    }

    #[test]
    fn a_decimal_is_only_a_string() {
        for value in [json!(1), json!(1.5), json!(true), json!(null), json!("1e3")] {
            let row = json!({"trades": [{"size": value}]});
            let wrong = Fields(row.as_object().unwrap())
                .rows("trades", |f| f.decimal("size"))
                .unwrap_err();
            assert!(message(wrong).starts_with("trades.0.size is not a decimal"));
        }
    }

    #[test]
    fn anything_but_a_safe_integer_is_refused() {
        for text in [
            "true",
            "-1",
            "9007199254740992",
            "1e400",
            "\"1\"",
            "null",
            "1.0",
            "1e2",
        ] {
            let Ok(row) = decode_json(format!("{{\"count\": {text}}}").as_bytes()) else {
                continue;
            };
            assert!(
                Fields::of(&row).unwrap().integer("count").is_err(),
                "{text}"
            );
        }
        let row = json!({"count": MAX_INTEGER});
        assert_eq!(
            Fields::of(&row).unwrap().integer("count").unwrap(),
            MAX_INTEGER
        );
    }

    #[test]
    fn a_missing_field_is_not_null() {
        let row = json!({"mark": null});
        let fields = Fields::of(&row).unwrap();
        assert!(fields.or_null("mark", Fields::decimal).unwrap().is_none());
        let wrong = fields.or_null("oracle", Fields::decimal).unwrap_err();
        assert_eq!(message(wrong), "oracle is missing");
    }

    #[test]
    fn a_broken_body_can_be_tried_again() {
        let deep = "[".repeat(200_000);
        for body in [
            &b"NaN"[..],
            b"{",
            b"",
            b"{} x",
            b"\"\xff\"",
            deep.as_bytes(),
        ] {
            assert!(decode_json(body).unwrap_err().retryable());
        }
    }
}

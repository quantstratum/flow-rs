//! Exact decimals.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

const MAX_DIGITS: usize = 38;

/// An exact decimal of at most 38 digits: `coefficient / 10^scale`.
///
/// It prints with the digits that it was read with. Two of them are equal when their value is:
/// `2999.10` equals `2999.1`. There is no conversion from a float.
#[derive(Clone, Copy, Debug)]
pub struct Decimal {
    coefficient: i128,
    scale: u32,
}

/// The text is not a plain decimal of at most 38 digits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("not a decimal of at most {MAX_DIGITS} digits")]
pub struct ParseDecimalError;

impl Decimal {
    /// The digits without the point, with the sign.
    #[must_use]
    pub fn coefficient(self) -> i128 {
        self.coefficient
    }

    /// How many digits come after the point.
    #[must_use]
    pub fn scale(self) -> u32 {
        self.scale
    }

    /// True for a zero of any scale.
    #[must_use]
    pub fn is_zero(self) -> bool {
        self.coefficient == 0
    }

    /// The whole part, and the rest in units of 10^-38. Both have the sign of the number.
    fn parts(self) -> (i128, i128) {
        // The scale is below 38, since one digit at least comes before the point.
        let unit = 10_i128.pow(self.scale);
        let rest = self.coefficient % unit * 10_i128.pow(38 - self.scale);
        (self.coefficient / unit, rest)
    }
}

impl FromStr for Decimal {
    type Err = ParseDecimalError;

    fn from_str(text: &str) -> Result<Self, ParseDecimalError> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (whole, fraction) = match digits.split_once('.') {
            Some((_, "")) => return Err(ParseDecimalError),
            Some(parts) => parts,
            None => (digits, ""),
        };
        let leading_zero = whole.len() > 1 && whole.starts_with('0');
        if whole.is_empty() || leading_zero || whole.len() + fraction.len() > MAX_DIGITS {
            return Err(ParseDecimalError);
        }
        let mut coefficient = 0_i128;
        let mut scale = 0;
        for byte in whole.bytes() {
            coefficient = coefficient * 10 + digit(byte)?;
        }
        for byte in fraction.bytes() {
            coefficient = coefficient * 10 + digit(byte)?;
            scale += 1;
        }
        Ok(Self {
            coefficient: if negative { -coefficient } else { coefficient },
            scale,
        })
    }
}

fn digit(byte: u8) -> Result<i128, ParseDecimalError> {
    if byte.is_ascii_digit() {
        Ok(i128::from(byte - b'0'))
    } else {
        Err(ParseDecimalError)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scale = self.scale as usize;
        let mut text = format!("{:0>1$}", self.coefficient.unsigned_abs(), scale + 1);
        if scale > 0 {
            text.insert(text.len() - scale, '.');
        }
        f.pad_integral(self.coefficient >= 0, "", &text)
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for Decimal {}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        self.parts().cmp(&other.parts())
    }
}

impl Hash for Decimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

#[cfg(test)]
mod tests {
    use std::hash::{BuildHasher, RandomState};

    use super::*;

    fn decimal(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    #[test]
    fn a_decimal_keeps_every_digit() {
        let small = format!("0.{}1", "0".repeat(36));
        let large = format!("-{}", "9".repeat(38));
        for text in [
            "0",
            "0.00",
            "605.90",
            "2999.10",
            "-0.0001",
            "123456789012345678.000000000000000001",
            &small,
            &large,
        ] {
            assert_eq!(decimal(text).to_string(), text);
        }
        assert_eq!(format!("{:>8}|", decimal("-1.50")), "   -1.50|");
    }

    #[test]
    fn a_negative_zero_becomes_zero() {
        assert_eq!(decimal("-0").to_string(), "0");
        assert_eq!(decimal("-0.00").to_string(), "0.00");
        assert!(decimal("-0.00").is_zero());
    }

    #[test]
    fn anything_else_is_refused() {
        let long = "1".repeat(39);
        let long_fraction = format!("0.{}", "1".repeat(38));
        for text in [
            "",
            "-",
            " 1",
            "1 ",
            "1\n",
            "+1",
            "--1",
            "01",
            "00.1",
            ".5",
            "1.",
            "-.5",
            "1.2.3",
            "1.-2",
            "1e3",
            "1_000",
            "NaN",
            "\u{661}",
            &long,
            &long_fraction,
        ] {
            assert_eq!(text.parse::<Decimal>(), Err(ParseDecimalError), "{text}");
        }
    }

    #[test]
    fn the_value_decides_equality_order_and_hash() {
        let state = RandomState::new();
        let (a, b) = (decimal("2999.10"), decimal("2999.1"));
        assert_eq!(a, b);
        assert_eq!(state.hash_one(a), state.hash_one(b));
        assert_eq!((b.coefficient(), b.scale()), (29991, 1));

        let small = format!("0.{}1", "0".repeat(36));
        let large = "9".repeat(38);
        let negative = format!("-{large}");
        let sorted = [
            &negative, "-1.5", "-1.05", "-0.5", "0", &small, "0.5", "1.05", "1.5", &large,
        ];
        for pair in sorted.windows(2) {
            assert!(decimal(pair[0]) < decimal(pair[1]), "{pair:?}");
        }
    }
}

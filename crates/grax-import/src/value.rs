//! Typed values from field text.

use grax_core::Value;

use crate::error::clip;
use crate::Reason;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Scalar {
    String,
    Char,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Boolean,
}

impl Scalar {
    pub(crate) fn named(name: &str) -> Result<Self, Reason> {
        Ok(match name {
            "string" => Self::String,
            "char" => Self::Char,
            "byte" => Self::Byte,
            "short" => Self::Short,
            "int" => Self::Int,
            "long" => Self::Long,
            "float" => Self::Float,
            "double" => Self::Double,
            "boolean" => Self::Boolean,
            "point" | "date" | "localtime" | "time" | "localdatetime" | "datetime" | "duration"
            | "vector" => return Err(Reason::UnsupportedType(name.to_owned())),
            _ => return Err(Reason::UnknownType(clip(name))),
        })
    }

    pub(crate) fn parse(self, text: &str) -> Result<Value, Reason> {
        let refuse = |expected| Reason::Value {
            value: clip(text),
            expected,
        };
        let integer = |min: i64, max: i64, expected: &'static str| {
            let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Err(refuse(expected));
            }
            match text.parse::<i64>() {
                Ok(n) if n >= min && n <= max => Ok(Value::Int(n)),
                _ => Err(Reason::Range {
                    value: clip(text),
                    expected,
                }),
            }
        };
        match self {
            Self::String => Ok(Value::Str(text.to_owned())),
            Self::Char => {
                let mut chars = text.chars();
                match (chars.next(), chars.next()) {
                    (Some(_), None) => Ok(Value::Str(text.to_owned())),
                    _ => Err(refuse("a single character")),
                }
            }
            Self::Byte => integer(i8::MIN.into(), i8::MAX.into(), "a byte"),
            Self::Short => integer(i16::MIN.into(), i16::MAX.into(), "a short"),
            Self::Int => integer(i32::MIN.into(), i32::MAX.into(), "an int"),
            Self::Long => integer(i64::MIN, i64::MAX, "a long"),
            Self::Float | Self::Double => match text.parse::<f64>() {
                Ok(x) if x.is_finite() => Ok(Value::Float(x)),
                _ => Err(refuse("a finite number")),
            },
            Self::Boolean => match text {
                "true" => Ok(Value::Bool(true)),
                "false" => Ok(Value::Bool(false)),
                _ => Err(refuse("`true` or `false`")),
            },
        }
    }

    pub(crate) fn parse_array(self, text: &str, delimiter: u8) -> Result<Value, Reason> {
        let elements = text.split(char::from(delimiter)).map(|element| {
            if element.is_empty() {
                Err(Reason::EmptyElement)
            } else {
                self.parse(element)
            }
        });
        elements.collect::<Result<_, _>>().map(Value::List)
    }
}

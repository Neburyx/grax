//! Logical codecs at the backend-neutral storage boundary.

/// The finite logical representations used by persisted Grax families.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Codec {
    U32,
    U64,
    Utf8,
    Unit,
    Fixed8,
    Fixed12,
    Fixed13,
    Fixed20,
    Fixed28,
    Bytes,
}

/// A typed logical value supplied to an encoder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LogicalValue<'a> {
    U32(u32),
    U64(u64),
    Utf8(&'a str),
    Unit,
    Bytes(&'a [u8]),
}

/// Encoded bytes that either borrow their input or live inline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EncodedValue<'a> {
    U32([u8; 4]),
    U64([u8; 8]),
    Borrowed(&'a [u8]),
    Unit,
}

impl EncodedValue<'_> {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        match self {
            Self::U32(value) => value,
            Self::U64(value) => value,
            Self::Borrowed(value) => value,
            Self::Unit => &[],
        }
    }
}

/// A decoded logical value borrowing the producer's bytes when possible.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DecodedValue<'a> {
    U32(u32),
    U64(u64),
    Utf8(&'a str),
    Unit,
    Bytes(&'a [u8]),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LogicalKind {
    U32,
    U64,
    Utf8,
    Unit,
    Bytes,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CodecError {
    WrongKind {
        codec: Codec,
        actual: LogicalKind,
    },
    InvalidWidth {
        codec: Codec,
        expected: usize,
        actual: usize,
    },
    InvalidUtf8,
}

impl LogicalValue<'_> {
    const fn kind(self) -> LogicalKind {
        match self {
            Self::U32(_) => LogicalKind::U32,
            Self::U64(_) => LogicalKind::U64,
            Self::Utf8(_) => LogicalKind::Utf8,
            Self::Unit => LogicalKind::Unit,
            Self::Bytes(_) => LogicalKind::Bytes,
        }
    }
}

const _: () = {
    let vocabulary = [
        LogicalValue::U32(0),
        LogicalValue::U64(0),
        LogicalValue::Utf8(""),
        LogicalValue::Unit,
        LogicalValue::Bytes(&[]),
    ];
    let mut index = 0;
    while index < vocabulary.len() {
        let _ = vocabulary[index].kind();
        index += 1;
    }
};

impl Codec {
    pub(crate) fn encode<'a>(
        self,
        value: LogicalValue<'a>,
    ) -> Result<EncodedValue<'a>, CodecError> {
        match (self, value) {
            (Self::U32, LogicalValue::U32(value)) => Ok(EncodedValue::U32(value.to_be_bytes())),
            (Self::U64, LogicalValue::U64(value)) => Ok(EncodedValue::U64(value.to_be_bytes())),
            (Self::Utf8, LogicalValue::Utf8(value)) => Ok(EncodedValue::Borrowed(value.as_bytes())),
            (Self::Unit, LogicalValue::Unit) => Ok(EncodedValue::Unit),
            (Self::Bytes, LogicalValue::Bytes(value)) => Ok(EncodedValue::Borrowed(value)),
            (codec, LogicalValue::Bytes(value)) if codec.is_fixed_bytes() => {
                codec.check_width(value)?;
                Ok(EncodedValue::Borrowed(value))
            }
            (codec, value) => Err(CodecError::WrongKind {
                codec,
                actual: value.kind(),
            }),
        }
    }

    pub(crate) fn decode(self, bytes: &[u8]) -> Result<DecodedValue<'_>, CodecError> {
        match self {
            Self::U32 => {
                self.check_width(bytes)?;
                Ok(DecodedValue::U32(u32::from_be_bytes(
                    bytes.try_into().expect("width checked"),
                )))
            }
            Self::U64 => {
                self.check_width(bytes)?;
                Ok(DecodedValue::U64(u64::from_be_bytes(
                    bytes.try_into().expect("width checked"),
                )))
            }
            Self::Utf8 => std::str::from_utf8(bytes)
                .map(DecodedValue::Utf8)
                .map_err(|_| CodecError::InvalidUtf8),
            Self::Unit => {
                self.check_width(bytes)?;
                Ok(DecodedValue::Unit)
            }
            Self::Fixed8 | Self::Fixed12 | Self::Fixed13 | Self::Fixed20 | Self::Fixed28 => {
                self.check_width(bytes)?;
                Ok(DecodedValue::Bytes(bytes))
            }
            Self::Bytes => Ok(DecodedValue::Bytes(bytes)),
        }
    }

    const fn fixed_width(self) -> Option<usize> {
        match self {
            Self::U32 => Some(4),
            Self::U64 | Self::Fixed8 => Some(8),
            Self::Unit => Some(0),
            Self::Fixed12 => Some(12),
            Self::Fixed13 => Some(13),
            Self::Fixed20 => Some(20),
            Self::Fixed28 => Some(28),
            Self::Utf8 | Self::Bytes => None,
        }
    }

    const fn is_fixed_bytes(self) -> bool {
        matches!(
            self,
            Self::Fixed8 | Self::Fixed12 | Self::Fixed13 | Self::Fixed20 | Self::Fixed28
        )
    }

    fn check_width(self, bytes: &[u8]) -> Result<(), CodecError> {
        let Some(expected) = self.fixed_width() else {
            return Ok(());
        };
        if bytes.len() == expected {
            Ok(())
        } else {
            Err(CodecError::InvalidWidth {
                codec: self,
                expected,
                actual: bytes.len(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_text_unit_and_byte_codecs_round_trip() {
        let cases = [
            (Codec::U32, LogicalValue::U32(0x0102_0304)),
            (Codec::U64, LogicalValue::U64(0x0102_0304_0506_0708)),
            (Codec::Utf8, LogicalValue::Utf8("gráx")),
            (Codec::Unit, LogicalValue::Unit),
            (Codec::Bytes, LogicalValue::Bytes(b"variable")),
        ];

        for (codec, logical) in cases {
            let encoded = codec.encode(logical).unwrap();
            let decoded = codec.decode(encoded.as_bytes()).unwrap();
            match (logical, decoded) {
                (LogicalValue::U32(expected), DecodedValue::U32(actual)) => {
                    assert_eq!(actual, expected)
                }
                (LogicalValue::U64(expected), DecodedValue::U64(actual)) => {
                    assert_eq!(actual, expected)
                }
                (LogicalValue::Utf8(expected), DecodedValue::Utf8(actual)) => {
                    assert_eq!(actual, expected)
                }
                (LogicalValue::Unit, DecodedValue::Unit) => {}
                (LogicalValue::Bytes(expected), DecodedValue::Bytes(actual)) => {
                    assert_eq!(actual, expected)
                }
                pair => panic!("unexpected round-trip pair: {pair:?}"),
            }
        }
    }

    #[test]
    fn every_fixed_byte_codec_accepts_only_its_width() {
        for (codec, width) in [
            (Codec::Fixed8, 8),
            (Codec::Fixed12, 12),
            (Codec::Fixed13, 13),
            (Codec::Fixed20, 20),
            (Codec::Fixed28, 28),
        ] {
            let bytes = vec![0x5a; width];
            let encoded = codec.encode(LogicalValue::Bytes(&bytes)).unwrap();
            assert_eq!(encoded.as_bytes(), bytes);
            assert_eq!(codec.decode(&bytes), Ok(DecodedValue::Bytes(&bytes)));

            for bad_width in [width - 1, width + 1] {
                let bad = vec![0; bad_width];
                assert_eq!(
                    codec.decode(&bad),
                    Err(CodecError::InvalidWidth {
                        codec,
                        expected: width,
                        actual: bad_width,
                    })
                );
            }
        }
    }

    #[test]
    fn malformed_scalars_text_unit_and_logical_kinds_are_rejected() {
        assert_eq!(
            Codec::U32.decode(&[0; 3]),
            Err(CodecError::InvalidWidth {
                codec: Codec::U32,
                expected: 4,
                actual: 3,
            })
        );
        assert_eq!(
            Codec::U64.decode(&[0; 9]),
            Err(CodecError::InvalidWidth {
                codec: Codec::U64,
                expected: 8,
                actual: 9,
            })
        );
        assert_eq!(Codec::Utf8.decode(&[0xff]), Err(CodecError::InvalidUtf8));
        assert_eq!(
            Codec::Unit.decode(&[0]),
            Err(CodecError::InvalidWidth {
                codec: Codec::Unit,
                expected: 0,
                actual: 1,
            })
        );
        assert_eq!(
            Codec::U32.encode(LogicalValue::Utf8("4")),
            Err(CodecError::WrongKind {
                codec: Codec::U32,
                actual: LogicalKind::Utf8,
            })
        );
        assert_eq!(
            Codec::Fixed8.encode(LogicalValue::U64(8)),
            Err(CodecError::WrongKind {
                codec: Codec::Fixed8,
                actual: LogicalKind::U64,
            })
        );
        assert_eq!(
            Codec::U32.encode(LogicalValue::Bytes(&[0; 4])),
            Err(CodecError::WrongKind {
                codec: Codec::U32,
                actual: LogicalKind::Bytes,
            })
        );
        assert_eq!(
            Codec::Unit.encode(LogicalValue::Bytes(&[])),
            Err(CodecError::WrongKind {
                codec: Codec::Unit,
                actual: LogicalKind::Bytes,
            })
        );
    }
}

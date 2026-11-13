//! Phase 5 Slice 05e2b gate: `IndexError::Storage` owns a real, typed
//! [`grax_storage::StorageError`] cause (never a formatted `String`), and its exhaustive
//! `code()` delegates through that typed cause rather than duplicating storage's arms or
//! collapsing every storage failure into `IndexEncodingError`/`InternalError`. `Encoding` is
//! unchanged and keeps its own stable classification.
//!
//! Pure construction and classification only — no database, temp file, thread, timing, callback,
//! environment switch, or fault hook.

use std::error::Error;

use grax_core::{ErrorCode, LabelId, MemoryOwner, PropKeyId, ResourceLimit};
use grax_index::IndexError;
use grax_storage::StorageError;

/// Matches both `IndexError` variants explicitly, no wildcard — adding an index error variant
/// breaks this gate until it is consciously classified.
fn tag(err: &IndexError) -> &'static str {
    match err {
        IndexError::Encoding(_) => "Encoding",
        IndexError::Storage(_) => "Storage",
    }
}

#[test]
fn index_storage_cause_remains_typed_and_mapped() {
    // ---- 1/2: wrap five semantically distinct StorageError cases through the real From path, and
    // assert the resulting index code for each -----------------------------------------------------
    let secret_busy = "SECRET-index-busy-2f61";
    let secret_corrupt = "SECRET-index-corrupt-8e04";
    let secret_encoding = "SECRET-index-encoding-c73a";

    let busy: IndexError = StorageError::Busy {
        reason: secret_busy.to_string(),
    }
    .into();
    assert_eq!(tag(&busy), "Storage");
    assert_eq!(busy.code(), ErrorCode::Busy);

    let cancelled: IndexError = StorageError::Cancelled.into();
    assert_eq!(cancelled.code(), ErrorCode::Cancelled);

    let index_exists: IndexError = StorageError::IndexAlreadyExists {
        label: LabelId(9),
        prop: PropKeyId(11),
    }
    .into();
    assert_eq!(index_exists.code(), ErrorCode::IndexAlreadyExists);

    let corrupt: IndexError = StorageError::Corrupt(secret_corrupt.to_string()).into();
    assert_eq!(corrupt.code(), ErrorCode::Corruption);

    let resource: IndexError = StorageError::Resource(ResourceLimit {
        owner: MemoryOwner::Query,
        requested: 4096,
        in_use: 2048,
        cap: 8192,
    })
    .into();
    assert_eq!(resource.code(), ErrorCode::ResourceLimit);

    // ---- 3: structurally destructure a Storage(source) and match the nested concrete StorageError
    // variant/payload -- this line fails to compile if the wrapper regresses to a plain String -----
    match &index_exists {
        IndexError::Storage(StorageError::IndexAlreadyExists { label, prop }) => {
            assert_eq!(*label, LabelId(9));
            assert_eq!(*prop, PropKeyId(11));
        }
        other => {
            panic!("expected a nested StorageError::IndexAlreadyExists payload, got {other:?}")
        }
    }

    // ---- 4: the standard Error::source() chain exposes the real StorageError, not just a display
    // wrapper -- downcast proves it is the typed value, not merely typed-looking text -------------
    let source = Error::source(&busy).expect("IndexError::Storage must report a source");
    let downcast: &StorageError = source
        .downcast_ref::<StorageError>()
        .expect("the source must downcast to StorageError");
    assert!(matches!(downcast, StorageError::Busy { reason } if reason == secret_busy));

    // ---- 5: secret redaction teeth (storage-wrapped cases) -- raw Display carries the secret,
    // public_message() never does -------------------------------------------------------------------
    for (err, secret) in [(&busy, secret_busy), (&corrupt, secret_corrupt)] {
        let raw = err.to_string();
        assert!(
            raw.contains(secret),
            "raw IndexError::to_string() for {err:?} must contain the secret (else this test has \
             no teeth)"
        );
        let public = err.code().public_message();
        assert!(
            !public.contains(secret),
            "public_message() for {err:?} must not leak the secret, got `{public}`"
        );
    }

    // ---- 6: Encoding keeps its own classification, unchanged by this slice -----------------------
    let encoding = IndexError::Encoding(secret_encoding.to_string());
    assert_eq!(tag(&encoding), "Encoding");
    let raw_encoding = encoding.to_string();
    assert!(
        raw_encoding.contains(secret_encoding),
        "raw IndexError::to_string() for Encoding must contain the secret (else this test has no \
         teeth)"
    );
    assert_eq!(encoding.code(), ErrorCode::IndexEncodingError);
    let public_encoding = encoding.code().public_message();
    assert!(
        !public_encoding.contains(secret_encoding),
        "public_message() for Encoding must not leak the secret, got `{public_encoding}`"
    );

    // ---- 7: distinct wrapped/encoding codes remain distinct ---------------------------------------
    assert_ne!(busy.code(), cancelled.code());
    assert_ne!(index_exists.code(), corrupt.code());
    assert_ne!(resource.code(), busy.code());
    assert_ne!(encoding.code(), corrupt.code());

    // ---- 9: the storage wrapper reports Some(source); Encoding reports no standard source --------
    // (pins the intended distinction rather than accidentally treating display text as a cause)
    assert!(
        Error::source(&busy).is_some(),
        "IndexError::Storage must report a standard source"
    );
    assert!(
        Error::source(&encoding).is_none(),
        "IndexError::Encoding must report no standard source (it is not a storage cause)"
    );
}

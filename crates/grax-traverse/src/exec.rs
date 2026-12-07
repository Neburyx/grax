//! Execution limits and operator identity. `ExecCtx` and `Operator` join this module in p4.

/// Per-statement execution caps. Every field is public: consumers build the full literal and use
/// struct update over [`Caps::default`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    /// The most rows a statement may materialize; exceeding it raises `Cap("max_rows")`.
    pub max_rows: u64,
    /// The longest list `UNWIND` may expand; exceeding it raises `Cap("max_unwind_list_len")`.
    pub max_unwind_list_len: u64,
    /// The longest variable-length path, in relationships; a larger requested bound raises
    /// `Cap("max_path_len")`. The default of 64 is the owner's decision (OV-7).
    pub max_path_len: usize,
}

impl Default for Caps {
    fn default() -> Self {
        Self {
            max_rows: u64::MAX,
            max_unwind_list_len: u64::MAX,
            max_path_len: 64,
        }
    }
}

/// An operator's position in a compiled plan; profiling records per `OpId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OpId(pub u16);

#[cfg(test)]
mod tests {
    use super::{Caps, OpId};

    #[test]
    fn caps_default_is_exact() {
        let Caps {
            max_rows,
            max_unwind_list_len,
            max_path_len,
        } = Caps::default();
        assert_eq!(
            (max_rows, max_unwind_list_len, max_path_len),
            (u64::MAX, u64::MAX, 64)
        );
        assert_eq!(
            Caps::default(),
            Caps {
                max_rows: u64::MAX,
                max_unwind_list_len: u64::MAX,
                max_path_len: 64,
            }
        );
    }

    #[test]
    fn caps_is_copy_and_supports_struct_update() {
        let base = Caps::default();
        let copied = base;
        let unwind = Caps {
            max_rows: 1_000,
            max_unwind_list_len: 1_000,
            ..base
        };
        assert_eq!(copied, base);
        assert_eq!(unwind.max_path_len, 64);
        assert_eq!(
            (unwind.max_rows, unwind.max_unwind_list_len),
            (1_000, 1_000)
        );
    }

    #[test]
    fn op_id_groups_compare_by_value() {
        let id = OpId(3);
        let copied = id;
        assert_eq!(copied, OpId(3));
        let groups = vec![vec![OpId(0), id], vec![]];
        assert_eq!(groups, vec![vec![OpId(0), OpId(3)], vec![]]);
        assert_ne!(groups, vec![vec![OpId(0), OpId(4)], vec![]]);
        assert!(OpId(2) < OpId(10));
    }
}

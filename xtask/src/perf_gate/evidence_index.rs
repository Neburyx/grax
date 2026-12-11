//! The requested index: exactly one witness per requested hard floor.
//!
//! The index holds only the requested floors' witnesses, in contract order, so no later stage can see
//! (or be failed by) a witness nobody asked about. A requested floor with no witness is missing
//! evidence; one with two witnesses is ambiguous and rejected, never resolved by picking one.

use std::fmt;

use super::args::HardFloor;
use super::evidence::Observation;

/// The requested witnesses, one per requested floor, in contract order.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestedEvidence<'a> {
    entries: Vec<(HardFloor, &'a Observation)>,
}

impl<'a> RequestedEvidence<'a> {
    /// The witnesses, in contract order.
    pub fn entries(&self) -> &[(HardFloor, &'a Observation)] {
        &self.entries
    }

    /// The witness for one requested floor.
    pub fn get(&self, floor: HardFloor) -> Option<&'a Observation> {
        self.entries
            .iter()
            .find(|(candidate, _)| *candidate == floor)
            .map(|(_, observation)| *observation)
    }
}

/// Why the requested index cannot be built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexError {
    MissingWitness(HardFloor),
    DuplicateWitness(HardFloor),
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexError::MissingWitness(floor) => {
                write!(f, "missing evidence: no {floor} witness in the sidecar")
            }
            IndexError::DuplicateWitness(floor) => {
                write!(f, "the sidecar holds more than one {floor} witness")
            }
        }
    }
}

/// Index the requested floors' witnesses; `requested` is duplicate-free (the arguments guarantee it).
pub fn index<'a>(
    bundle: &'a [Observation],
    requested: &[HardFloor],
) -> Result<RequestedEvidence<'a>, IndexError> {
    let mut floors = requested.to_vec();
    floors.sort();
    floors.dedup();
    let mut entries = Vec::new();
    for floor in floors {
        let mut witnesses = bundle
            .iter()
            .filter(|observation| observation.evidence.subject == floor.subject());
        let witness = witnesses.next().ok_or(IndexError::MissingWitness(floor))?;
        if witnesses.next().is_some() {
            return Err(IndexError::DuplicateWitness(floor));
        }
        entries.push((floor, witness));
    }
    Ok(RequestedEvidence { entries })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf_gate::baseline::fixtures;

    #[test]
    fn the_index_holds_exactly_the_requested_witnesses_in_contract_order() {
        let bundle = fixtures::observations("abc");
        let requested = index(&bundle, &[HardFloor::Hf5, HardFloor::Hf2]).expect("indexes");
        let floors = requested
            .entries()
            .iter()
            .map(|(floor, _)| *floor)
            .collect::<Vec<_>>();
        assert_eq!(floors, [HardFloor::Hf2, HardFloor::Hf5]);
        assert!(std::ptr::eq(
            requested.get(HardFloor::Hf2).expect("HF-2"),
            &bundle[2]
        ));
        assert_eq!(
            requested.get(HardFloor::Hf1),
            None,
            "unrequested is never exposed"
        );
        let all = index(&bundle, &HardFloor::ALL).expect("indexes");
        assert_eq!(all.entries().len(), 6);
    }

    #[test]
    fn a_missing_or_duplicated_requested_witness_is_rejected() {
        let mut bundle = fixtures::observations("abc");
        bundle.remove(3);
        assert_eq!(
            index(&bundle, &HardFloor::ALL),
            Err(IndexError::MissingWitness(HardFloor::Hf3))
        );
        assert_eq!(
            index(&[], &[HardFloor::Hf1]),
            Err(IndexError::MissingWitness(HardFloor::Hf1))
        );
        let mut bundle = fixtures::observations("abc");
        bundle.push(bundle[4].clone());
        assert_eq!(
            index(&bundle, &[HardFloor::Hf4]),
            Err(IndexError::DuplicateWitness(HardFloor::Hf4))
        );
        // A duplicated unrequested witness does not matter.
        assert!(index(&bundle, &[HardFloor::Hf1]).is_ok());
        assert!(IndexError::MissingWitness(HardFloor::Hf3)
            .to_string()
            .starts_with("missing evidence: "));
    }
}

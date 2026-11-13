//! Core-P6B-R06's cross-engine classification vocabulary. One shared implementation both Grax's
//! and Neo4j's raw observations run through, so there is exactly one decision tree deciding
//! `fresh_creation` vs. `existing_node_reuse` vs. `statement_rejection` vs. `incomplete`, not two
//! independently-maintained copies (Rust and Python) that could silently drift apart. The Python
//! observer (`bench/py/diff_unbound_create.py`) performs no interpretation of its own -- it only
//! reports raw facts into [`RawObservation`].

/// One engine's raw, uninterpreted observation of one differential run -- exactly the facts each
/// engine reports for itself, before classification. `hazard_ok`/`hazard_returned_id`/
/// `hazard_error` are mutually exclusive by construction (an engine either executes the
/// statement and returns the endpoint's id, or it doesn't execute it at all).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RawObservation {
    pub engine_name: String,
    pub engine_version: String,
    pub engine_edition: Option<String>,
    pub seed_key1_id: Option<i64>,
    pub seed_key2_id: Option<i64>,
    pub hazard_ok: bool,
    pub hazard_returned_id: Option<i64>,
    pub hazard_error: Option<String>,
    pub key2_ids_after: Vec<i64>,
    pub total_person_after: Option<i64>,
}

/// The classified disposition of one engine's own hazard-statement execution, relative to its
/// own two seeded node ids -- never compared across engines here (that's [`Verdict`], via
/// [`compare`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    FreshCreation,
    ExistingNodeReuse,
    StatementRejection,
    /// A hazard execution that succeeded and returned an id, but that id is neither the seed
    /// key1/key2 id nor a member of `key2_ids_after` in the fresh-creation shape -- kept distinct
    /// rather than silently folded into `FreshCreation`/`ExistingNodeReuse`.
    OtherComplete,
    Incomplete,
}

/// Classify one engine's raw observation against its own complete tuple -- not merely the
/// returned endpoint id. Round-1 review finding: an earlier version classified purely off
/// `hazard_returned_id`, so a contradictory count/multiplicity (e.g. an id that looks like reuse
/// but a Person count that grew anyway) would still have been silently accepted as
/// `ExistingNodeReuse`. Both `ExistingNodeReuse` and `FreshCreation` now require the WHOLE shape
/// -- returned id, Person-count delta, AND `key:2` multiplicity -- to agree; anything that
/// matches only part of a shape falls to `OtherComplete` rather than being folded in.
///
/// Any missing seed id, missing total-count, or missing returned id (on an otherwise-successful
/// hazard) is `Incomplete` (an observation gap, never a positive fact); a hazard execution that
/// failed WITHOUT a captured (non-empty) error is also `Incomplete` (distinguishing an
/// infrastructure gap from a genuine engine-level rejection, which always carries a real error).
///
/// Round-2 review finding: `RawObservation`'s own doc comment declares `hazard_ok`/
/// `hazard_returned_id`/`hazard_error` mutually exclusive, but nothing previously enforced that
/// -- a hand-edited observation with `hazard_ok: true` AND a non-empty `hazard_error` (or
/// `hazard_ok: false` AND a returned id) would have been trusted at face value. Both
/// contradictions are now `Incomplete`.
pub fn classify(obs: &RawObservation) -> Disposition {
    let (Some(key1), Some(key2)) = (obs.seed_key1_id, obs.seed_key2_id) else {
        return Disposition::Incomplete;
    };
    let Some(total) = obs.total_person_after else {
        return Disposition::Incomplete;
    };
    let has_error = obs
        .hazard_error
        .as_deref()
        .is_some_and(|e| !e.trim().is_empty());

    if !obs.hazard_ok {
        if obs.hazard_returned_id.is_some() {
            // Contradiction: a failed hazard cannot also carry a returned endpoint id.
            return Disposition::Incomplete;
        }
        return if has_error {
            Disposition::StatementRejection
        } else {
            Disposition::Incomplete
        };
    }
    if has_error {
        // Contradiction: a successful hazard cannot also carry a rejection error.
        return Disposition::Incomplete;
    }
    let Some(returned_id) = obs.hazard_returned_id else {
        return Disposition::Incomplete;
    };

    // Existing-node reuse: the endpoint IS the original key2 seed, no new Person node was
    // created, and key:2 still matches exactly that one original node -- the whole shape, not
    // just the returned id.
    if returned_id == key2 && total == 2 && obs.key2_ids_after == [key2] {
        return Disposition::ExistingNodeReuse;
    }
    // Fresh creation: the endpoint is a genuinely new node (neither seed id), the Person count
    // grew by exactly one, and key:2 now matches both the original seed and the fresh node --
    // again the whole shape.
    if returned_id != key1
        && returned_id != key2
        && total == 3
        && obs.key2_ids_after.len() == 2
        && obs.key2_ids_after.contains(&key2)
        && obs.key2_ids_after.contains(&returned_id)
    {
        return Disposition::FreshCreation;
    }
    Disposition::OtherComplete
}

/// An ID-independent classification of WHICH node the hazard statement's endpoint turned out to
/// be, relative to the two seeded node ids -- deliberately never a raw id (ids are not
/// meaningfully comparable across engines or across runs). `None` when there is no successful
/// endpoint observation to classify (a rejected or incomplete hazard).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointRole {
    SeedKey1,
    SeedKey2,
    Fresh,
}

pub fn endpoint_role(obs: &RawObservation) -> Option<EndpointRole> {
    let key1 = obs.seed_key1_id?;
    let key2 = obs.seed_key2_id?;
    let id = obs.hazard_returned_id?;
    Some(if id == key1 {
        EndpointRole::SeedKey1
    } else if id == key2 {
        EndpointRole::SeedKey2
    } else {
        EndpointRole::Fresh
    })
}

/// The cross-engine comparison outcome. `Agreement`/`DocumentedDifference` are both reachable
/// only when neither side classified as `Incomplete` and both sides report a total-person-count
/// -- equality is never hard-coded as the pass condition; both outcomes gate green, only
/// `Incomplete` gates red.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Agreement,
    DocumentedDifference,
    Incomplete,
}

/// Compares the FULL stable semantic tuple -- disposition, Person-count, `key:2` multiplicity,
/// AND the ID-independent endpoint role -- not merely disposition and count. Round-1 review
/// finding: comparing only disposition+count let two `OtherComplete` observations report
/// `Agreement` while actually disagreeing on `key:2` multiplicity. Round-2 review finding: even
/// with multiplicity added, two `OtherComplete` observations with the SAME total and multiplicity
/// but different endpoint roles (e.g. one returns the seed `key2` node, the other returns a
/// fresh node) would still have compared as `Agreement` -- `endpoint_role` closes that gap.
pub fn compare(
    grax: &RawObservation,
    grax_disp: Disposition,
    neo: &RawObservation,
    neo_disp: Disposition,
) -> Verdict {
    if grax_disp == Disposition::Incomplete || neo_disp == Disposition::Incomplete {
        return Verdict::Incomplete;
    }
    let (Some(grax_total), Some(neo_total)) = (grax.total_person_after, neo.total_person_after)
    else {
        return Verdict::Incomplete;
    };
    let grax_tuple = (
        grax_disp,
        grax_total,
        grax.key2_ids_after.len(),
        endpoint_role(grax),
    );
    let neo_tuple = (
        neo_disp,
        neo_total,
        neo.key2_ids_after.len(),
        endpoint_role(neo),
    );
    if grax_tuple == neo_tuple {
        Verdict::Agreement
    } else {
        Verdict::DocumentedDifference
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> RawObservation {
        RawObservation {
            engine_name: "test".to_string(),
            engine_version: "0.0.0".to_string(),
            engine_edition: None,
            seed_key1_id: Some(0),
            seed_key2_id: Some(1),
            hazard_ok: true,
            hazard_returned_id: Some(2),
            hazard_error: None,
            key2_ids_after: vec![1, 2],
            total_person_after: Some(3),
        }
    }

    #[test]
    fn fresh_creation_when_returned_id_is_new_and_in_key2_ids_after() {
        assert_eq!(classify(&base()), Disposition::FreshCreation);
    }

    #[test]
    fn existing_node_reuse_when_returned_id_equals_seed_key2() {
        let obs = RawObservation {
            hazard_returned_id: Some(1),
            key2_ids_after: vec![1],
            total_person_after: Some(2),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::ExistingNodeReuse);
    }

    #[test]
    fn statement_rejection_when_hazard_fails_with_an_error() {
        let obs = RawObservation {
            hazard_ok: false,
            hazard_returned_id: None,
            hazard_error: Some("BindError::PatternNotConnected".to_string()),
            key2_ids_after: vec![1],
            total_person_after: Some(2),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::StatementRejection);
    }

    #[test]
    fn other_complete_when_returned_id_is_neither_seed_nor_a_fresh_key2_member() {
        // A returned id that is real (hazard_ok) but doesn't match ExistingNodeReuse's exact
        // condition (== key2) or FreshCreation's exact condition (novel AND present in
        // key2_ids_after) must not be silently folded into either.
        let obs = RawObservation {
            hazard_returned_id: Some(99),
            key2_ids_after: vec![1], // 99 is not a member -- not the fresh-creation shape either
            total_person_after: Some(3),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::OtherComplete);
    }

    #[test]
    fn other_complete_when_returned_id_looks_like_reuse_but_the_count_contradicts_it() {
        // Round-1 review finding: the returned id equals the seed key2 id (the ExistingNodeReuse
        // shape's own id condition), but the Person count grew anyway -- a real reuse can never
        // grow the count, so this contradictory tuple must not be classified as
        // ExistingNodeReuse just because the id matched.
        let obs = RawObservation {
            hazard_returned_id: Some(1), // == seed_key2_id
            key2_ids_after: vec![1],
            total_person_after: Some(3), // contradicts reuse (should stay 2)
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::OtherComplete);
    }

    #[test]
    fn other_complete_when_returned_id_looks_fresh_but_the_multiplicity_contradicts_it() {
        // The returned id is novel (neither seed id) and the count grew to 3 (the
        // FreshCreation shape's own count condition), but key2_ids_after doesn't actually
        // contain the fresh id -- a real fresh-creation observation is internally consistent
        // across ALL three fields, not just two of them.
        let obs = RawObservation {
            hazard_returned_id: Some(2), // novel
            key2_ids_after: vec![1],     // missing the fresh id -- contradicts FreshCreation
            total_person_after: Some(3),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::OtherComplete);
    }

    #[test]
    fn incomplete_when_a_seed_id_is_missing() {
        let obs = RawObservation {
            seed_key1_id: None,
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn incomplete_when_total_person_after_is_missing() {
        let obs = RawObservation {
            total_person_after: None,
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn incomplete_when_hazard_fails_with_no_captured_error() {
        // Distinguishes an infrastructure/observation gap from a genuine engine-level rejection,
        // which always carries an error string.
        let obs = RawObservation {
            hazard_ok: false,
            hazard_returned_id: None,
            hazard_error: None,
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn incomplete_when_hazard_error_is_only_whitespace() {
        // An empty/whitespace-only "error" is not a genuine captured rejection.
        let obs = RawObservation {
            hazard_ok: false,
            hazard_returned_id: None,
            hazard_error: Some("   ".to_string()),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn incomplete_when_hazard_ok_is_true_but_an_error_is_also_present() {
        // Round-2 review finding: `RawObservation`'s own doc comment declares hazard_ok/
        // hazard_returned_id/hazard_error mutually exclusive, but nothing enforced it -- a
        // hand-edited observation claiming success AND carrying a rejection error must not be
        // trusted at face value.
        let obs = RawObservation {
            hazard_ok: true,
            hazard_error: Some("some contradictory error".to_string()),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn incomplete_when_hazard_ok_is_false_but_a_returned_id_is_also_present() {
        let obs = RawObservation {
            hazard_ok: false,
            hazard_returned_id: Some(2),
            hazard_error: Some("some error".to_string()),
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn incomplete_when_hazard_ok_but_no_id_returned() {
        let obs = RawObservation {
            hazard_returned_id: None,
            ..base()
        };
        assert_eq!(classify(&obs), Disposition::Incomplete);
    }

    #[test]
    fn agreement_when_both_engines_classify_identically_with_matching_counts() {
        let grax = base();
        let neo = base();
        let verdict = compare(&grax, classify(&grax), &neo, classify(&neo));
        assert_eq!(verdict, Verdict::Agreement);
    }

    #[test]
    fn documented_difference_when_dispositions_diverge() {
        let grax = base();
        let neo = RawObservation {
            hazard_returned_id: Some(1),
            key2_ids_after: vec![1],
            total_person_after: Some(2),
            ..base()
        };
        let verdict = compare(&grax, classify(&grax), &neo, classify(&neo));
        assert_eq!(verdict, Verdict::DocumentedDifference);
    }

    #[test]
    fn documented_difference_when_dispositions_match_but_counts_differ() {
        let grax = base();
        let neo = RawObservation {
            total_person_after: Some(4),
            ..base()
        };
        let verdict = compare(&grax, classify(&grax), &neo, classify(&neo));
        assert_eq!(verdict, Verdict::DocumentedDifference);
    }

    #[test]
    fn documented_difference_when_both_sides_are_other_complete_with_different_multiplicity() {
        // Round-1 review finding: two `OtherComplete` observations must not report `Agreement`
        // just because their disposition tags match -- `compare` must also see that their
        // key:2 multiplicities disagree.
        let grax = RawObservation {
            hazard_returned_id: Some(1),
            key2_ids_after: vec![1],
            total_person_after: Some(3), // contradicts reuse -> OtherComplete
            ..base()
        };
        let neo = RawObservation {
            hazard_returned_id: Some(1),
            key2_ids_after: vec![1, 5], // a different multiplicity than grax's
            total_person_after: Some(3),
            ..base()
        };
        assert_eq!(classify(&grax), Disposition::OtherComplete);
        assert_eq!(classify(&neo), Disposition::OtherComplete);
        let verdict = compare(&grax, classify(&grax), &neo, classify(&neo));
        assert_eq!(verdict, Verdict::DocumentedDifference);
    }

    #[test]
    fn documented_difference_when_both_sides_are_other_complete_with_the_same_total_and_multiplicity_but_different_endpoint_roles(
    ) {
        // Round-2 review finding: two `OtherComplete` observations with the SAME total and the
        // SAME key:2 multiplicity, but a genuinely different endpoint role (one returns the
        // seed key2 node, the other returns a fresh node), must not report `Agreement` just
        // because disposition+total+multiplicity happen to match.
        let grax = RawObservation {
            hazard_returned_id: Some(1), // == seed_key2_id -> role SeedKey2
            key2_ids_after: vec![1, 2],
            total_person_after: Some(3), // contradicts reuse -> OtherComplete
            ..base()
        };
        let neo = RawObservation {
            hazard_returned_id: Some(99), // novel -> role Fresh
            key2_ids_after: vec![1, 2],   // does not contain 99 -> contradicts fresh-creation
            total_person_after: Some(3),
            ..base()
        };
        assert_eq!(classify(&grax), Disposition::OtherComplete);
        assert_eq!(classify(&neo), Disposition::OtherComplete);
        assert_eq!(endpoint_role(&grax), Some(EndpointRole::SeedKey2));
        assert_eq!(endpoint_role(&neo), Some(EndpointRole::Fresh));
        let verdict = compare(&grax, classify(&grax), &neo, classify(&neo));
        assert_eq!(verdict, Verdict::DocumentedDifference);
    }

    #[test]
    fn incomplete_verdict_when_either_side_is_incomplete() {
        let grax = base();
        let neo = RawObservation {
            seed_key1_id: None,
            ..base()
        };
        let verdict = compare(&grax, classify(&grax), &neo, classify(&neo));
        assert_eq!(verdict, Verdict::Incomplete);
    }
}

//! Tests the owner's sync actions call by call.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use byteview::ByteView;

use super::super::reconcile::pure_tests::folder;
use super::*;
use aruna_core::structs::synced_folder::{EntrySide, PendingMark};

fn input(kind: ActionKind) -> ApplyActionInput {
    ApplyActionInput {
        folder_id: folder().folder_id,
        kind,
        scope: ActionScope::Entry {
            relative: "a.txt".to_string(),
        },
        expected: None,
        actor: folder().created_by,
    }
}

fn base(entry: EntryState) -> SyncBase {
    SyncBase {
        synced: None,
        local_version_id: None,
        synced_at_ms: 1,
        entry,
        pending_at: None,
        local: None,
        remote: None,
    }
}

fn entry(node: Option<(NodeId, RealmId)>, input: ApplyActionInput) -> EntryActionOperation {
    EntryActionOperation::new(node, folder(), input, "a.txt".to_string())
}

fn node() -> Option<(NodeId, RealmId)> {
    let node_id = iroh::SecretKey::from_bytes(&[6; 32]).public();
    Some((node_id, RealmId::from_bytes([7; 32])))
}

fn row(base: &SyncBase) -> IoResult {
    IoResult::Values(vec![Some(ByteView::from(base.to_bytes().unwrap()))])
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn expected() -> ExpectedEntry {
    ExpectedEntry {
        fingerprint: "4-1".to_string(),
        blake3: [7; 32],
        remote_version: Some(Ulid::from_bytes([3; 16])),
    }
}

fn action(input: ApplyActionInput) -> ApplyActionOperation {
    ApplyActionOperation {
        node: None,
        input,
        step: ActionStep::Folder,
        folder: None,
        cursor: None,
        pending: VecDeque::new(),
        applied: 0,
        stale: 0,
        record: None,
        now_ms: 0,
        ids: IdMint::default(),
    }
}

// An entry without a readable base row is not found.
#[test]
fn missing_base_refused() {
    let mut action = entry(None, input(ActionKind::Resolve));
    action.first().unwrap();
    let answer = action.next(IoResult::Values(vec![None]));
    assert_eq!(answer, Err(ActionError::NotFound));
}

// A replace needs the hashes the owner saw and a realm to read from.
#[test]
fn replace_needs_expected() {
    let mut missing = entry(None, input(ActionKind::Replace));
    missing.first().unwrap();
    let answer = missing.next(row(&base(EntryState::InSync)));
    assert_eq!(answer, Err(ActionError::ExpectedMissing));
    let given = ApplyActionInput {
        expected: Some(expected()),
        ..input(ActionKind::Replace)
    };
    let mut offline = entry(None, given);
    offline.first().unwrap();
    let answer = offline.next(row(&base(EntryState::InSync)));
    assert_eq!(answer, Err(ActionError::RemoteUnavailable));
}

// Without the hashes a failure is accepted, but not a decision that came after it.
#[test]
fn resolve_needs_failure() {
    let reason = "the download failed".to_string();
    let deleted = EntryState::RemoteDeleted {
        remote_version: Ulid::from_bytes([4; 16]),
    };
    for (state, outcome) in [
        (EntryState::Error { reason }, ActionOutcome::Applied),
        (deleted, ActionOutcome::Stale),
    ] {
        let mut resolve = entry(None, input(ActionKind::Resolve));
        resolve.first().unwrap();
        resolve.next(row(&base(state))).unwrap();
        let Ok(Next::Done(record)) = resolve.next(IoResult::Done) else {
            panic!("the action ends with its audit row");
        };
        assert_eq!(record.outcome, outcome);
    }
}

// Keeping the local bytes writes the rows, then wakes the upload drain.
#[test]
fn keep_arms_uploads() {
    let mut keep = entry(None, input(ActionKind::KeepLocal));
    keep.first().unwrap();
    let deleted = EntryState::RemoteDeleted {
        remote_version: Ulid::from_bytes([4; 16]),
    };
    keep.next(row(&base(deleted))).unwrap();
    assert_eq!(keep.step, EntryStep::Kept);
    assert!(matches!(
        keep.next(IoResult::Done),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(keep.step, EntryStep::Armed);
    let failed = child(Err::<(), _>(IoError::Unfinished));
    assert!(matches!(keep.next(failed), Ok(Next::Done(_))));
}

// The kept bytes replace the version that the owner saw, never a newer one of another person.
#[test]
fn keep_names_version() {
    let seen = Ulid::from_bytes([4; 16]);
    let conflict = SyncBase {
        local: Some(EntrySide {
            size: 4,
            modified_at_ms: None,
            fingerprint: Some("4-1".to_string()),
            blake3: Some([7; 32]),
            version_id: Some(Ulid::from_bytes([3; 16])),
        }),
        pending_at: Some(PendingMark {
            fingerprint: Some("4-1".to_string()),
            remote_version: Some(seen),
        }),
        ..base(EntryState::Conflict {
            remote_version: seen,
            conflicted_copy: "a (conflict).txt".to_string(),
        })
    };
    let mut keep = entry(None, input(ActionKind::KeepLocal));
    keep.input.expected = Some(ExpectedEntry {
        remote_version: Some(seen),
        ..expected()
    });
    keep.first().unwrap();
    let written = keep.next(row(&conflict));
    let mut upload = queued_upload(folder().folder_id, "a.txt", &conflict, 0).unwrap();
    upload.remote_version = Some(seen);
    let published = upload_entry(&upload).unwrap();
    assert!(format!("{written:?}").contains(&format!("{:?}", published.2)));

    // The owner saw the version before that one, or their page shows none, so nothing goes out.
    let unnamed = ExpectedEntry {
        remote_version: None,
        ..expected()
    };
    for shown in [Some(expected()), Some(unnamed), None] {
        let mut keep = entry(None, input(ActionKind::KeepLocal));
        keep.input.expected = shown;
        keep.first().unwrap();
        keep.next(row(&conflict)).unwrap();
        let Ok(Next::Done(record)) = keep.next(IoResult::Done) else {
            panic!("the action ends with its audit row");
        };
        assert_eq!(record.outcome, ActionOutcome::Stale);
    }

    // A repeated request finds no decision that waits and names the version synced last.
    let kept = SyncBase {
        entry: EntryState::LocalChanged,
        pending_at: None,
        synced: Some(SyncedBytes {
            fingerprint: "3-1".to_string(),
            blake3: [6; 32],
            size: 3,
            remote_version_id: Ulid::from_bytes([2; 16]),
        }),
        ..conflict
    };
    let mut keep = entry(None, input(ActionKind::KeepLocal));
    keep.first().unwrap();
    let written = keep.next(row(&kept));
    let mut upload = queued_upload(folder().folder_id, "a.txt", &kept, 0).unwrap();
    upload.remote_version = Some(Ulid::from_bytes([2; 16]));
    let published = upload_entry(&upload).unwrap();
    assert!(format!("{written:?}").contains(&format!("{:?}", published.2)));
}

// The kept bytes go out as a new version: the realm answers one it took before with the receipt
// of that time, and a deletion since would stay.
#[test]
fn keep_renews_version() {
    let local = EntrySide {
        size: 4,
        modified_at_ms: None,
        fingerprint: Some("4-1".to_string()),
        blake3: Some([7; 32]),
        version_id: Some(Ulid::from_bytes([3; 16])),
    };
    let marker = Some(Ulid::from_bytes([5; 16]));
    let deleted = SyncBase {
        local: Some(local),
        pending_at: Some(PendingMark {
            fingerprint: Some("4-1".to_string()),
            remote_version: marker,
        }),
        ..base(EntryState::RemoteDeleted {
            remote_version: Ulid::from_bytes([4; 16]),
        })
    };
    let mut keep = entry(node(), input(ActionKind::KeepLocal));
    keep.first().unwrap();
    assert!(matches!(
        keep.next(row(&deleted)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(keep.step, EntryStep::Renewed);
    let version = Ulid::from_bytes([9; 16]);
    let written = keep.next(child(Ok::<_, OfferedDirectoryError>(version)));
    assert!(written.is_ok() && keep.step == EntryStep::Kept);
    let mut renewed = deleted;
    renewed.local.as_mut().unwrap().version_id = Some(version);
    // Only over the deletion that the owner saw, never over a newer file of another person.
    let mut upload = queued_upload(folder().folder_id, "a.txt", &renewed, 0).unwrap();
    upload.remote_version = marker;
    let published = upload_entry(&upload).unwrap();
    assert!(format!("{written:?}").contains(&format!("{:?}", published.2)));

    // Asked once more before the next pass, as after a lost answer, that upload stays as it is.
    let kept = SyncBase {
        entry: EntryState::LocalChanged,
        pending_at: None,
        ..renewed
    };
    let mut again = entry(node(), input(ActionKind::KeepLocal));
    again.first().unwrap();
    again.next(row(&kept)).unwrap();
    assert_eq!(again.step, EntryStep::Settled);
    let Ok(Next::Done(record)) = again.next(IoResult::Done) else {
        panic!("the action ends with its audit row");
    };
    assert_eq!(record.outcome, ActionOutcome::Stale);
}

// A folder that only downloads publishes nothing, so the answer itself settles the conflict: the
// next pass neither asks again nor writes one more copy, until another version arrives.
#[test]
fn answer_settles_download() {
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::structs::synced_folder::{
        Observed, RemoteHead, ReplaceReason, SyncAction, decide,
    };
    let (seen, newer) = (Ulid::from_bytes([3; 16]), Ulid::from_bytes([5; 16]));
    let conflict = EntryState::Conflict {
        remote_version: seen,
        conflicted_copy: "a (conflicted copy).txt".to_string(),
    };
    let waiting = EntryState::PendingReplace {
        reason: ReplaceReason::BaseUnknown,
        remote_version: seen,
        conflicted_copy: None,
    };
    let older = SyncedBytes {
        fingerprint: "3-1".to_string(),
        blake3: [6; 32],
        size: 3,
        remote_version_id: Ulid::from_bytes([2; 16]),
    };
    let local = Observed {
        fingerprint: "4-1".to_string(),
        size: 4,
        blake3: Some([7; 32]),
        modified_at_ms: None,
        version_id: Some(Ulid::from_bytes([8; 16])),
        stat: None,
    };
    let mut folder = folder();
    folder.mode = FolderMode::DownloadOnly;
    for kind in [ActionKind::KeepLocal, ActionKind::Resolve] {
        for (state, synced) in [(&conflict, Some(older.clone())), (&waiting, None)] {
            let stored = SyncBase {
                synced,
                local: Some(EntrySide::from_local(&local)),
                ..base(state.clone())
            };
            let given = ApplyActionInput {
                expected: Some(expected()),
                ..input(kind)
            };
            let mut answer =
                EntryActionOperation::new(node(), folder.clone(), given, "a.txt".to_string());
            answer.first().unwrap();
            let Next::Call(IoCall::Child(mut write)) = answer.next(row(&stored)).unwrap() else {
                panic!("the answer is stored");
            };
            let written = write.start();
            let Some(Effect::Storage(StorageEffect::BatchWrite { writes, .. })) = written.first()
            else {
                panic!("the answer is one write: {written:?}");
            };
            let answered = SyncBase::from_bytes(&writes[0].2).unwrap();
            let head = |version_id| RemoteHead {
                relative: "a.txt".to_string(),
                version_id,
                size: 9,
                blake3: Some([9; 32]),
                modified_at_ms: None,
                deleted: false,
            };
            let next = |version| {
                let head = head(version);
                decide(folder.policy(), Some(&local), Some(&answered), Some(&head))
            };
            assert_eq!(next(seen), SyncAction::Nothing);
            assert!(matches!(next(newer), SyncAction::ConflictCopy { .. }));
            assert_eq!(answered.entry, EntryState::LocalChanged);
            // The same answer again, as after a lost connection, changes nothing.
            let mut again = entry(node(), input(ActionKind::Resolve));
            again.input.expected = Some(expected());
            again.folder = folder.clone();
            again.first().unwrap();
            let written = format!("{:?}", again.next(row(&answered)));
            let kept = answered.to_bytes().unwrap();
            assert!(written.contains(&format!("{:?}", ByteView::from(kept))));
        }
    }
}

// A conflict the owner saw may be settled since. Without a named version there is nothing to
// take then, and the answer is not that the bytes were replaced.
#[test]
fn settled_conflict_stale() {
    let shown = ExpectedEntry {
        remote_version: None,
        ..expected()
    };
    let given = ApplyActionInput {
        expected: Some(shown.clone()),
        ..input(ActionKind::Replace)
    };
    // The owner's bytes are published, or kept and still to be published over an older version.
    for (blake3, state) in [
        (shown.blake3, EntryState::InSync),
        ([9; 32], EntryState::LocalChanged),
    ] {
        let mut replace = entry(node(), given.clone());
        replace.first().unwrap();
        let settled = SyncBase {
            synced: Some(SyncedBytes {
                fingerprint: shown.fingerprint.clone(),
                blake3,
                size: 4,
                remote_version_id: Ulid::from_bytes([4; 16]),
            }),
            ..base(state)
        };
        replace.next(row(&settled)).unwrap();
        assert_eq!(replace.step, EntryStep::Settled);
        let Ok(Next::Done(record)) = replace.next(IoResult::Done) else {
            panic!("the action ends with its audit row");
        };
        assert_eq!(record.outcome, ActionOutcome::Stale);
    }
}

// A refused guarded write keeps the file and is audited as stale.
#[test]
fn refused_write_stale() {
    let given = ApplyActionInput {
        expected: Some(expected()),
        ..input(ActionKind::Replace)
    };
    let mut replace = entry(node(), given);
    replace.first().unwrap();
    replace.next(row(&base(EntryState::InSync))).unwrap();
    let blob: Blob = aruna_core::stream::BackendStream(Box::pin(futures_util::stream::empty()));
    replace.next(child(Ok::<_, FetchError>(blob))).unwrap();
    let refused = MaterializeOutcome::Refused {
        reason: aruna_core::events::LocalFileRefusal::Drifted,
    };
    let answer = replace.next(child(Ok::<_, MaterializeError>(refused)));
    let Ok(Next::Done(record)) = answer else {
        panic!("the action ends with its audit row");
    };
    assert_eq!(record.outcome, ActionOutcome::Stale);
}

// A folder being unbound takes no actions.
#[test]
fn deleting_folder_refused() {
    let mut run = action(input(ActionKind::Resolve));
    run.first().unwrap();
    let deleting = SyncedFolder {
        state: FolderState::Deleting,
        ..folder()
    };
    let answer = run.next(child(Ok::<_, FolderError>(deleting)));
    assert_eq!(answer, Err(ActionError::Folder(FolderError::NotFound)));
}

// A bulk action counts entries without observed bytes as stale and audits the total.
#[test]
fn bulk_counts_stale() {
    let bulk = ApplyActionInput {
        scope: ActionScope::AllPending,
        ..input(ActionKind::Replace)
    };
    let mut run = action(bulk);
    run.first().unwrap();
    run.next(child(Ok::<_, FolderError>(folder()))).unwrap();
    assert_eq!(run.step, ActionStep::Listing);
    let pending = EntryState::PendingReplace {
        reason: aruna_core::structs::synced_folder::ReplaceReason::BaseUnknown,
        remote_version: Ulid::from_bytes([3; 16]),
        conflicted_copy: None,
    };
    let page = (vec![("a.txt".to_string(), base(pending))], None::<Key>);
    run.next(child(Ok::<_, FolderError>(page))).unwrap();
    assert_eq!(run.step, ActionStep::Audit);
    let Ok(Next::Done(record)) = run.next(IoResult::Done) else {
        panic!("the bulk action ends with its audit row");
    };
    assert_eq!(record.entries, 0);
    assert!(matches!(record.outcome, ActionOutcome::Failed { .. }));
}

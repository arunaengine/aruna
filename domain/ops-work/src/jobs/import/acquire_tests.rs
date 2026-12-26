//! Acquires import sources through their calls and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::tests::{hidden_location, run, stops};
use super::*;
use aruna_core::stream::BackendStream;
use futures_util::stream;

fn empty() -> ByteStream {
    BackendStream::new(stream::empty::<Result<bytes::Bytes, std::io::Error>>())
}

fn spool() -> SpoolSourceOperation {
    SpoolSourceOperation {
        run: run(),
        stream: Some(empty()),
        expected_size: None,
        eln: true,
        spooled: None,
        step: SpoolStep::Guard,
    }
}

fn spooled() -> IoResult {
    let location = hidden_location();
    let event = BlobEvent::HiddenSpooled {
        location,
        blake3: [1; 32],
        size: 4,
    };
    IoResult::Event(Box::new(Event::blob(event)))
}

// An upload source starts with its claim.
#[test]
fn upload_claims_first() {
    let mut acquire = AcquireSourceOperation::new(run());
    acquire.stamp(7);
    assert!(matches!(acquire.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(acquire.step, Step::Claim);
}

// A spooled input is acquired without identifiers or a pull.
#[test]
fn spool_answer_acquires() {
    let mut acquire = AcquireSourceOperation::new(run());
    acquire.step = Step::Spool;
    let input = ImportInput {
        location: hidden_location(),
        size: 4,
        blake3: [1; 32],
        upload_id: None,
        eln: false,
    };
    let answer = IoResult::Child(aruna_core::calls::ChildOutcome::new(
        Ok::<_, ImportFailure>(input.clone()),
    ));
    let expected = AcquiredSource {
        input,
        identifiers: Vec::new(),
        pull: None,
    };
    assert_eq!(acquire.next(answer), Ok(Next::Done(expected)));
}

// A source above the limit is refused before its stream is touched.
#[test]
fn spool_checks_size() {
    let mut spool = spool();
    spool.expected_size = Some(u64::MAX);
    assert!(matches!(spool.first(), Err(ImportFailure::Permanent(_))));
    assert!(spool.stream.is_some());
}

// A blob spooled while the job runs on is the input.
#[test]
fn spool_keeps_input() {
    let mut spool = spool();
    spool.step = SpoolStep::Spool;
    assert!(matches!(
        spool.next(spooled()),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let Ok(Next::Done(input)) = spool.next(stops(false, false)) else {
        panic!("expected the spooled input");
    };
    assert_eq!((input.size, input.eln), (4, true));
}

// A blob that landed while the job was cancelled is deleted, and the stop decides the end.
#[test]
fn spool_discards_stopped() {
    let mut spool = spool();
    spool.step = SpoolStep::Spool;
    spool.next(spooled()).unwrap();
    assert!(matches!(
        spool.next(stops(true, false)),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let failed = IoResult::Event(Box::new(Event::blob(BlobEvent::HiddenDeleted)));
    assert_eq!(spool.next(failed), Err(ImportFailure::Cancelled));
}

fn pull_run(pull: RepositoryPull) -> ImportRun {
    let mut base = run();
    let mut spec = (*base.spec).clone();
    spec.source = ImportRoCrateSource::Repository {
        group_id: Ulid::from_bytes([2; 16]),
        connector_id: Ulid::from_bytes([5; 16]),
        record_id: "7".to_string(),
        options: aruna_core::repository::ImportOptions::default(),
        pull: Some(pull),
    };
    base.spec = std::sync::Arc::new(spec);
    base
}

fn invenio_view() -> IoResult {
    use aruna_core::structs::execution::harvest::{RepositoryConnector, RepositoryConnectorKind};
    let connector = RepositoryConnector {
        connector_id: Ulid::from_bytes([5; 16]),
        group_id: Ulid::from_bytes([2; 16]),
        name: "zenodo".into(),
        kind: RepositoryConnectorKind::Invenio,
        endpoint: "https://zenodo.org/api/".into(),
        public_config: std::collections::HashMap::new(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: run().spec.auth_context.user_id,
    };
    crate::jobs::repository::test_support::child(Ok::<_, TransferError>(ConnectorView {
        connector,
        has_secret_config: false,
    }))
}

fn read_current(pull: RepositoryPull, revision: Ulid) -> (AcquireSourceOperation, Turn) {
    use crate::jobs::repository::test_support::child;
    let mut acquire = AcquireSourceOperation::new(pull_run(pull));
    acquire.first().unwrap();
    assert!(matches!(
        acquire.next(invenio_view()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        acquire.next(child(Ok::<(), TransferError>(()))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let turn = acquire.next(child(Ok::<_, TransferError>(("{}".to_string(), revision))));
    (acquire, turn)
}

// An automatic update stops before touching the repository when the dataset moved on.
#[test]
fn edited_auto_stops() {
    let link_id = Ulid::from_bytes([1; 16]);
    let rev1 = Ulid::from_bytes([20; 16]);
    let rev2 = Ulid::from_bytes([21; 16]);
    let (_, turn) = read_current(
        RepositoryPull::AutoUpdate {
            link_id,
            expected: rev1,
        },
        rev2,
    );
    assert!(matches!(turn, Err(ImportFailure::Permanent(_))));
}

// A manual pull, and an automatic one whose dataset stayed unchanged, proceed to acquire.
#[test]
fn edited_manual_acquires() {
    let link_id = Ulid::from_bytes([1; 16]);
    let rev1 = Ulid::from_bytes([20; 16]);
    let rev2 = Ulid::from_bytes([21; 16]);
    for (pull, revision) in [
        (RepositoryPull::Update { link_id }, rev2),
        (
            RepositoryPull::AutoUpdate {
                link_id,
                expected: rev1,
            },
            rev1,
        ),
    ] {
        let (acquire, turn) = read_current(pull, revision);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(acquire.step, Step::Repository);
    }
}

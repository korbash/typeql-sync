//! Прямые проверки имитаций хранилища и сервера без движка.
//! Публикация сама по себе не имеет доступа к позиции загрузчика.
use std::path::Path;

use typeql_sync::local::{self, Local};
use typeql_sync::model::*;
use typeql_sync::physical;

const ENTRY: &str = "raw.ORDERS";

/// Один вход, две объявленные ветви.
fn contracts() -> Contracts {
    let branch = |v: i64, table: &str| {
        serde_json::json!({
            "version": v, "schema_version": 1, "table": table,
            "fields": [{ "name": "amount", "type": "int" }]
        })
    };
    serde_json::from_value(serde_json::json!({
        "entries": { ENTRY: { "generation": 0, "branches": [branch(1, "V1"), branch(2, "V2")] } }
    }))
    .expect("контракты разобраны")
}

fn open(state: &Path) -> Local {
    Local::open(state, contracts()).expect("локальная имитация")
}

fn start(tq: &Local, number: u64) -> anyhow::Result<Prepared> {
    tq.input().begin(&PrepareRequest {
        entry: ENTRY.into(),
        generation: 0,
        batch_id: number,
        batch_revision: None,
        branches: vec![1, 2],
    })
}

fn draft(tq: &Local, number: u64, rows: &[(Id, i64)]) -> PublishRequest {
    let prepared = start(tq, number).unwrap();
    let mut parts = Vec::new();
    for schema in &prepared.formats {
        let blocks: Vec<PartBlock> = if schema.version == 1 && !rows.is_empty() {
            let physical_rows = rows
                .iter()
                .map(|(id, rev)| {
                    physical::row(
                        &prepared.batch_id,
                        id,
                        &Revision::Int(*rev),
                        vec![serde_json::json!(1)],
                    )
                })
                .collect();
            vec![physical::block(schema, 0, physical_rows)]
        } else {
            Vec::new()
        };
        for block in &blocks {
            tq.input()
                .write_part(&prepared.attempt_id, block)
                .expect("блок записан");
        }
        parts.push(physical::part_summary(schema, &blocks).expect("сводка части"));
    }

    PublishRequest::new(ENTRY, 0, number, prepared.attempt_id, parts).unwrap()
}

fn ids(rows: &[(i64, i64)]) -> Vec<(Id, i64)> {
    rows.iter().map(|(id, r)| (Id::Int(*id), *r)).collect()
}

fn published(tq: &Local, req: &PublishRequest) -> typeql_sync::protocol::Receipt {
    let Publication::Published(receipt) = tq.publisher().post(req).unwrap() else {
        panic!("нет квитанции")
    };
    typeql_sync::protocol::check_receipt(&receipt, &req.manifest).unwrap();
    receipt
}

#[test]
fn lost_response_is_resolved_by_same_post_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            drop_response: true,
            ..Default::default()
        },
    );
    let req = draft(&tq, 1, &ids(&[(1, 10), (1, 20)]));
    let bytes = serde_json::to_vec(&req.manifest).unwrap();
    assert!(tq.publisher().post(&req).is_err());
    assert!(local::position(dir.path(), ENTRY).unwrap().is_none());
    drop(tq);
    let tq = open(dir.path());
    let receipt = published(&tq, &req);
    assert_eq!(receipt, published(&tq, &req));
    assert_eq!(receipt.batch_id, 1);
    assert_eq!(bytes, serde_json::to_vec(&req.manifest).unwrap());
    assert!(tq.input().abort(&req.attempt_id).is_err());
    let mut wrong = req.clone();
    wrong.manifest.batch_id = 2;
    assert!(matches!(
        tq.publisher().post(&wrong).unwrap(),
        Publication::Refused(Refusal::Conflict(_))
    ));
    assert_eq!(local::accepted(dir.path(), ENTRY).unwrap().len(), 2);
    let next = draft(&tq, 2, &ids(&[(2, 30)]));
    assert_eq!(published(&tq, &next).batch_id, 2);
    assert_eq!(local::accepted(dir.path(), ENTRY).unwrap().len(), 3);
}

#[test]
fn equal_duplicate_is_rejected_inside_first_delta_and_against_published_prefix() {
    for inside in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let tq = open(dir.path());
        let pair = (1, 10);
        if !inside {
            let req = draft(&tq, 1, &ids(&[pair]));
            published(&tq, &req);
        }
        let req = if inside {
            draft(&tq, 1, &ids(&[pair, pair]))
        } else {
            draft(&tq, 2, &ids(&[pair]))
        };
        let reply = tq.publisher().post(&req).unwrap();
        if inside {
            assert!(
                matches!(reply,Publication::Refused(Refusal::RepeatedInBatch(p)) if p == Pair::new(Id::Int(1), Revision::Int(10)))
            );
        } else {
            assert!(matches!(reply, Publication::Refused(Refusal::Duplicate(_))));
        }
        assert_eq!(
            local::accepted(dir.path(), ENTRY).unwrap().len(),
            usize::from(!inside)
        );
    }
}

#[test]
fn rejected_branch_rejects_whole_delta() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            reject_version: Some(2),
            ..Default::default()
        },
    );
    let req = draft(&tq, 1, &ids(&[(1, 10)]));
    assert!(
        matches!(tq.publisher().post(&req).unwrap(),Publication::Refused(Refusal::Rejected(reason)) if reason.contains("ветви 2"))
    );
    assert!(local::position(dir.path(), ENTRY).unwrap().is_none());
    assert!(local::accepted(dir.path(), ENTRY).unwrap().is_empty());
}

#[test]
fn slow_check_holds_position_and_blocks_next_batch() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            slow_check: 2,
            ..Default::default()
        },
    );
    let req = draft(&tq, 1, &ids(&[(1, 10)]));
    let Publication::Checking { operation_id } = tq.publisher().post(&req).unwrap() else {
        panic!()
    };
    assert!(matches!(
        tq.publisher().poll(&req, "foreign").unwrap(),
        Publication::OperationMissing
    ));
    for _ in 0..2 {
        assert!(matches!(
            tq.publisher().poll(&req, &operation_id).unwrap(),
            Publication::Checking { .. }
        ));
        assert!(start(&tq, 2).is_err());
        assert!(local::position(dir.path(), ENTRY).unwrap().is_none());
    }
    assert!(matches!(
        tq.publisher().poll(&req, &operation_id).unwrap(),
        Publication::Published(_)
    ));
    assert_eq!(local::accepted(dir.path(), ENTRY).unwrap().len(), 1);
    assert!(local::position(dir.path(), ENTRY).unwrap().is_none());
}

#[test]
fn mixed_id_kinds_in_one_batch_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path());
    let req = draft(&tq, 1, &[(Id::Int(1), 10), (Id::Text("a".into()), 20)]);
    assert!(
        matches!(tq.publisher().post(&req).unwrap(),Publication::Refused(Refusal::Rejected(reason)) if reason.contains("разные типы ключа"))
    );
    assert!(local::accepted(dir.path(), ENTRY).unwrap().is_empty());
}

#[test]
fn second_writer_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path());
    let other = open(dir.path());
    let guard = tq.checkpoints().lock(ENTRY).unwrap();
    assert!(tq.checkpoints().lock(ENTRY).is_err());
    assert!(other.checkpoints().lock(ENTRY).is_err());
    drop(guard);
    assert!(other.checkpoints().lock(ENTRY).is_ok());
}

#[test]
fn replay_of_old_attempt_keeps_lock_of_open_draft() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path());
    let _guard = tq.checkpoints().lock(ENTRY).unwrap();
    let req = draft(&tq, 1, &ids(&[(1, 10)]));
    let receipt = published(&tq, &req);
    let _draft = draft(&tq, 2, &ids(&[(2, 20)]));
    assert_eq!(published(&tq, &req), receipt);
    assert!(open(dir.path()).checkpoints().lock(ENTRY).is_err());
}

#[test]
fn batch_number_is_spent_only_by_publication() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path());
    let req = draft(&tq, 1, &ids(&[(1, 10)]));
    published(&tq, &req);
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            reject_version: Some(2),
            ..Default::default()
        },
    );
    let p = start(&tq, 2).unwrap();
    tq.input().abort(&p.attempt_id).unwrap();
    let req = draft(&tq, 2, &ids(&[(2, 20)]));
    assert_eq!(req.manifest.batch_id, 2);
    assert!(matches!(
        tq.publisher().post(&req).unwrap(),
        Publication::Refused(_)
    ));
    assert!(tq.input().abort(&req.attempt_id).is_err());
    assert!(start(&tq, 3).is_err());
    assert!(start(&tq, 2).is_err());
    assert_eq!(local::deliveries(dir.path(), ENTRY, 0).unwrap().len(), 1);
}

#[test]
fn lost_draft_blocks_do_not_advance_position() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            slow_check: 1,
            ..Default::default()
        },
    );
    let req = draft(&tq, 1, &ids(&[(1, 10)]));
    let Publication::Checking { operation_id } = tq.publisher().post(&req).unwrap() else {
        panic!()
    };
    std::fs::remove_dir_all(dir.path().join("drafts")).unwrap();
    tq.publisher().poll(&req, &operation_id).unwrap();
    assert!(matches!(
        tq.publisher().poll(&req, &operation_id).unwrap(),
        Publication::Refused(Refusal::Rejected(_))
    ));
    assert!(local::accepted(dir.path(), ENTRY).unwrap().is_empty());
    assert!(local::position(dir.path(), ENTRY).unwrap().is_none());
}

#[test]
fn restart_waits_for_entry_lock_before_resolving_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            slow_check: 1,
            ..Default::default()
        },
    );
    let guard = tq.checkpoints().lock(ENTRY).unwrap();
    let req = draft(&tq, 1, &ids(&[(1, 10)]));
    let Publication::Checking { operation_id } = tq.publisher().post(&req).unwrap() else {
        panic!()
    };
    let pos = Position {
        batches: 1,
        binding: "previous".into(),
        ..Default::default()
    };
    tq.checkpoints()
        .save(
            ENTRY,
            0,
            &Checkpoint {
                position: None,
                pending: Some(Pending::Frozen(Box::new(Frozen {
                    coverage: Coverage::AllPairs,
                    respond_async: false,
                    request: req,
                    operation_id: Some(operation_id),
                    proposed: pos.clone(),
                    refusal: None,
                }))),
            },
        )
        .unwrap();
    let job = typeql_sync::config::from_source(
        "return { ['raw.ORDERS'] = sync.json('absent'):full() }",
        "test",
    )
    .unwrap()
    .jobs
    .remove(0);
    let second = open(dir.path());
    let run = || typeql_sync::engine::run(&second, &job).unwrap_err();
    assert!(format!("{:#}", run()).contains("другой писатель"));
    assert!(local::position(dir.path(), ENTRY).unwrap().is_none());
    drop(guard);
    assert!(format!("{:#}", run()).contains("привязк"));
    let mut stored = local::position(dir.path(), ENTRY).unwrap().unwrap();
    assert!(stored.receipt.take().is_some());
    assert_eq!(stored, pos);
    assert_eq!(local::accepted(dir.path(), ENTRY).unwrap().len(), 1);
}

#[test]
fn same_pair_across_versions_or_deleted_rejects_all_parts() {
    for other in [0, 2] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = contracts();
        c.entries.get_mut(ENTRY).unwrap().branches.push(
            serde_json::from_value(
                serde_json::json!({"version":0,"schema_version":3,"table":"D","fields":[]}),
            )
            .unwrap(),
        );
        let tq = Local::open(dir.path(), c).unwrap();
        let p = tq
            .input()
            .begin(&PrepareRequest {
                entry: ENTRY.into(),
                generation: 0,
                batch_id: 1,
                batch_revision: None,
                branches: vec![1, other],
            })
            .unwrap();
        let mut parts = Vec::new();
        for f in &p.formats {
            let values = if f.is_deleted() {
                vec![]
            } else {
                vec![serde_json::json!(17)]
            };
            let b = physical::block(
                f,
                0,
                vec![physical::row("1", &Id::Int(7), &Revision::Int(10), values)],
            );
            tq.input().write_part(&p.attempt_id, &b).unwrap();
            parts.push(physical::part_summary(f, &[b]).unwrap());
        }
        let req = PublishRequest::new(ENTRY, 0, 1, p.attempt_id, parts).unwrap();
        let reply = tq.publisher().post(&req).unwrap();
        assert!(
            matches!(reply,Publication::Refused(Refusal::RepeatedInBatch(ref p)) if *p == Pair::new(Id::Int(7), Revision::Int(10))),
            "{reply:?}"
        );
        assert!(local::accepted(dir.path(), ENTRY).unwrap().is_empty());
    }
}

#[test]
fn fourth_batch_conflicts_with_superseded_second_batch() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path());
    for n in 1..=3 {
        published(&tq, &draft(&tq, n, &ids(&[(7, n as i64)])));
    }
    let req = draft(&tq, 4, &ids(&[(7, 2)]));
    assert!(
        matches!(tq.publisher().post(&req).unwrap(),Publication::Refused(Refusal::Duplicate(pair)) if pair==Pair::new(Id::Int(7),Revision::Int(2)))
    );
    assert_eq!(local::accepted(dir.path(), ENTRY).unwrap().len(), 3);
}

#[test]
fn restart_between_begin_and_checkpoint_and_during_abort() {
    for missing in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let p = start(&open(dir.path()), 1).unwrap();
        if missing {
            std::fs::remove_dir(&p.root).unwrap();
        }
        let tq = open(dir.path());
        assert_eq!(
            tq.input()
                .history(ENTRY, 0, HistoryQuery::AllPairs)
                .unwrap()
                .batches,
            0
        );
        tq.input().abort(&p.attempt_id).unwrap();
        assert!(!p.root.exists());
        published(&tq, &draft(&tq, 1, &ids(&[(3, 9)])));
    }
}

#[test]
fn interrupted_commit_after_move_before_registry_is_completed_once() {
    let dir = tempfile::tempdir().unwrap();
    let tq = open(dir.path()).with_faults(
        ENTRY,
        Faults {
            slow_check: 1,
            ..Default::default()
        },
    );
    let req = draft(&tq, 1, &ids(&[(3, 9)]));
    let Publication::Checking { operation_id } = tq.publisher().post(&req).unwrap() else {
        panic!()
    };
    tq.publisher().poll(&req, &operation_id).unwrap();
    let batch = dir.path().join("entries/raw.ORDERS/g0/batches/1");
    std::fs::create_dir_all(&batch).unwrap();
    std::fs::rename(
        dir.path().join("drafts").join(&req.attempt_id),
        batch.join("blocks"),
    )
    .unwrap();
    let tq = open(dir.path());
    assert!(
        tq.input()
            .history(ENTRY, 0, HistoryQuery::AllPairs)
            .is_err()
    );
    let receipt = published(&tq, &req);
    assert_eq!(receipt, published(&tq, &req));
    assert_eq!(local::accepted(dir.path(), ENTRY).unwrap().len(), 1);
    assert!(tq.input().confirm_cleared(&req).is_err());
}

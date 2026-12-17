//! Восстановление на уровне движка: потеря ответа, долгая проверка рядом с
//! независимым входом, отказ версии, сбой после блока, первую пустую дельту и
//! обычный повтор. Только синтетика, имитации хранилища и сервера с отказами.

use std::path::{Path, PathBuf};
use typeql_sync::engine;
use typeql_sync::local::{self, Local};
use typeql_sync::model::*;

const ENTRY: &str = "raw.ORDERS";
const OTHER: &str = "raw.OTHER";

/// Два независимых входа с одной ветвью каждый.
fn contracts() -> Contracts {
    let branch = serde_json::json!({
        "generation": 0,
        "branches": [{
            "version": 1,
            "schema_version": 1,
            "table": "V1",
            "fields": [{ "name": "amount", "type": "int" }]
        }]
    });
    serde_json::from_value(serde_json::json!({
        "entries": { ENTRY: branch, OTHER: branch }
    }))
    .expect("контракты разобраны")
}

fn job_mode(entry: &str, path: &Path, mode: Mode) -> Job {
    Job {
        entry: entry.to_string(),
        source: SourceSpec::Json {
            path: path.to_path_buf(),
        },
        mode,
        batch: Batch {
            read: 2,
            write: 1,
            bytes: None,
        },
        versions: VersionOpts::default(),
        target: Default::default(),
        input: Default::default(),
    }
}

fn job_for(entry: &str, path: &Path) -> Job {
    job_mode(entry, path, Mode::default())
}

fn job(path: &Path) -> Job {
    job_for(ENTRY, path)
}

/// Полное чтение: весь срез перечитывается целиком, поэтому повторы видны
/// движку как известные пары, а не отсекаются нижней границей инкремента.
fn full_job(path: &Path) -> Job {
    job_mode(ENTRY, path, Mode::Full)
}

fn write_rows(path: &Path, rows: &[(i64, i64)]) {
    let text: String = rows
        .iter()
        .map(|(id, rev)| format!("{{\"id\":{id},\"revision\":{rev},\"amount\":1}}\n"))
        .collect();
    std::fs::write(path, text).expect("срез записан");
}

fn accepted(r: &JobReport) -> Position {
    match &r.outcome {
        Outcome::Accepted(p) => p.clone(),
        other => panic!("вход не принят: {other:?}"),
    }
}

/// Каталог состояния и файл источника одного теста.
fn setup(rows: &[(i64, i64)]) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().expect("временный каталог");
    let file = dir.path().join("src.jsonl");
    let state = dir.path().join("state");
    write_rows(&file, rows);
    (dir, file, state)
}

/// Повтор того же POST возвращает прежнюю квитанцию.
#[test]
fn lost_response_is_settled_by_same_post() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20)]);
    let faults = Faults {
        drop_response: true,
        ..Faults::default()
    };
    let tq = Local::open(&state, contracts())
        .expect("локальная имитация")
        .with_faults(ENTRY, faults);

    let first = engine::run(&tq, &full_job(&file)).expect("исход найден по идентификатору попытки");
    assert_eq!(first.stats.new, 2);
    assert_eq!(accepted(&first).batches, 1);

    // Те же данные после восстановления связи: ни нового батча, ни дублей.
    let tq = Local::open(&state, contracts()).expect("локальная имитация");
    let second = engine::run(&tq, &full_job(&file)).expect("повтор после потери ответа");
    assert!(second.skipped, "поставка не повторяется");
    assert_eq!(second.stats.repeated, 2);
    assert_eq!(accepted(&second).batches, 1);

    let mut pairs = local::accepted(&state, ENTRY).expect("принятые пары");
    let before = pairs.len();
    pairs.dedup();
    assert_eq!(before, 2);
    assert_eq!(pairs.len(), 2, "состояния не продублированы");
}

/// Долгая проверка одного входа не держит другой: независимый источник
/// завершается в том же `run_all`.
#[test]
fn slow_check_does_not_block_independent_entry() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let slow = dir.path().join("slow.jsonl");
    let fast = dir.path().join("fast.jsonl");
    write_rows(&slow, &[(1, 10)]);
    write_rows(&fast, &[(5, 50)]);
    let tq = Local::open(&dir.path().join("state"), contracts())
        .expect("локальная имитация")
        .with_faults(
            ENTRY,
            Faults {
                slow_check: 20,
                ..Faults::default()
            },
        );

    let jobs = vec![job_for(ENTRY, &slow), job_for(OTHER, &fast)];
    let results = engine::run_all(&tq, &jobs);
    assert_eq!(results.len(), 2);
    for (entry, res) in results {
        let r = res.unwrap_or_else(|e| panic!("вход {entry}: {e:#}"));
        assert_eq!(r.stats.new, 1, "вход {entry}");
        assert_eq!(accepted(&r).batches, 1, "вход {entry}");
    }
}

/// Отказ одной версии: прогресс не продвигается, позиция остаётся прежней.
#[test]
fn rejected_version_does_not_advance_progress() {
    let (_d, file, state) = setup(&[(1, 10)]);
    let tq = Local::open(&state, contracts())
        .expect("локальная имитация")
        .with_faults(
            ENTRY,
            Faults {
                reject_version: Some(1),
                ..Faults::default()
            },
        );

    let r = engine::run(&tq, &job(&file)).expect("отказ возвращается заданию");
    match &r.outcome {
        Outcome::Rejected { reason, .. } => assert!(reason.contains("ветви 1"), "{reason}"),
        other => panic!("ожидался отказ: {other:?}"),
    }
    assert!(
        local::position(&state, ENTRY)
            .expect("чтение позиции")
            .is_none(),
        "принятой позиции после отказа нет"
    );
    assert!(local::accepted(&state, ENTRY).expect("пары").is_empty());

    // После устранения причины те же данные проходят обычным путём.
    let tq = Local::open(&state, contracts()).expect("локальная имитация");
    let halted = engine::run(&tq, &job(&file)).unwrap();
    assert!(matches!(halted.outcome,Outcome::Rejected{reason,..} if reason.contains("422")));
    tq.allow_retry_after_rejection(ENTRY).unwrap();
    std::fs::remove_file(&file).unwrap();
    let ok = engine::run(&tq, &job(&file)).expect("повтор без отказа");
    assert_eq!(ok.stats.read, 0);
    assert_eq!(local::accepted(&state, ENTRY).unwrap().len(), 1);
    assert_eq!(accepted(&ok).batches, 1);
}

/// Сбой после успешно записанного блока: манифеста нет, позиция не двигается,
/// следующий запуск очищает черновик и доставляет всё заново.
#[test]
fn failure_after_block_does_not_advance_progress() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20), (3, 30)]);
    let tq = Local::open(&state, contracts())
        .expect("локальная имитация")
        .with_faults(
            ENTRY,
            Faults {
                // write = 1: сбой наступает после первого записанного блока.
                fail_after_blocks: Some(1),
                ..Faults::default()
            },
        );

    let err = engine::run(&tq, &job(&file)).expect_err("сбой записи останавливает вход");
    let text = format!("{err:#}");
    assert!(text.contains("сбой записи"), "{text}");
    assert!(
        local::position(&state, ENTRY)
            .expect("чтение позиции")
            .is_none(),
        "позиция не опережает приём"
    );

    let tq = Local::open(&state, contracts()).expect("локальная имитация");
    let ok = engine::run(&tq, &job(&file)).expect("запуск после сбоя");
    assert_eq!(
        ok.stats.new, 3,
        "недописанный черновик не считается принятым"
    );
    assert_eq!(accepted(&ok).batches, 1);
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 3);
}

/// Первая дельта пустого источника публикуется, дальше обычная
/// пустая дельта поставки не создаёт.
#[test]
fn first_delta_is_sent_even_when_empty() {
    let (_d, file, state) = setup(&[]);
    let tq = Local::open(&state, contracts()).expect("локальная имитация");

    let first = engine::run(&tq, &job(&file)).expect("пустая первая дельта");
    assert!(!first.skipped, "первая пустая дельта обязательна");
    assert_eq!(first.stats.read, 0);
    assert_eq!(first.stats.new, 0);
    let pos = accepted(&first);
    assert_eq!(pos.batches, 1);

    let second = engine::run(&tq, &job(&file)).expect("пустая дельта");
    assert!(second.skipped, "пустая дельта батча не создаёт");
    assert_eq!(accepted(&second).batches, 1);

    // Следующая дельта содержит данные.
    write_rows(&file, &[(1, 10)]);
    let third = engine::run(&tq, &job(&file)).expect("дельта после пустой дельты");
    assert_eq!(third.stats.new, 1);
    assert_eq!(accepted(&third).batches, 2);
}

/// Обычный повтор доставки: известные пары пропускаются по окну, новая пара
/// проходит, позиция и число батчей сохраняются.
#[test]
fn ordinary_redelivery_skips_known_pairs() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20)]);
    let tq = Local::open(&state, contracts()).expect("локальная имитация");

    let first = engine::run(&tq, &full_job(&file)).expect("первая поставка");
    assert_eq!(first.stats.new, 2);
    let pos = accepted(&first);

    // Тот же срез целиком: всё прочитано и всё пропущено.
    let second = engine::run(&tq, &full_job(&file)).expect("повторная доставка");
    assert_eq!(second.stats.read, 2);
    assert_eq!(second.stats.repeated, 2);
    assert_eq!(second.stats.new, 0);
    assert!(second.skipped);
    assert_eq!(accepted(&second), pos, "позиция не изменилась");

    // Повтор вместе с новой ревизией другого ключа.
    write_rows(&file, &[(2, 20), (1, 30)]);
    let third = engine::run(&tq, &full_job(&file)).expect("повтор и новая ревизия");
    assert_eq!(third.stats.new, 1);
    assert_eq!(third.stats.repeated, third.stats.read - 1);
    assert_eq!(accepted(&third).batches, 2);
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 3);
}

#[test]
fn first_delta_contains_multiple_revisions_and_repeats_never_reach_post() {
    for overlap in [Overlap::Zero, Overlap::Num(10)] {
        let (_d, file, state) = setup(&[(1, 10), (1, 20), (1, 10)]);
        let tq = Local::open(&state, contracts()).unwrap();
        let j = job_mode(
            ENTRY,
            &file,
            Mode::Incremental {
                overlap,
                upper: Upper::Max,
            },
        );
        let first = engine::run(&tq, &j).unwrap();
        assert_eq!((first.stats.new, first.stats.repeated), (2, 1));
        write_rows(&file, &[(1, 10), (1, 20), (2, 20), (1, 30)]);
        let second = engine::run(&tq, &j).unwrap();
        assert_eq!(
            second.stats.repeated,
            if overlap == Overlap::Zero { 1 } else { 2 }
        );
        assert_eq!(second.stats.new, 2);
        let rows = local::accepted_rows(&state, ENTRY, 1).unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows.iter().filter(|r| r.batch_id == "2").count(), 2);
        assert!(engine::run(&tq, &j).unwrap().skipped);
        assert_eq!(local::deliveries(&state, ENTRY, 0).unwrap().len(), 2);
    }
}

#[test]
fn duplicate_beyond_declared_window_is_a_typed_error_without_progress() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20)]);
    let tq = Local::open(&state, contracts()).unwrap();
    let j = job(&file);
    engine::run(&tq, &j).unwrap();
    // Имитируем нарушение гарантии: в префиксе уже есть пара выше заявленной H.
    let mut cp = tq.checkpoints().read(ENTRY, 0).unwrap();
    let pos = cp.position.as_mut().unwrap();
    pos.h = Some(Revision::Int(10));
    pos.b = pos.h.clone();
    tq.checkpoints().save(ENTRY, 0, &cp).unwrap();
    write_rows(&file, &[(1, 10), (2, 20), (3, 30)]);
    for _ in 0..2 {
        let err = engine::run(&tq, &j).unwrap_err();
        let violation = err.downcast_ref::<GuaranteeViolation>().unwrap();
        assert_eq!(violation.0, Pair::new(Id::Int(2), Revision::Int(20)));
        assert!(format!("{err:#}").contains("нарушена гарантия конфигурации"));
        assert_eq!(local::position(&state, ENTRY).unwrap(), cp.position);
        assert_eq!(local::accepted(&state, ENTRY).unwrap().len(), 2);
    }
}

fn lose_checkpoint(state: &Path) {
    std::fs::remove_file(state.join("entries/raw.ORDERS/g0/checkpoint.json")).unwrap();
}

#[test]
fn cold_recovery_uses_open_lower_bound_and_all_published_pairs() {
    let (_d, file, state) = setup(&[(1, 10), (2, 20)]);
    let tq = Local::open(&state, contracts()).unwrap();
    let j = job(&file);
    engine::run(&tq, &j).unwrap();
    lose_checkpoint(&state);
    let tq = Local::open(&state, contracts()).unwrap();
    let empty = engine::run(&tq, &j).unwrap();
    assert!(empty.skipped);
    assert_eq!(empty.stats.repeated, 2);
    let restored = local::position(&state, ENTRY).unwrap().unwrap();
    assert_eq!(restored.batches, 1);
    assert_eq!(restored.h, Some(Revision::Int(20)));
    assert_eq!(restored.b, restored.h);
    assert!(restored.receipt.is_none());
    assert_eq!(engine::run(&tq, &j).unwrap().stats.read, 1);
    // В другом холодном запуске есть и новая строка ниже прежней B.
    lose_checkpoint(&state);
    write_rows(&file, &[(1, 10), (2, 20), (3, 5)]);
    let report = engine::run(&tq, &j).unwrap();
    assert_eq!((report.stats.new, report.stats.repeated), (1, 2));
    assert_eq!(accepted(&report).batches, 2);
    let rows = local::accepted_rows(&state, ENTRY, 1).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].revision, Revision::Int(5));
}

#[test]
fn cold_recovery_reconstructs_synthetic_revision_independent_of_batch_number() {
    let (_d, file, state) = setup(&[]);
    let tq = Local::open(&state, contracts()).unwrap();
    let mut j = job(&file);
    j.input = InputOptions {
        by: Some("id".into()),
        batch_revision: true,
        keep_missing: false,
        max_missing_percent: None,
    };
    engine::run(&tq, &j).unwrap();
    std::fs::write(&file, r#"{"id":1,"amount":10}"#).unwrap();
    engine::run(&tq, &j).unwrap();
    lose_checkpoint(&state);
    std::fs::write(&file, "{\"id\":1,\"amount\":10}\n{\"id\":2,\"amount\":20}").unwrap();
    let error = engine::run(&tq, &j).unwrap_err();
    assert!(format!("{error:#}").contains("recover cold"));
    let report =
        engine::run_configured_action(&state, &contracts(), &[j], Some(engine::Recovery::Cold))
            .remove(0)
            .1
            .unwrap();
    assert_eq!(accepted(&report).batches, 3);
    assert_eq!(accepted(&report).batch_revision, Some(2));
    assert_eq!(report.stats.new, 1);
    let rows = local::accepted_rows(&state, ENTRY, 1).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].revision, Revision::Int(2));
}

#[test]
fn draft_restart_needs_proof_that_no_post_was_sent() {
    for lose in [true, false] {
        let (_d, file, state) = setup(&[(1, 10)]);
        let tq = Local::open(&state, contracts()).unwrap();
        let j = job(&file);
        let pos = accepted(&engine::run(&tq, &j).unwrap());
        let p = tq
            .input()
            .begin(&PrepareRequest {
                entry: ENTRY.into(),
                generation: 0,
                batch_id: 2,
                batch_revision: None,
                branches: vec![1],
            })
            .unwrap();
        tq.checkpoints()
            .save(
                ENTRY,
                0,
                &Checkpoint {
                    position: Some(pos),
                    pending: Some(Pending::Draft {
                        attempt_id: p.attempt_id.clone(),
                    }),
                },
            )
            .unwrap();
        let row = typeql_sync::physical::row(
            "2",
            &Id::Int(2),
            &Revision::Int(20),
            vec![serde_json::json!(1)],
        );
        tq.input()
            .write_part(
                &p.attempt_id,
                &typeql_sync::physical::block(&p.formats[0], 0, vec![row]),
            )
            .unwrap();
        if lose {
            lose_checkpoint(&state);
        }
        drop(tq);
        write_rows(&file, &[(1, 10), (2, 20)]);
        let tq = Local::open(&state, contracts()).unwrap();
        let result = engine::run(&tq, &j);
        if lose {
            assert!(format!("{:#}", result.unwrap_err()).contains("черновик 2"));
            assert!(p.root.exists());
            assert_eq!(local::accepted(&state, ENTRY).unwrap().len(), 1);
        } else {
            assert_eq!(accepted(&result.unwrap()).batches, 2);
            assert!(!p.root.exists());
            assert_eq!(local::accepted(&state, ENTRY).unwrap().len(), 2);
        }
    }
}

/// Разрываем связь между имитацией сервера и движком, сохраняя наблюдаемые POST.
struct Interrupted {
    local: Local,
    posts: std::sync::Mutex<Vec<PublishRequest>>,
    conflict: bool,
}
impl Backend for Interrupted {
    fn checkpoints(&self) -> &dyn CheckpointStore {
        self.local.checkpoints()
    }
    fn input(&self) -> &dyn InputStore {
        self.local.input()
    }
    fn publisher(&self) -> &dyn Publisher {
        self
    }
}
impl Publisher for Interrupted {
    fn post(&self, r: &PublishRequest) -> anyhow::Result<Publication> {
        self.posts.lock().unwrap().push(r.clone());
        if self.conflict {
            return Ok(Publication::Refused(Refusal::Conflict(
                "предшественник".into(),
            )));
        }
        let response = self.local.publisher().post(r)?;
        if matches!(response, Publication::Published(_)) {
            anyhow::bail!("потеря ответа")
        }
        Ok(response)
    }
    fn poll(&self, _: &PublishRequest, _: &str) -> anyhow::Result<Publication> {
        anyhow::bail!("потеря связи после 202")
    }
}

#[test]
fn restart_after_post_or_202_uses_frozen_request_before_opening_source() {
    for slow_check in [0, 1] {
        let (_d, file, state) = setup(&[]);
        std::fs::write(&file, r#"{"id":1,"amount":42}"#).unwrap();
        let mut j = job(&file);
        j.input = InputOptions {
            by: Some("id".into()),
            batch_revision: true,
            keep_missing: false,
            max_missing_percent: None,
        };
        let interrupted = Interrupted {
            local: Local::open(&state, contracts()).unwrap().with_faults(
                ENTRY,
                Faults {
                    slow_check,
                    ..Default::default()
                },
            ),
            posts: Default::default(),
            conflict: false,
        };
        engine::run(&interrupted, &j).unwrap_err();
        let cp = interrupted.checkpoints().read(ENTRY, 0).unwrap();
        assert!(cp.position.is_none());
        let Some(Pending::Frozen(frozen)) = cp.pending else {
            panic!()
        };
        assert_eq!(frozen.operation_id.is_some(), slow_check != 0);
        assert_eq!(frozen.proposed.batch_revision, Some(1));
        assert_eq!(frozen.request.manifest.batch_id, 1);
        let posts = interrupted.posts.into_inner().unwrap();
        assert_eq!(posts.len(), if slow_check == 0 { 2 } else { 1 });
        assert!(posts.iter().all(|r| r == &frozen.request));
        assert_eq!(
            local::accepted(&state, ENTRY).unwrap().len(),
            usize::from(slow_check == 0)
        );
        drop(interrupted.local);
        std::fs::remove_file(file).unwrap();
        let restarted = Local::open(&state, contracts()).unwrap();
        let p = accepted(&engine::run(&restarted, &j).unwrap());
        let receipt = p.receipt.clone().unwrap();
        assert_eq!(
            receipt.content_hash,
            typeql_sync::protocol::batch_hash(&frozen.request.parts)
        );
        assert!(!receipt.published_at.is_empty());
        assert_eq!(local::position(&state, ENTRY).unwrap().unwrap(), p);
        assert_eq!(Position { receipt: None, ..p }, frozen.proposed);
        assert!(
            restarted
                .checkpoints()
                .read(ENTRY, 0)
                .unwrap()
                .pending
                .is_none()
        );
        assert_eq!(
            local::accepted(&state, ENTRY).unwrap(),
            [Pair::new(Id::Int(1), Revision::Int(1))]
        );
        assert_eq!(local::deliveries(&state, ENTRY, 0).unwrap().len(), 1);
    }
}

#[test]
fn conflict_stops_the_entry_without_checkpoint_advance_or_next_post() {
    let (_d, file, state) = setup(&[(1, 10)]);
    let j = job(&file);
    let interrupted = Interrupted {
        local: Local::open(&state, contracts()).unwrap(),
        posts: Default::default(),
        conflict: true,
    };
    for _ in 0..2 {
        let result = engine::run(&interrupted, &j).unwrap();
        assert!(matches!(result.outcome, Outcome::Rejected{reason,..} if reason.contains("409")));
        assert!(local::position(&state, ENTRY).unwrap().is_none());
        assert!(local::accepted(&state, ENTRY).unwrap().is_empty());
    }
    assert_eq!(interrupted.posts.into_inner().unwrap().len(), 1);
    assert!(
        interrupted
            .local
            .allow_retry_after_rejection(ENTRY)
            .is_err()
    );
}

#[test]
fn recovered_high_includes_absent_published_maximum() {
    let rows = [(1, 10), (2, 20), (3, 30)];
    let (_d, file, state) = setup(&rows);
    let tq = Local::open(&state, contracts()).unwrap();
    let j = job(&file);
    engine::run(&tq, &j).unwrap();
    lose_checkpoint(&state);
    write_rows(&file, &rows[..2]);
    for _ in 0..2 {
        assert!(engine::run(&tq, &j).unwrap().skipped);
        let p = local::position(&state, ENTRY).unwrap().unwrap();
        assert_eq!(p.h, Some(Revision::Int(30)));
        assert_eq!(p.b, Some(Revision::Int(20)));
    }
    write_rows(&file, &rows);
    let r = engine::run(&tq, &j).unwrap();
    assert!(r.skipped);
    assert_eq!((r.stats.new, r.stats.repeated), (0, 2));
    assert_eq!(local::deliveries(&state, ENTRY, 0).unwrap().len(), 1);
}

#[test]
fn cold_rows_and_observations_are_saved_without_post() {
    for overlap in [Overlap::Rows(2), Overlap::Nanos(60_000_000_000)] {
        let (_d, file, state) = setup(&[(1, 10), (2, 20), (3, 30)]);
        let tq = Local::open(&state, contracts()).unwrap();
        let j = job_mode(
            ENTRY,
            &file,
            Mode::Incremental {
                overlap,
                upper: Upper::Max,
            },
        );
        engine::run(&tq, &j).unwrap();
        lose_checkpoint(&state);
        assert!(engine::run(&tq, &j).unwrap().skipped);
        let p = local::position(&state, ENTRY).unwrap().unwrap();
        assert_eq!(p.batches, 1);
        assert_eq!(p.h, Some(Revision::Int(30)));
        if matches!(overlap, Overlap::Rows(_)) {
            assert_eq!(p.b, Some(Revision::Int(20)));
            assert_eq!(engine::run(&tq, &j).unwrap().stats.read, 2);
        } else {
            assert_eq!(p.cursor.observations.len(), 1);
            assert_eq!(p.cursor.observations[0].high, 30);
            assert_eq!(p.b, None);
        }
    }
}

#[test]
fn damaged_checkpoint_never_triggers_cold_recovery_and_orphan_is_removed() {
    let (_d, file, state) = setup(&[(1, 10)]);
    let tq = Local::open(&state, contracts()).unwrap();
    let j = job(&file);
    engine::run(&tq, &j).unwrap();
    let dir = state.join("entries/raw.ORDERS/g0");
    let orphan = dir.join(".tmp12345");
    std::fs::write(&orphan, b"not saved").unwrap();
    engine::run(&tq, &j).unwrap();
    assert!(!orphan.exists());
    for bytes in [
        "",
        "{\"position\":",
        "invalid",
        "{}",
        r#"{"position":null}"#,
    ] {
        let path = dir.join("checkpoint.json");
        std::fs::write(&path, bytes).unwrap();
        assert!(format!("{:#}", engine::run(&tq, &j).unwrap_err()).contains("повреждено"));
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
        assert_eq!(local::deliveries(&state, ENTRY, 0).unwrap().len(), 1);
    }
}

#[test]
fn lost_checkpoint_during_unknown_frozen_attempt_blocks_reread() {
    let (_d, file, state) = setup(&[(1, 10)]);
    let j = job(&file);
    let interrupted = Interrupted {
        local: Local::open(&state, contracts()).unwrap().with_faults(
            ENTRY,
            Faults {
                slow_check: 1,
                ..Default::default()
            },
        ),
        posts: Default::default(),
        conflict: false,
    };
    engine::run(&interrupted, &j).unwrap_err();
    lose_checkpoint(&state);
    let e = engine::run(&interrupted.local, &j).unwrap_err();
    assert!(format!("{e:#}").contains("исход попытки"));
    assert!(local::position(&state, ENTRY).unwrap().is_none());
    assert!(local::accepted(&state, ENTRY).unwrap().is_empty());
}

#[test]
fn operator_retry_and_confirmed_discard_after_final_refusal() {
    for action in ["retry", "discard", "conflict"] {
        let (dir, file, state) = setup(&[(1, 10)]);
        let config = dir.path().join("operator.lua");
        std::fs::write(
            &config,
            r#"return { ["raw.ORDERS"]=sync.json("src.jsonl"):incremental() }"#,
        )
        .unwrap();
        std::fs::write(
            config.with_extension("contracts.json"),
            serde_json::to_vec(&contracts()).unwrap(),
        )
        .unwrap();
        let j = typeql_sync::config::load(&config).unwrap().jobs.remove(0);
        let b = Interrupted {
            local: Local::open(&state, contracts()).unwrap().with_faults(
                ENTRY,
                Faults {
                    reject_version: Some(1),
                    ..Default::default()
                },
            ),
            posts: Default::default(),
            conflict: action == "conflict",
        };
        let report = engine::run(&b, &j).unwrap();
        assert!(matches!(report.outcome, Outcome::Rejected { .. }));
        let sent = b.posts.lock().unwrap()[0].clone();
        let cmd = |verb: &str, args: &[&str]| {
            std::process::Command::new(env!("CARGO_BIN_EXE_typeql-sync"))
                .args(["recover", verb])
                .arg(&config)
                .arg(ENTRY)
                .args(args)
                .arg("--state")
                .arg(&state)
                .output()
                .unwrap()
        };
        write_rows(&file, &[(2, 20)]);
        if action == "discard" {
            assert!(!cmd("discard", &[]).status.success());
            assert!(!cmd("discard", &["--confirm-cleared", "2"]).status.success());
            let blocked = cmd("discard", &["--confirm-cleared", "1"]);
            assert!(!blocked.status.success());
            assert!(String::from_utf8_lossy(&blocked.stderr).contains("строки черновика"));
            let draft = state.join("drafts").join(&sent.attempt_id);
            assert!(draft.exists());
            // Только тестовый оператор имеет право убрать строки.
            std::fs::remove_dir_all(draft).unwrap();
            let out = cmd("discard", &["--confirm-cleared", "1"]);
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                local::accepted(&state, ENTRY).unwrap(),
                [Pair::new(Id::Int(2), Revision::Int(20))]
            );
        } else {
            std::fs::remove_file(&file).unwrap();
            let out = cmd("retry", &[]);
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                local::accepted(&state, ENTRY).unwrap(),
                [Pair::new(Id::Int(1), Revision::Int(10))]
            );
            assert_eq!(
                local::deliveries(&state, ENTRY, 0).unwrap()[0].attempt_id,
                sent.attempt_id
            );
        }
        assert!(!cmd("retry", &[]).status.success());
        assert_eq!(local::position(&state, ENTRY).unwrap().unwrap().batches, 1);
    }
}

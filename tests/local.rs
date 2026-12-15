//! Прямые проверки локального сервиса поставки (`local::Local`) без движка:
//! рестарт после опубликованного `finish` с потерянным ответом, отказ одной
//! ветви снимка, ожидание долгой проверки, запрет второй публикации до исхода,
//! смешение типов `id` и блокировка двух писателей. Только синтетика.

use std::path::Path;

use typeql_sync::local::{self, Local};
use typeql_sync::model::*;
use typeql_sync::physical;

const ENTRY: &str = "raw.ORDERS";

/// Один вход, две объявленные ветви: снимок обязан покрыть обе.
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
    Local::open(state, contracts()).expect("локальный TypeQL")
}

fn window(tq: &Local) -> Window {
    tq.overlap(&OverlapRequest {
        entry: ENTRY.to_string(),
        generation: None,
        scope: WindowScope::All,
    })
    .expect("окно входа")
}

fn position(h: i64) -> Position {
    Position {
        b: Some(Revision::Int(h)),
        h: Some(Revision::Int(h)),
        ..Position::default()
    }
}

/// Полный снимок обеих ветвей: ветвь 1 получает указанные состояния, ветвь 2 —
/// пустую часть. Возвращает идентификатор попытки и исход `finish`.
fn publish_snapshot(
    tq: &Local,
    expected: Option<Position>,
    rows: &[(Id, i64)],
    h: i64,
) -> (String, anyhow::Result<Outcome>) {
    let prepared = match tq.prepare(&PrepareRequest {
        entry: ENTRY.to_string(),
        generation: 0,
        expected,
        branches: vec![1, 2],
    }) {
        Ok(p) => p,
        // Отказ в черновике — такой же исход попытки для вызывающего.
        Err(e) => return (String::new(), Err(e)),
    };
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
            tq.write_part(&prepared.attempt_id, block)
                .expect("блок записан");
        }
        parts.push(physical::part_summary(schema, &blocks).expect("сводка части"));
    }
    let out = tq.finish(&FinishRequest {
        attempt_id: prepared.attempt_id.clone(),
        kind: BatchKind::Snapshot,
        parts,
        position: position(h),
    });
    (prepared.attempt_id, out)
}

/// Только черновик, без публикации.
fn start(tq: &Local, expected: Option<Position>) -> anyhow::Result<Prepared> {
    tq.prepare(&PrepareRequest {
        entry: ENTRY.to_string(),
        generation: 0,
        expected,
        branches: vec![1, 2],
    })
}

/// Может ли другой процесс взять вход.
fn entry_is_free(state: &Path) -> bool {
    open(state)
        .overlap(&OverlapRequest {
            entry: ENTRY.to_string(),
            generation: None,
            scope: WindowScope::All,
        })
        .is_ok()
}

fn ids(rows: &[(i64, i64)]) -> Vec<(Id, i64)> {
    rows.iter().map(|(id, r)| (Id::Int(*id), *r)).collect()
}

/// Рестарт после опубликованного `finish` с потерянным ответом: попытка видна в
/// `overlap`, новая публикация до исхода запрещена, исход даёт `status`, а
/// следующая поставка получает новый номер и старую не переписывает.
#[test]
fn lost_response_is_resolved_by_status_after_restart() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");

    let tq = open(&state).with_faults(
        ENTRY,
        Faults {
            drop_response: true,
            ..Faults::default()
        },
    );
    let (attempt, out) = publish_snapshot(&tq, None, &ids(&[(1, 10), (2, 20)]), 20);
    let err = format!("{:#}", out.expect_err("ответ потерян"));
    assert!(err.contains("связь потеряна"), "{err}");
    assert!(
        local::position(&state, ENTRY).expect("позиция").is_none(),
        "прогресс не опережает приём"
    );
    drop(tq); // рестарт процесса: блокировка входа снята

    let tq = open(&state);
    let w = window(&tq);
    let pending = w
        .pending
        .expect("незавершённая попытка видна после рестарта");
    assert_eq!(pending.attempt_id, attempt);
    assert!(pending.published, "манифест был опубликован");
    assert!(w.position.is_none(), "позиция ещё не принята");

    // До выяснения исхода новая поставка того же входа не начинается.
    let blocked = publish_snapshot(&tq, None, &ids(&[(3, 30)]), 30)
        .1
        .expect_err("вторая публикация до исхода запрещена");
    let text = format!("{blocked:#}");
    assert!(text.contains("status"), "{text}");

    let accepted = match tq.status(&attempt).expect("исход по идентификатору")
    {
        Outcome::Accepted(p) => p,
        other => panic!("ожидался приём: {other:?}"),
    };
    assert_eq!(accepted.batches, 1);
    // Повторный status ничего не публикует заново.
    assert_eq!(
        tq.status(&attempt).expect("повтор"),
        Outcome::Accepted(accepted.clone())
    );
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 2);
    assert!(
        window(&tq).pending.is_none(),
        "исход выдан, попытка закрыта"
    );

    // Новая поставка — новый номер, принятая остаётся неизменной.
    let (_, out) = publish_snapshot(&tq, Some(accepted), &ids(&[(1, 10), (2, 20), (3, 30)]), 30);
    match out.expect("вторая поставка") {
        Outcome::Accepted(p) => assert_eq!(p.batches, 2),
        other => panic!("ожидался приём: {other:?}"),
    }
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 5);
}

/// Отказ одной из двух ветвей отклоняет весь снимок: позиции нет, пар нет.
#[test]
fn rejected_branch_rejects_whole_snapshot() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");
    let tq = open(&state).with_faults(
        ENTRY,
        Faults {
            reject_version: Some(2),
            ..Faults::default()
        },
    );

    let (attempt, out) = publish_snapshot(&tq, None, &ids(&[(1, 10)]), 10);
    match out.expect("исход получен") {
        Outcome::Rejected { attempt_id, reason } => {
            assert_eq!(attempt_id, attempt);
            assert!(reason.contains("ветви 2"), "{reason}");
        }
        other => panic!("ожидался отказ: {other:?}"),
    }
    assert!(local::position(&state, ENTRY).expect("позиция").is_none());
    assert!(local::accepted(&state, ENTRY).expect("пары").is_empty());
}

/// Долгая проверка: пока исход неизвестен, позиция стоит, а новый `prepare`
/// того же входа запрещён.
#[test]
fn slow_check_holds_position_and_blocks_next_batch() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");
    let tq = open(&state).with_faults(
        ENTRY,
        Faults {
            slow_check: 2,
            ..Faults::default()
        },
    );

    let (attempt, out) = publish_snapshot(&tq, None, &ids(&[(1, 10)]), 10);
    assert_eq!(
        out.expect("проверка начата"),
        Outcome::Checking {
            attempt_id: attempt.clone()
        }
    );
    for _ in 0..2 {
        assert!(matches!(
            tq.status(&attempt).expect("ход проверки"),
            Outcome::Checking { .. }
        ));
        assert!(
            local::position(&state, ENTRY).expect("позиция").is_none(),
            "позиция не двигается до исхода"
        );
        let err = publish_snapshot(&tq, None, &ids(&[(2, 20)]), 20)
            .1
            .expect_err("новая поставка до исхода запрещена");
        assert!(format!("{err:#}").contains("status"));
    }
    match tq.status(&attempt).expect("исход") {
        Outcome::Accepted(p) => assert_eq!(p.batches, 1),
        other => panic!("ожидался приём: {other:?}"),
    }
}

/// Один `id` целым, другой текстом в одной поставке: физическая схема ключа
/// разъехалась бы, поэтому вся поставка отклоняется.
#[test]
fn mixed_id_kinds_in_one_batch_are_rejected() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");
    let tq = open(&state);

    let rows = vec![(Id::Int(1), 10), (Id::Text("a".to_string()), 20)];
    match publish_snapshot(&tq, None, &rows, 20)
        .1
        .expect("исход получен")
    {
        Outcome::Rejected { reason, .. } => {
            assert!(reason.contains("разные типы ключа"), "{reason}")
        }
        other => panic!("ожидался отказ: {other:?}"),
    }
    assert!(local::position(&state, ENTRY).expect("позиция").is_none());
}

/// Два писателя на один вход: второй получает ошибку, а не вторую поставку.
#[test]
fn second_writer_is_refused() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");
    let first = open(&state);
    window(&first); // блокировка входа взята

    let second = open(&state);
    let err = second
        .overlap(&OverlapRequest {
            entry: ENTRY.to_string(),
            generation: None,
            scope: WindowScope::All,
        })
        .expect_err("второй писатель не допускается");
    let text = format!("{err:#}");
    assert!(text.contains("другой писатель"), "{text}");

    // После ухода первого писателя вход снова доступен.
    drop(first);
    assert!(window(&second).position.is_none());
}

/// Повторный `status` закрытой попытки не должен отпускать вход, пока открыт
/// черновик следующей поставки: иначе второй писатель войдёт в активную работу.
#[test]
fn status_of_old_attempt_keeps_lock_of_open_draft() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");
    let tq = open(&state);

    let (first, out) = publish_snapshot(&tq, None, &ids(&[(1, 10)]), 10);
    let accepted = match out.expect("первая поставка") {
        Outcome::Accepted(p) => p,
        other => panic!("ожидался приём: {other:?}"),
    };

    let draft = start(&tq, Some(accepted)).expect("черновик следующей поставки");
    assert!(!entry_is_free(&state), "черновик держит вход");

    // Повтор исхода прошлой попытки — чтение, а не завершение текущей работы.
    assert!(matches!(
        tq.status(&first).expect("повторный исход"),
        Outcome::Accepted(_)
    ));
    assert!(
        !entry_is_free(&state),
        "вход отпущен при открытом черновике {}",
        draft.attempt_id
    );
}

/// Номер поставки: прерванный черновик номер не тратит, опубликованный и
/// отклонённый — тратит, его нельзя занять заново.
#[test]
fn batch_number_is_spent_only_by_publication() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");

    let tq = open(&state);
    let accepted = match publish_snapshot(&tq, None, &ids(&[(1, 10)]), 10)
        .1
        .expect("первая поставка")
    {
        Outcome::Accepted(p) => p,
        other => panic!("ожидался приём: {other:?}"),
    };
    drop(tq);

    let tq = open(&state).with_faults(
        ENTRY,
        Faults {
            reject_version: Some(2),
            ..Faults::default()
        },
    );
    let draft = start(&tq, Some(accepted.clone())).expect("черновик");
    assert_eq!(draft.batch_id, "2");
    tq.abort(&draft.attempt_id).expect("черновик прерван");

    // Прерванный черновик ничего не опубликовал: номер свободен.
    let again = start(&tq, Some(accepted.clone())).expect("черновик заново");
    assert_eq!(again.batch_id, "2", "прерванный черновик не тратит номер");
    tq.abort(&again.attempt_id).expect("черновик прерван");

    match publish_snapshot(&tq, Some(accepted.clone()), &ids(&[(2, 20)]), 20)
        .1
        .expect("исход получен")
    {
        Outcome::Rejected { .. } => {}
        other => panic!("ожидался отказ: {other:?}"),
    }
    drop(tq);

    let tq = open(&state);
    let next = start(&tq, Some(accepted)).expect("черновик после отказа");
    assert_ne!(
        next.batch_id, "2",
        "номер опубликованной отклонённой поставки занят"
    );
}

/// Блоки черновика потеряны после публикации: исход — отказ, позиция и
/// принятые пары не меняются. Пропажу имитируем удалением каталога черновиков
/// состояния, остальное состояние не трогаем.
#[test]
fn lost_draft_blocks_do_not_advance_position() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");
    let tq = open(&state).with_faults(
        ENTRY,
        Faults {
            drop_response: true,
            ..Faults::default()
        },
    );

    let (attempt, out) = publish_snapshot(&tq, None, &ids(&[(1, 10)]), 10);
    assert!(out.is_err(), "ответ потерян после публикации");
    let drafts = state.join("drafts");
    assert!(drafts.exists(), "черновик был записан");
    std::fs::remove_dir_all(&drafts).expect("блоки поставки потеряны");

    match tq.status(&attempt).expect("исход после потери блоков") {
        Outcome::Rejected { reason, .. } => assert!(!reason.is_empty()),
        other => panic!("принят неполный состав поставки: {other:?}"),
    }
    assert!(
        local::position(&state, ENTRY).expect("позиция").is_none(),
        "позиция не опережает приём"
    );
    assert!(local::accepted(&state, ENTRY).expect("пары").is_empty());
}

/// Второй процесс не решает чужую опубликованную попытку: пока первый `Local`
/// держит вход, прямой `status` не берёт замок и ничего не принимает. После
/// освобождения входа тот же вызов возвращает исход.
#[test]
fn status_from_second_local_waits_for_entry_lock() {
    let dir = tempfile::tempdir().expect("временный каталог");
    let state = dir.path().join("state");

    let first = open(&state).with_faults(
        ENTRY,
        Faults {
            drop_response: true,
            ..Faults::default()
        },
    );
    let (attempt, out) = publish_snapshot(&first, None, &ids(&[(1, 10)]), 10);
    assert!(out.is_err(), "ответ потерян после публикации");

    // Второй писатель видит занятый вход и не решает попытку за первого.
    let second = open(&state);
    let err = format!("{:#}", second.status(&attempt).expect_err("вход занят"));
    assert!(err.contains("другой писатель"), "{err}");
    assert!(
        local::position(&state, ENTRY).expect("позиция").is_none(),
        "чужая попытка не принята"
    );

    drop(first); // первый процесс ушёл, замок снят
    match second.status(&attempt).expect("исход после освобождения") {
        Outcome::Accepted(p) => assert_eq!(p.batches, 1),
        other => panic!("ожидался приём: {other:?}"),
    }
    assert_eq!(local::accepted(&state, ENTRY).expect("пары").len(), 1);
}

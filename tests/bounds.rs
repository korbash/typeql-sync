//! Регрессии по разбору записи и границам опроса: повторы ключей верхнего
//! уровня, разбор времени, вычитание перекрытия и диагностика отката максимума
//! и смены шкалы. Только синтетика.

use typeql_sync::model::*;
use typeql_sync::source::{RowsWindow, revision_plan};

fn t(s: &str) -> Revision {
    Revision::parse_time(s).expect("время разобрано")
}

fn pos(b: Option<Revision>, h: Option<Revision>) -> Position {
    Position {
        b,
        h,
        snapshot_done: true,
        ..Position::default()
    }
}

fn incr(overlap: Overlap) -> Mode {
    Mode::Incremental {
        overlap,
        upper: Upper::Max,
    }
}

// --- разбор записи: повторы ключей верхнего уровня ------------------------

#[test]
fn duplicate_key_of_state_is_rejected_at_once() {
    for line in [
        br#"{"id":1,"id":2,"revision":10}"#.as_slice(),
        br#"{"id":1,"revision":10,"revision":20}"#.as_slice(),
    ] {
        let err = Record::from_bytes(line).expect_err("повтор ключа состояния");
        assert!(err.to_string().contains("больше одного раза"), "{err}");
    }
}

#[test]
fn duplicate_payload_field_surfaces_only_on_labels() {
    let mut rec = Record::from_bytes(br#"{"id":1,"revision":10,"amount":1,"amount":2}"#)
        .expect("ключ состояния однозначен");
    // Пара читается: известную запись пропускаем, не разбирая нагрузку.
    assert_eq!(rec.pair(), Pair::new(Id::Int(1), Revision::Int(10)));
    let err = rec.take_labels().expect_err("нагрузка неоднозначна");
    assert!(err.to_string().contains("amount"), "{err}");
}

#[test]
fn trailing_data_rejected_and_number_precision_kept() {
    assert!(Record::from_bytes(br#"{"id":1,"revision":10} {"id":2,"revision":20}"#).is_err());
    assert!(Record::from_bytes(br#"{"id":1,"revision":10}"#).is_ok());

    let big = "9007199254740993000000000000";
    let rec = Record::from_bytes(format!(r#"{{"id":1,"revision":10,"amount":{big}}}"#).as_bytes())
        .expect("запись разобрана");
    assert_eq!(rec.fields["amount"].to_string(), big);
}

// --- время revision -------------------------------------------------------

#[test]
fn nanos_kept_and_longer_fraction_rejected() {
    let a = t("2026-12-16T10:15:00.123456789Z");
    let b = t("2026-12-16T10:15:00.123456788Z");
    assert_ne!(a, b, "наносекунды различимы");

    // Больше девяти знаков chrono отбросил бы молча и слил разные пары в одну.
    for s in [
        "2026-12-16T10:15:00.1234567891Z",
        "2026-12-16T10:15:00.1234567899Z",
    ] {
        assert!(Revision::parse_time(s).is_err(), "принято лишнее: {s}");
        assert!(
            !FieldType::Timestamp.accepts(&serde_json::json!(s)),
            "Timestamp принял лишнее: {s}"
        );
    }
    assert!(FieldType::Timestamp.accepts(&serde_json::json!("2026-12-16T10:15:00.123456789Z")));
}

// --- B = H − overlap ------------------------------------------------------

#[test]
fn overlap_subtraction() {
    assert_eq!(
        t("2026-12-16T10:15:00Z")
            .minus(&Overlap::Nanos(2_000_000_000))
            .unwrap(),
        t("2026-12-16T10:14:58Z")
    );
    assert_eq!(
        Revision::Int(100).minus(&Overlap::Num(10)).unwrap(),
        Revision::Int(90)
    );
}

#[test]
fn zero_overlap_fits_any_scale() {
    let time = t("2026-12-16T10:15:00Z");
    for o in [
        Overlap::Zero,
        Overlap::Num(0),
        Overlap::Nanos(0),
        Overlap::Rows(0),
    ] {
        assert_eq!(
            Revision::Int(100).minus(&o).unwrap(),
            Revision::Int(100),
            "{o:?}"
        );
        assert_eq!(time.minus(&o).unwrap(), time, "{o:?}");
    }
}

#[test]
fn foreign_scale_and_negative_overlap_rejected() {
    let time = t("2026-12-16T10:15:00Z");
    assert!(Revision::Int(100).minus(&Overlap::Nanos(1)).is_err());
    assert!(time.minus(&Overlap::Num(1)).is_err());
    assert!(Revision::Int(100).minus(&Overlap::Num(-1)).is_err());
    assert!(time.minus(&Overlap::Nanos(-1)).is_err());
}

#[test]
fn overflow_does_not_shift_bound_forward() {
    // i128 вне i64: усечение дало бы границу в будущем вместо ошибки.
    let huge = Overlap::Nanos(i128::from(i64::MAX) + 1);
    assert!(t("2026-12-16T10:15:00Z").minus(&huge).is_err());
    assert!(Revision::Int(i64::MIN).minus(&Overlap::Num(1)).is_err());
}

// --- план опроса ----------------------------------------------------------

#[test]
fn max_rollback_detected_against_previous_h() {
    // H = 100, B = 90, новый максимум 95 — откат, хотя 95 ≥ B.
    let prev = pos(Some(Revision::Int(90)), Some(Revision::Int(100)));
    let err = revision_plan(
        &incr(Overlap::Num(10)),
        Some(&prev),
        Some(Revision::Int(95)),
        None,
    )
    .expect_err("откат максимума должен быть ошибкой");
    assert!(err.to_string().contains("откат"), "{err}");

    // Тот же откат виден и когда B ещё не сохранена.
    let prev_no_b = pos(None, Some(Revision::Int(100)));
    assert!(
        revision_plan(
            &incr(Overlap::Zero),
            Some(&prev_no_b),
            Some(Revision::Int(95)),
            None
        )
        .is_err()
    );

    // Рост максимума — обычный опрос: читаем от принятой B.
    let plan = revision_plan(
        &incr(Overlap::Num(10)),
        Some(&prev),
        Some(Revision::Int(120)),
        None,
    )
    .unwrap();
    assert_eq!(plan.lower, Some(Revision::Int(90)));
    assert_eq!(plan.fresh, Some(Revision::Int(110)));
    assert_eq!(plan.upper, Some(Revision::Int(120)));
    assert_eq!(plan.kind, BatchKind::Delta);
}

#[test]
fn scale_change_stops_the_entry() {
    let prev = pos(None, Some(t("2026-12-16T10:15:00Z")));
    let err = revision_plan(
        &incr(Overlap::Zero),
        Some(&prev),
        Some(Revision::Int(5)),
        None,
    )
    .expect_err("смена шкалы должна быть ошибкой");
    assert!(err.to_string().contains("шкал"), "{err}");

    // Полное чтение тоже не меняет шкалу молча.
    assert!(revision_plan(&Mode::Full, Some(&prev), Some(Revision::Int(5)), None).is_err());
}

#[test]
fn missing_max_alone_is_allowed() {
    let prev = pos(Some(Revision::Int(90)), Some(Revision::Int(100)));
    // Пустой источник: H неизвестен — это не откат.
    let plan = revision_plan(&incr(Overlap::Num(10)), Some(&prev), None, None).unwrap();
    assert_eq!(plan.upper, None);
    assert_eq!(plan.fresh, None);
    // Полное чтение: строки могли исчезнуть, нижней границы нет.
    let plan = revision_plan(&Mode::Full, Some(&prev), Some(Revision::Int(95)), None).unwrap();
    assert_eq!(plan.lower, None);
    assert_eq!(plan.fresh, Some(Revision::Int(95)));
}

#[test]
fn rows_bound() {
    // rows(0): B = H, вся граничная группа.
    let mut w = RowsWindow::new(0);
    w.push(Revision::Int(40));
    assert_eq!(w.bound(Some(&Revision::Int(100))), Some(Revision::Int(100)));

    // 1, 40, 40, 40, 98, 100 при rows(3): B = 40.
    let mut w = RowsWindow::new(3);
    for r in [1, 40, 40, 40, 98, 100] {
        w.push(Revision::Int(r));
    }
    assert_eq!(w.bound(Some(&Revision::Int(100))), Some(Revision::Int(40)));
    let plan = revision_plan(
        &incr(Overlap::Rows(3)),
        Some(&pos(Some(Revision::Int(1)), Some(Revision::Int(100)))),
        Some(Revision::Int(100)),
        w.bound(Some(&Revision::Int(100))),
    )
    .unwrap();
    assert_eq!(plan.fresh, Some(Revision::Int(40)));

    // Строк меньше N — нижняя граница свежей части открыта.
    let mut w = RowsWindow::new(5);
    w.push(Revision::Int(7));
    assert_eq!(w.bound(Some(&Revision::Int(7))), None);
}

#[test]
fn first_run_is_snapshot_without_lower_bound() {
    let plan = revision_plan(
        &incr(Overlap::Num(10)),
        None,
        Some(Revision::Int(100)),
        None,
    )
    .unwrap();
    assert_eq!(plan.kind, BatchKind::Snapshot);
    assert_eq!(plan.lower, None);
    assert_eq!(plan.fresh, Some(Revision::Int(90)));
}

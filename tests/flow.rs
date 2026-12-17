//! Сквозные проверки через CLI: `typeql-sync <config.lua> <вход> --state <каталог>`.
//! Только синтетика, состояние — во временном каталоге, внешних систем нет.
//!
//! Что проверяется здесь и не дублируется в `tests/window.rs` и внутренних
//! тестах маршрутизации:
//! * поставленный пример `examples/` целиком: V1 → V2 → V1, явный Deleted,
//!   повтор известной пары после границы `write` и второй запуск без поставки;
//! * повтор старой пары с неизвестной нагрузкой и новая ревизия с прежними значениями;
//! * неизвестная форма новой пары: отказ без публикации, прогресс не двинулся,
//!   строки отказавшего опроса не потеряны;
//! * появление V2 через поле с `default`: старая пара остаётся в V1, новая — в V2;
//! * исчезновение строки без ложного удаления и явный Deleted в окне;
//! * `--all`: отказ одного входа не мешает соседнему.

use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;
use typeql_sync::local;
use typeql_sync::model::{Id, Revision};

const BIN: &str = env!("CARGO_BIN_EXE_typeql-sync");

struct Run {
    code: i32,
    out: String,
    err: String,
}

impl Run {
    /// Строка итога есть в выводе. Иначе тест показывает оба потока целиком.
    fn has(&self, needle: &str) -> &Run {
        assert!(
            self.out.contains(needle) || self.err.contains(needle),
            "в выводе нет {needle:?}\nкод {}\nstdout:\n{}\nstderr:\n{}",
            self.code,
            self.out,
            self.err
        );
        self
    }
    fn code(&self, want: i32) -> &Run {
        assert_eq!(
            self.code, want,
            "код возврата\nstdout:\n{}\nstderr:\n{}",
            self.out, self.err
        );
        self
    }
}

/// Запуск CLI: конфиг `sync.lua` берётся из `cwd`, состояние — из `state`.
fn cli(cwd: &Path, state: &Path, args: &[&str]) -> Run {
    let mut cmd = Command::new(BIN);
    cmd.current_dir(cwd).arg("sync.lua");
    cmd.args(args).arg("--state").arg(state);
    let o = cmd.output().expect("запуск typeql-sync");
    Run {
        code: o.status.code().unwrap_or(-1),
        out: String::from_utf8_lossy(&o.stdout).into_owned(),
        err: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

/// Синтетический рабочий каталог: конфиг, контракты, данные и своё состояние.
struct Case {
    dir: TempDir,
    state: TempDir,
}

impl Case {
    fn new(lua: &str, contracts: serde_json::Value) -> Case {
        let case = Case {
            dir: tempfile::tempdir().expect("каталог конфигурации"),
            state: tempfile::tempdir().expect("каталог состояния"),
        };
        case.write("sync.lua", lua);
        case.write(
            "sync.contracts.json",
            &serde_json::to_string_pretty(&contracts).expect("контракты"),
        );
        case
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.dir.path().join(name), text).expect("запись файла");
    }

    /// Переписать поток JSONL: следующий запуск видит новый срез источника.
    fn rows(&self, name: &str, lines: &[&str]) {
        self.write(name, &format!("{}\n", lines.join("\n")));
    }

    fn run(&self, args: &[&str]) -> Run {
        cli(self.dir.path(), self.state.path(), args)
    }
}

/// Две ветви на вход: явный Deleted и V1 с одной колонкой. Номера схем и имена
/// таблиц разные, как и в поставленном примере.
fn branches(entry: &str) -> serde_json::Value {
    let tag = entry.replace('.', "_").to_uppercase();
    serde_json::json!({
        "generation": 0,
        "branches": [
            { "version": 0, "schema_version": 3, "table": format!("{tag}_DELETED"), "fields": [] },
            { "version": 1, "schema_version": 5, "table": format!("{tag}_V1"),
              "fields": [{ "name": "amount", "type": "int" }] }
        ]
    })
}

fn contracts(entries: &[&str]) -> serde_json::Value {
    let map: serde_json::Map<String, serde_json::Value> = entries
        .iter()
        .map(|e| (e.to_string(), branches(e)))
        .collect();
    serde_json::json!({ "entries": map })
}

/// Простой конфиг одного входа на JSONL.
fn one_entry(entry: &str, file: &str) -> String {
    format!(
        "return {{ [\"{entry}\"] = sync.json(\"{file}\"):incremental {{ overlap = 100 }}:batch {{ read = 2, write = 10 }} }}"
    )
}

// ---------------------------------------------------------------------------

fn examples_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("examples")
}

/// Поставленный пример: V1 → V2 → V1, явный Deleted, повтор известной пары
/// после границы `write` с плохой меткой и совсем другой нагрузкой.
/// Второй запуск с теми же данными не создаёт поставку.
#[test]
fn пример_проходит_и_повторяется() {
    let state = tempfile::tempdir().expect("каталог состояния");
    let dir = examples_dir();

    let first = cli(&dir, state.path(), &["raw.ORDERS"]);
    first.code(0);
    // 8 строк, из них одна — повтор пары (1, 10): пропущена до разбора нагрузки,
    // поэтому ни `_version` = 99, ни посторонние поля вход не останавливают.
    // Блоки: по два в V1 и V2 (второй неполный) и один неполный в Deleted.
    first.has("read=8 repeated=1 new=7 rejected=0 blocks=5 [v0=1 v1=3 v2=3]");
    first.has("принято, всего принято поставок 1");

    // Повторное чтение того же окна: все пары уже приняты, новых состояний нет,
    // границы не сдвинулись — поставки нет, позиция сохранена.
    let second = cli(&dir, state.path(), &["raw.ORDERS"]);
    second.code(0);
    second.has("read=8 repeated=8 new=0 rejected=0 blocks=0 []");
    second.has("без поставки");
}

/// Повтор старой пары с неизвестной нагрузкой пропускается, а новая ревизия
/// с прежними значениями сохраняется как новое состояние.
#[test]
fn повтор_с_чужой_нагрузкой_и_новая_ревизия_с_теми_же_значениями() {
    let case = Case::new(&one_entry("raw.T", "rows.jsonl"), contracts(&["raw.T"]));
    let base = [
        r#"{"id": 1, "revision": 1, "amount": 5}"#,
        r#"{"id": 2, "revision": 1, "amount": 7}"#,
    ];
    case.rows("rows.jsonl", &base);
    case.run(&["raw.T"])
        .code(0)
        .has("new=2")
        .has("всего принято поставок 1");

    case.rows(
        "rows.jsonl",
        &[
            base[0],
            base[1],
            // известная пара (1, 1) с формой, которой нет ни в одной ветви
            r#"{"id": 1, "revision": 1, "сумма": "???", "amount": null}"#,
            // новая ревизия с теми же значениями: это новое состояние истории
            r#"{"id": 1, "revision": 2, "amount": 5}"#,
        ],
    );
    case.run(&["raw.T"])
        .code(0)
        .has("read=4 repeated=3 new=1 rejected=0")
        .has("принято, всего принято поставок 2");
}

/// Неизвестная форма новой пары останавливает вход: прогресс не двигается,
/// поставка не публикуется, а годные строки того же опроса не теряются.
#[test]
fn неизвестная_форма_не_публикует_и_не_теряет_строк() {
    let case = Case::new(&one_entry("raw.T", "rows.jsonl"), contracts(&["raw.T"]));
    let a = r#"{"id": 1, "revision": 1, "amount": 5}"#;
    let b = r#"{"id": 2, "revision": 1, "amount": 7}"#;
    let c = r#"{"id": 3, "revision": 2, "amount": 9}"#;
    let bad = r#"{"id": 4, "revision": 2, "weight": 3}"#;

    case.rows("rows.jsonl", &[a, b]);
    case.run(&["raw.T"]).code(0).has("всего принято поставок 1");

    case.rows("rows.jsonl", &[a, b, c, bad]);
    let fail = case.run(&["raw.T"]);
    fail.code(1);
    fail.has("rejected=1");
    fail.has("отказ попытки");

    // Позиция не продвинулась и ничего не опубликовано: после исправления
    // источника годная строка `c` доставляется, номер поставки — второй.
    case.rows("rows.jsonl", &[a, b, c]);
    case.run(&["raw.T"])
        .code(0)
        .has("read=3 repeated=2 new=1 rejected=0")
        // счётчик принятых поставок не вырос на отказавшей публикации
        .has("принято, всего принято поставок 2");
}

/// Исчезновение строки не создаёт удаления. Явный Deleted принят и виден
/// в окне: на следующем опросе он пропускается как известная пара.
#[test]
fn исчезновение_не_удаляет_а_явный_deleted_виден_в_окне() {
    let case = Case::new(&one_entry("raw.T", "rows.jsonl"), contracts(&["raw.T"]));
    let a = r#"{"id": 1, "revision": 1, "amount": 5}"#;
    let b = r#"{"id": 2, "revision": 1, "amount": 7}"#;
    let del = r#"{"id": 1, "revision": 2, "_deleted": true}"#;

    case.rows("rows.jsonl", &[a, b]);
    case.run(&["raw.T"])
        .code(0)
        .has("new=2")
        .has("всего принято поставок 1");

    // Строка 2 исчезла из выборки — состояний Deleted от этого не появляется.
    case.rows("rows.jsonl", &[a, del]);
    case.run(&["raw.T"])
        .code(0)
        .has("read=2 repeated=1 new=1 rejected=0")
        .has("[v0=1]")
        .has("принято, всего принято поставок 2");

    case.rows("rows.jsonl", &[a, del]);
    case.run(&["raw.T"])
        .code(0)
        .has("read=2 repeated=2 new=0")
        .has("без поставки");
}

/// Пример границ из README §3: опрос с `overlap = sync.seconds(2)`.
/// H = 10:15:00 даёт B = 10:14:58; следующий опрос читает от 10:14:58
/// включительно до 10:29:58 и видит поздно появившуюся строку с меньшим `id`
/// ровно на нижней границе. Закрытый интервал не перечитывается третий раз.
#[test]
fn перекрытие_в_секундах_доставляет_позднюю_строку_на_границе() {
    let lua = r#"
        return {
            ["raw.T"] = sync.json("rows.jsonl")
                :incremental { overlap = sync.seconds(2) }
                :batch { read = 2, write = 10 },
        }
    "#;
    let case = Case::new(lua, contracts(&["raw.T"]));
    let early = r#"{"id": 1, "revision": "2026-12-16T10:00:00Z", "amount": 10}"#;
    // строка той же граничной секунды с большим id — она приходит вовремя
    let on_bound_big = r#"{"id": 5, "revision": "2026-12-16T10:14:58Z", "amount": 50}"#;
    let at_h = r#"{"id": 6, "revision": "2026-12-16T10:15:00Z", "amount": 60}"#;
    // поздняя строка с меньшим id ровно на сохранённой нижней границе
    let on_bound_late = r#"{"id": 2, "revision": "2026-12-16T10:14:58Z", "amount": 20}"#;
    let at_next_h = r#"{"id": 7, "revision": "2026-12-16T10:30:00Z", "amount": 70}"#;

    // Первый опрос: первая дельта, H = 10:15:00, сохранённая B = 10:14:58.
    case.rows("rows.jsonl", &[early, on_bound_big, at_h]);
    case.run(&["raw.T"])
        .code(0)
        .has("read=3 repeated=0 new=3 rejected=0")
        .has("принято, всего принято поставок 1");

    // Второй опрос: читаем [10:14:58, 10:30:00]. Строка 10:00:00 ниже границы
    // и не перечитывается, граничная пара (5, 10:14:58) известна и пропущена,
    // поздняя (2, 10:14:58) доставлена вместе со свежей (7, 10:30:00).
    case.rows(
        "rows.jsonl",
        &[early, on_bound_big, at_h, on_bound_late, at_next_h],
    );
    case.run(&["raw.T"])
        .code(0)
        .has("read=4 repeated=2 new=2 rejected=0")
        .has("принято, всего принято поставок 2");

    // Третий опрос: новая B = 10:29:58, в окне остаётся только строка на H.
    // Закрытый интервал прочитан один раз, повторной поставки нет.
    case.run(&["raw.T"])
        .code(0)
        .has("read=1 repeated=1 new=0 rejected=0")
        .has("без поставки");
}

/// `--all`: входы независимы, отказ одного виден в коде возврата и не мешает
/// соседнему входу завершиться.
#[test]
fn независимые_входы_при_отказе_одного() {
    let lua = r#"
        return {
            ["raw.GOOD"] = sync.json("good.jsonl"):full(),
            ["raw.BAD"]  = sync.json("bad.jsonl"):full(),
        }
    "#;
    let case = Case::new(lua, contracts(&["raw.GOOD", "raw.BAD"]));
    case.rows("good.jsonl", &[r#"{"id": 1, "revision": 1, "amount": 5}"#]);
    // нет обязательного поля `revision` — отказ этого входа, а не всего запуска
    case.rows("bad.jsonl", &[r#"{"id": 1, "amount": 5}"#]);

    let run = case.run(&["--all"]);
    run.code(1);
    run.has("raw.GOOD: read=1 repeated=0 new=1");
    run.has("принято, всего принято поставок 1");
    run.has("raw.BAD");
    run.has("revision");
}

/// Пример со скидкой из README §4. На той же позиции появилась V2: та же
/// нагрузка плюс `discount` с `default`, поэтому форма без скидки подходит
/// обеим версиям. Известная пара пропускается до разбора нагрузки и остаётся
/// в V1 даже с изменённой нагрузкой, а новая пара того же ID с теми же
/// значениями уходит в V2 по правилу `latest`.
#[test]
fn новая_версия_через_default_не_переносит_старую_пару() {
    // V1: только `amount`. V2 добавляет `discount DEFAULT 0`.
    let with_v2 = |v2: bool| {
        let mut branches = serde_json::json!([
            { "version": 1, "schema_version": 5, "table": "T_V1",
              "fields": [{ "name": "amount", "type": "int" }] }
        ]);
        if v2 {
            branches.as_array_mut().unwrap().push(serde_json::json!(
                { "version": 2, "schema_version": 6, "table": "T_V2", "fields": [
                    { "name": "amount", "type": "int" },
                    { "name": "discount", "type": "int", "default": 0 }
                ] }
            ));
        }
        serde_json::json!({ "entries": { "raw.T": { "generation": 0, "branches": branches } } })
    };

    let case = Case::new(&one_entry("raw.T", "rows.jsonl"), with_v2(false));
    let old = r#"{"id": 1, "revision": 1, "amount": 5}"#;
    let other = r#"{"id": 2, "revision": 1, "amount": 7}"#;
    case.rows("rows.jsonl", &[old, other]);
    case.run(&["raw.T"])
        .code(0)
        .has("read=2 repeated=0 new=2 rejected=0 blocks=1 [v1=2]")
        .has("принято, всего принято поставок 1");

    // Объявлена V2. Старая пара (1, 1) приходит с изменённой нагрузкой,
    // подходящей обеим версиям, — она пропущена без разбора полей. Новая
    // пара (1, 2) с прежними значениями подходит обеим и выбирает V2.
    case.write(
        "sync.contracts.json",
        &serde_json::to_string_pretty(&with_v2(true)).expect("контракты с V2"),
    );
    case.rows(
        "rows.jsonl",
        &[
            r#"{"id": 1, "revision": 1, "amount": 9}"#,
            other,
            r#"{"id": 1, "revision": 2, "amount": 5}"#,
        ],
    );
    case.run(&["raw.T"])
        .code(0)
        .has("read=3 repeated=2 new=1 rejected=0 blocks=1 [v2=1]")
        .has("принято, всего принято поставок 2");

    // Повтор обеих ревизий того же ID, причём старая — в форме, которой нет
    // ни в одной ветви: известная пара пропускается до разбора нагрузки.
    case.rows(
        "rows.jsonl",
        &[
            r#"{"id": 1, "revision": 1, "сумма": "???"}"#,
            other,
            r#"{"id": 1, "revision": 2, "amount": 5}"#,
        ],
    );
    case.run(&["raw.T"])
        .code(0)
        .has("read=3 repeated=3 new=0 rejected=0 blocks=0 []")
        .has("без поставки");

    // Физические строки: старая пара осталась в V1 с принятым значением 5,
    // новая пара — одна строка V2 со скидкой из `default`.
    let v1 = local::accepted_rows(case.state.path(), "raw.T", 1).expect("строки V1");
    assert_eq!(
        v1.iter()
            .map(|r| (r.id.clone(), r.revision.clone(), r.values.clone()))
            .collect::<Vec<_>>(),
        vec![
            (Id::Int(1), Revision::Int(1), vec![serde_json::json!(5)]),
            (Id::Int(2), Revision::Int(1), vec![serde_json::json!(7)]),
        ]
    );
    let v2 = local::accepted_rows(case.state.path(), "raw.T", 2).expect("строки V2");
    assert_eq!(
        v2.iter()
            .map(|r| (r.id.clone(), r.revision.clone(), r.values.clone()))
            .collect::<Vec<_>>(),
        vec![(
            Id::Int(1),
            Revision::Int(2),
            vec![serde_json::json!(5), serde_json::json!(0)]
        )]
    );
}

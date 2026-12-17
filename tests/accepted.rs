//! Регрессия только для чтения: `--accepted` выдаёт по строке JSON на каждую
//! зафиксированную поставку. Черновики, отказы и пропущенные опросы в выводе
//! не появляются, данные и пары не читаются.

use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_typeql-sync");

struct Run {
    code: i32,
    out: String,
    err: String,
}

fn cli(cwd: &Path, state: &Path, args: &[&str]) -> Run {
    let o = Command::new(BIN)
        .current_dir(cwd)
        .arg("sync.lua")
        .args(args)
        .arg("--state")
        .arg(state)
        .output()
        .expect("запуск typeql-sync");
    Run {
        code: o.status.code().unwrap_or(-1),
        out: String::from_utf8_lossy(&o.stdout).into_owned(),
        err: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

struct Case {
    dir: TempDir,
    state: TempDir,
}

impl Case {
    fn new(entry: &str) -> Case {
        let case = Case {
            dir: tempfile::tempdir().expect("каталог конфигурации"),
            state: tempfile::tempdir().expect("каталог состояния"),
        };
        let lua = format!(
            "return {{ [\"{entry}\"] = sync.json(\"rows.jsonl\"):full():batch {{ read = 2, write = 10 }} }}"
        );
        let tag = entry.replace('.', "_").to_uppercase();
        let contracts = serde_json::json!({ "entries": { entry: {
            "generation": 0,
            "branches": [
                { "version": 0, "schema_version": 3, "table": format!("{tag}_DELETED"), "fields": [] },
                { "version": 1, "schema_version": 5, "table": format!("{tag}_V1"),
                  "fields": [{ "name": "amount", "type": "int" }] }
            ]
        }}});
        std::fs::write(case.dir.path().join("sync.lua"), lua).expect("конфиг");
        std::fs::write(
            case.dir.path().join("sync.contracts.json"),
            serde_json::to_string(&contracts).expect("контракты"),
        )
        .expect("контракты");
        case
    }

    fn rows(&self, lines: &[&str]) {
        std::fs::write(
            self.dir.path().join("rows.jsonl"),
            format!("{}\n", lines.join("\n")),
        )
        .expect("поток");
    }

    fn run(&self, args: &[&str]) -> Run {
        cli(self.dir.path(), self.state.path(), args)
    }
}

fn lines(out: &str) -> Vec<serde_json::Value> {
    out.lines()
        .map(|l| serde_json::from_str(l).expect("строка JSON Lines"))
        .collect()
}

/// Первая дельта → повтор без поставки → отказ: принята ровно одна поставка, и
/// `--accepted` показывает только её, не трогая ни источник, ни данные.
#[test]
fn принята_одна_поставка_и_только_она_видна() {
    let case = Case::new("raw.T");
    let a = r#"{"id": 1, "revision": 1, "amount": 5}"#;
    let b = r#"{"id": 2, "revision": 1, "amount": 7}"#;
    let bad = r#"{"id": 3, "revision": 2, "weight": 3}"#;

    case.rows(&[a, b]);
    assert_eq!(case.run(&["raw.T"]).code, 0);

    // повтор тех же данных: поставки нет
    case.rows(&[a, b]);
    assert_eq!(case.run(&["raw.T"]).code, 0);

    // неизвестная форма: публикация отклонена, в принятом составе её нет
    case.rows(&[a, b, bad]);
    assert_eq!(case.run(&["raw.T"]).code, 1);

    let rep = case.run(&["raw.T", "--accepted"]);
    assert_eq!(rep.code, 0, "stderr:\n{}", rep.err);
    assert!(rep.err.is_empty(), "лишний вывод: {}", rep.err);

    let got = lines(&rep.out);
    assert_eq!(
        got.len(),
        1,
        "ожидалась одна поставка, получено: {}",
        rep.out
    );
    let d = &got[0];
    assert_eq!(d["entry"], "raw.T");
    assert_eq!(d["generation"], 0);
    assert_eq!(d["batch_id"], "1");
    assert_eq!(d["rows"], 2);
    assert_eq!(d["blocks"], 1);
    assert!(d["attempt_id"].as_str().is_some_and(|s| !s.is_empty()));
    // ни пар, ни значений строк в отчёте нет
    assert!(!rep.out.contains("amount"), "в отчёте данные: {}", rep.out);

    // отчёт ничего не меняет: повторный вызов даёт тот же вывод
    assert_eq!(case.run(&["raw.T", "--accepted"]).out, rep.out);
}

/// Пустое состояние — пустой вывод, а не ошибка.
#[test]
fn без_принятых_поставок_вывод_пуст() {
    let case = Case::new("raw.T");
    case.rows(&[r#"{"id": 1, "revision": 1, "amount": 5}"#]);
    let rep = case.run(&["raw.T", "--accepted"]);
    assert_eq!(rep.code, 0, "stderr:\n{}", rep.err);
    assert!(rep.out.is_empty(), "вывод: {}", rep.out);
}

/// Потеря записи принятой поставки не маскируется пропуском строки.
#[test]
fn потеря_записи_поставки_это_ошибка() {
    let case = Case::new("raw.T");
    case.rows(&[r#"{"id": 1, "revision": 1, "amount": 5}"#]);
    assert_eq!(case.run(&["raw.T"]).code, 0);

    let batch = case
        .state
        .path()
        .join("entries/raw.T/g0/batches/1/batch.json");
    std::fs::remove_file(&batch).expect("удаление записи поставки");

    let rep = case.run(&["raw.T", "--accepted"]);
    assert_ne!(rep.code, 0);
    assert!(rep.out.is_empty(), "вывод при потере: {}", rep.out);
    assert!(rep.err.contains("потеряна"), "stderr:\n{}", rep.err);
}

#[test]
fn legacy_registry_stops_both_listing_and_polling() {
    let case = Case::new("raw.T");
    case.rows(&[r#"{"id":1,"revision":3,"amount":42}"#]);
    let dir = case.state.path().join("entries/raw.T/g0");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("accepted.json"), "{}").unwrap();
    for args in [vec!["raw.T", "--accepted"], vec!["raw.T"]] {
        let result = case.run(&args);
        assert_ne!(result.code, 0);
        assert!(
            result.err.contains("старый формат локальной имитации"),
            "{}",
            result.err
        );
        assert!(!dir.join("published.json").exists());
    }
}

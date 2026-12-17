//! Отдельный процесс теста, без других параллельных сценариев и без сети.
//! Данные создаются построчно. Проверяем и первый приём, и сверку всей истории.
use std::io::Write;
use typeql_sync::{config, engine, local, model::Contracts};

fn peak_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
#[test]
fn full_snapshot_is_paged_through_disk() {
    if !cfg!(target_os = "linux") {
        eprintln!("ПРОПУСК: измерение VmHWM требует Linux");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let lua = dir.path().join("sync.lua");
    std::fs::write(
        &lua,
        r#"return { T=sync.json("data"):full {revision="batch"}:batch {read=16,write=32} }"#,
    )
    .unwrap();
    let job = config::load(&lua).unwrap().jobs.remove(0);
    let contracts:Contracts=serde_json::from_value(serde_json::json!({"entries":{"T":{"branches":[{"version":1,"schema_version":1,"table":"T","fields":[{"name":"note","type":"text"}]}]}}})).unwrap();
    let state = dir.path().join("state");
    let store = local::Local::open(&state, contracts).unwrap();
    let payload = "x".repeat(8192);
    let mut file = std::io::BufWriter::new(std::fs::File::create(dir.path().join("data")).unwrap());
    for id in 0..4096 {
        writeln!(file, "{{\"id\":{id},\"note\":\"{payload}{id}\"}}").unwrap();
    }
    file.flush().unwrap();
    let start = peak_kib().expect("VmHWM до чтения");
    let first = engine::run(&store, &job).unwrap();
    assert_eq!(
        (first.stats.new, first.stats.pages, first.stats.blocks),
        (4096, 256, 128)
    );
    let again = engine::run(&store, &job).unwrap();
    assert!(again.skipped);
    assert_eq!((again.stats.repeated, again.stats.new), (4096, 0));
    {
        let (a, b) = (start, peak_kib().expect("VmHWM после чтения"));
        eprintln!("VmHWM {a} -> {b} KiB");
        // Только полезные данные 32 МиБ. Даже одна полная копия не помещается.
        assert!(
            b.saturating_sub(a) < 32 * 1024,
            "рост пика на {} КиБ",
            b - a
        );
    }
}

#[test]
fn narrow_snapshot_does_not_keep_logical_states_per_id() {
    if !cfg!(target_os = "linux") {
        eprintln!("ПРОПУСК: измерение VmHWM требует Linux");
        return;
    }
    // Отдельный процесс, чтобы предыдущий пик широких строк не скрыл рост.
    if std::env::var_os("TQ_TEST_NARROW_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env("TQ_TEST_NARROW_CHILD", "1")
            .args([
                "--exact",
                "narrow_snapshot_does_not_keep_logical_states_per_id",
                "--nocapture",
            ])
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let lua = dir.path().join("sync.lua");
    std::fs::write(
        &lua,
        r#"return { T=sync.json("data"):full {revision="batch"}:batch {read=512,write=512} }"#,
    )
    .unwrap();
    let job = config::load(&lua).unwrap().jobs.remove(0);
    let contracts:Contracts=serde_json::from_value(serde_json::json!({"entries":{"T":{"branches":[{"version":1,"schema_version":1,"table":"T","fields":[{"name":"amount","type":"int"}]}]}}})).unwrap();
    let store = local::Local::open(&dir.path().join("state"), contracts).unwrap();
    const N: u64 = 131072;
    let mut file = std::io::BufWriter::new(std::fs::File::create(dir.path().join("data")).unwrap());
    for id in 0..N {
        writeln!(file, "{{\"id\":\"{id:0100}\",\"amount\":1}}").unwrap()
    }
    file.flush().unwrap();
    let start = peak_kib().expect("VmHWM до чтения");
    let first = engine::run(&store, &job).unwrap();
    assert_eq!(first.stats.new, N);
    let growth = peak_kib().unwrap().saturating_sub(start);
    eprintln!("{N} узких строк, рост VmHWM {growth} КиБ");
    // Только тексты всех ключей занимали бы 12.5 МиБ без индекса и значений.
    assert!(growth < 12288, "рост на {growth} КиБ");
}

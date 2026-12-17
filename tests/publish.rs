//! Сквозные проверки команды `typeql-sync publish` через настоящий бинарь.
//!
//! Транспорт настоящий: HTTP-сервер поднимается в самом тесте на
//! `std::net::TcpListener`, всегда на `127.0.0.1` и временном порту. Внешних
//! систем, реальных данных и настоящих секретов здесь нет: токен фиктивный и
//! уходит только в окружение дочернего процесса. Слушатель закрывается вместе
//! с `Mock`, активных потоков после теста не остаётся.
//!
//! Проверяемый контракт команды:
//!
//! ```text
//! typeql-sync publish --port <N> --manifest <PATH> [--timeout <СЕК>] [--check-replay]
//! ```
//!
//! * токен загрузчика — только из `TYPEQL_SYNC_LOADER_TOKEN`;
//! * хост всегда `127.0.0.1`, таймаут в секундах, по умолчанию 600, допустимо `1..=600`;
//! * сначала `GET /readyz` без авторизации, затем ровно один
//!   `POST /api/v1/batches/publish` с `Authorization: Bearer <токен>`;
//! * успех — только `200 published` с полной сверенной квитанцией;
//! * при `--check-replay` тот же POST уходит второй раз и должен вернуть ту же квитанцию;
//! * иной исход — ненулевой код, пустой stdout, безопасная диагностика;
//! * локальные файлы команда не трогает.
//!
//! Запуск: `cargo test --features http --test publish`.
#![cfg(feature = "http")]

use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_typeql-sync");
/// Фиктивный токен длиннее 32 символов: настоящий сервер короче не принимает.
const TOKEN: &str = "test-loader-token-0123456789abcdef0123456789";
/// Маркер в телах ответов сервера: в выводе команды его быть не должно.
const MARK: &str = "MUST-NOT-LEAK-7f3a";
const PATH: &str = "/api/v1/batches/publish";
const STAMP: &str = "2026-12-16T10:00:00Z";

// ---------------------------------------------------------------------------
// Минимальный HTTP-сервер на std::net
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Req {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Req {
    fn route(&self) -> &str {
        self.path.split('?').next().unwrap_or("")
    }
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("тело запроса — JSON")
    }
}

/// Ответ обработчика. `Stall` — соединение принято, ответа нет: так проверяется
/// таймаут клиента без зависания теста.
enum Resp {
    Json(u16, String),
    Stall,
}

fn ready() -> Resp {
    Resp::Json(200, json!({"status": "ready"}).to_string())
}

struct Mock {
    port: u16,
    hits: Arc<Mutex<Vec<Req>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Mock {
    fn hits(&self) -> Vec<Req> {
        self.hits.lock().expect("журнал").clone()
    }
    fn posts(&self) -> Vec<Req> {
        self.hits()
            .into_iter()
            .filter(|r| r.method == "POST")
            .collect()
    }
    fn routes(&self) -> Vec<String> {
        self.hits().iter().map(|r| r.route().to_string()).collect()
    }
}

/// Слушатель закрывается в `Drop`: ни одного вечного потока после теста.
impl Drop for Mock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn mock(handler: impl Fn(&Req) -> Resp + Send + Sync + 'static) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").expect("сокет");
    let port = listener.local_addr().expect("адрес").port();
    listener.set_nonblocking(true).expect("неблокирующий сокет");
    let hits = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let (handler, log, flag) = (Arc::new(handler), hits.clone(), stop.clone());
    let thread = std::thread::spawn(move || {
        let mut workers = Vec::new();
        while !flag.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let (h, l, f) = (handler.clone(), log.clone(), flag.clone());
                    stream
                        .set_nonblocking(false)
                        .expect("блокирующее соединение");
                    workers.push(std::thread::spawn(move || serve(stream, &*h, &l, &f)));
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
        for w in workers {
            let _ = w.join();
        }
    });
    Mock {
        port,
        hits,
        stop,
        thread: Some(thread),
    }
}

fn serve(
    stream: TcpStream,
    handler: &dyn Fn(&Req) -> Resp,
    log: &Mutex<Vec<Req>>,
    stop: &AtomicBool,
) {
    let mut out = stream.try_clone().expect("поток ответа");
    let mut rd = BufReader::new(stream);
    // Клиент вправе переиспользовать соединение: читаем запросы подряд.
    loop {
        let mut line = String::new();
        if rd.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut head = line.split_whitespace();
        let (method, path) = match (head.next(), head.next()) {
            (Some(m), Some(p)) => (m.to_string(), p.to_string()),
            _ => return,
        };
        let mut headers = HashMap::new();
        loop {
            let mut h = String::new();
            if rd.read_line(&mut h).unwrap_or(0) == 0 {
                return;
            }
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                headers.insert(k.to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut body = vec![0u8; len];
        if rd.read_exact(&mut body).is_err() {
            return;
        }
        let req = Req {
            method,
            path,
            headers,
            body,
        };
        // Запрос в журнал до ответа: учитываются и задержанные вызовы.
        log.lock().expect("журнал").push(req.clone());
        match handler(&req) {
            Resp::Json(code, text) => {
                let resp = format!(
                    "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\n\r\n{text}",
                    if code == 200 { "OK" } else { "ERR" },
                    text.len()
                );
                if out.write_all(resp.as_bytes()).is_err() || out.flush().is_err() {
                    return;
                }
            }
            Resp::Stall => {
                // Держим соединение, пока клиент не отвалится по таймауту,
                // но завершаемся вместе с сервером.
                while !stop.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(20));
                }
                return;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Запуск CLI
// ---------------------------------------------------------------------------

struct Run {
    code: i32,
    out: String,
    err: String,
}

impl Run {
    fn ok(&self) -> &Run {
        assert_eq!(
            self.code, 0,
            "код возврата\nstdout:\n{}\nstderr:\n{}",
            self.out, self.err
        );
        self.safe()
    }
    /// Отказ: ненулевой код, пустой stdout, безопасная диагностика.
    fn failed(&self) -> &Run {
        self.failed_for("")
    }
    fn failed_for(&self, what: &str) -> &Run {
        assert!(
            self.code != 0,
            "ожидался отказ {what:?}\nstdout:\n{}\nstderr:\n{}",
            self.out,
            self.err
        );
        assert!(
            self.out.is_empty(),
            "при отказе stdout пуст, получено:\n{}",
            self.out
        );
        self.safe()
    }
    fn safe(&self) -> &Run {
        for needle in [TOKEN, MARK, "Bearer"] {
            assert!(
                !self.out.contains(needle) && !self.err.contains(needle),
                "в выводе есть лишнее {needle:?}\nstdout:\n{}\nstderr:\n{}",
                self.out,
                self.err
            );
        }
        self
    }
    fn lacks(&self, needle: &str) -> &Run {
        assert!(
            !self.err.contains(needle) && !self.out.contains(needle),
            "в диагностике есть лишнее {needle:?}\nstderr:\n{}",
            self.err
        );
        self
    }
    fn mentions(&self, needle: &str) -> &Run {
        assert!(
            self.err.contains(needle) || self.out.contains(needle),
            "в диагностике нет {needle:?}\nstderr:\n{}",
            self.err
        );
        self
    }
    fn receipt(&self) -> Value {
        serde_json::from_str(&self.out)
            .unwrap_or_else(|e| panic!("stdout не валидный JSON ({e}):\n{}", self.out))
    }
}

const MANIFEST_FILE: &str = "manifest.json";
/// Контрольный файл «локальной позиции»: команда не должна его менять.
const POSITION_FILE: &str = "position.json";
const POSITION_BODY: &str = "{\"entry\":\"raw.USERS\",\"batch_id\":41}\n";

/// Рабочий каталог запуска: манифест и контрольная позиция, больше ничего.
struct Case {
    dir: TempDir,
}

impl Case {
    fn new(manifest: &str) -> Case {
        let case = Case {
            dir: tempfile::tempdir().expect("каталог"),
        };
        std::fs::write(case.dir.path().join(MANIFEST_FILE), manifest).expect("манифест");
        std::fs::write(case.dir.path().join(POSITION_FILE), POSITION_BODY).expect("позиция");
        case
    }

    fn manifest_path(&self) -> String {
        self.dir
            .path()
            .join(MANIFEST_FILE)
            .to_string_lossy()
            .into_owned()
    }

    fn args(&self, port: u16, extra: &[&str]) -> Vec<String> {
        let mut a = vec![
            "--port".to_string(),
            port.to_string(),
            "--manifest".to_string(),
            self.manifest_path(),
        ];
        a.extend(extra.iter().map(|s| s.to_string()));
        a
    }

    fn run(&self, args: &[String], token: Option<&str>) -> Run {
        let mut cmd = Command::new(BIN);
        cmd.current_dir(self.dir.path())
            .arg("publish")
            .args(args)
            .env_remove("TYPEQL_SYNC_LOADER_TOKEN");
        if let Some(t) = token {
            cmd.env("TYPEQL_SYNC_LOADER_TOKEN", t);
        }
        let o = cmd.output().expect("запуск typeql-sync");
        Run {
            code: o.status.code().unwrap_or(-1),
            out: String::from_utf8_lossy(&o.stdout).into_owned(),
            err: String::from_utf8_lossy(&o.stderr).into_owned(),
        }
    }

    fn publish(&self, srv: &Mock, extra: &[&str]) -> Run {
        self.run(&self.args(srv.port, extra), Some(TOKEN))
    }

    /// Манифест и позиция не изменились побайтно, посторонних файлов нет.
    fn untouched(&self, manifest: &str) {
        assert_eq!(
            std::fs::read(self.dir.path().join(MANIFEST_FILE)).expect("манифест"),
            manifest.as_bytes(),
            "манифест изменён"
        );
        assert_eq!(
            std::fs::read(self.dir.path().join(POSITION_FILE)).expect("позиция"),
            POSITION_BODY.as_bytes(),
            "локальная позиция изменена"
        );
        let mut rest: Vec<String> = std::fs::read_dir(self.dir.path())
            .expect("каталог")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n != MANIFEST_FILE)
            .collect();
        rest.sort();
        assert_eq!(
            rest,
            vec![POSITION_FILE.to_string()],
            "появились посторонние файлы"
        );
    }
}

// ---------------------------------------------------------------------------
// Манифест и квитанция
// ---------------------------------------------------------------------------

/// Части задаются как `(version, schema_version, expected_rows)`.
fn manifest_of(batch_id: u64, parts: &[(u64, u64, u64)]) -> Value {
    json!({
        "source": "raw.USERS",
        "generation": "initial",
        "batch_id": batch_id,
        "breaking": false,
        "parts": parts.iter()
            .map(|(v, s, r)| json!({"version": v, "schema_version": s, "expected_rows": r}))
            .collect::<Vec<_>>(),
    })
}

fn manifest() -> Value {
    manifest_of(42, &[(0, 2, 1), (1, 3, 1532)])
}

fn hex64(seed: u64) -> String {
    format!("{:064x}", u128::from(seed) * 0x9e37_79b9_7f4a_7c15)
}

/// Полная квитанция сервера по манифесту.
fn receipt_for(m: &Value, published_at: &str) -> Value {
    let rows: u64 = m["parts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["expected_rows"].as_u64().unwrap())
        .sum();
    json!({
        "status": "published",
        "source": m["source"],
        "generation": m["generation"],
        "batch_id": m["batch_id"],
        "breaking": m.get("breaking").cloned().unwrap_or(Value::Bool(false)),
        "published_at": published_at,
        "rows": rows,
        "content_hash": if rows == 0 {typeql_sync::protocol::batch_hash(&[])} else {"a".repeat(64)},
    })
}

/// Сервер счастливого пути: готов и всегда отдаёт одну и ту же квитанцию.
fn happy(m: Value) -> Mock {
    mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => ready(),
        ("POST", PATH) => Resp::Json(200, receipt_for(&m, STAMP).to_string()),
        _ => Resp::Json(404, json!({"detail": MARK}).to_string()),
    })
}

/// Сервер, который на публикацию всегда отвечает заданным кодом и телом.
fn answering(code: u16, body: Value) -> Mock {
    mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => ready(),
        ("POST", PATH) => Resp::Json(code, body.to_string()),
        _ => Resp::Json(404, json!({"detail": MARK}).to_string()),
    })
}

/// Сверка отправленного запроса с контрактом загрузчика.
fn check_request(r: &Req, m: &Value) {
    assert_eq!(r.method, "POST");
    assert_eq!(r.route(), PATH, "путь публикации");
    assert_eq!(
        r.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str()),
        "токен уходит заголовком bearer"
    );
    let ct = r.header("content-type").unwrap_or_default();
    assert!(ct.contains("application/json"), "Content-Type: {ct}");
    let sent = r.json();
    let obj = sent.as_object().expect("тело запроса — объект");
    for key in ["source", "generation", "batch_id", "parts"] {
        assert_eq!(
            obj.get(key),
            m.get(key),
            "поле {key} не совпадает с манифестом"
        );
    }
    for key in obj.keys() {
        let known = ["source", "generation", "batch_id", "breaking", "parts"];
        assert!(known.contains(&key.as_str()), "в запросе лишнее поле {key}");
    }
    // `breaking` по умолчанию ложен: либо отсутствует, либо ровно false.
    let sent_breaking = obj.get("breaking").cloned().unwrap_or(Value::Bool(false));
    assert_eq!(
        sent_breaking,
        m.get("breaking").cloned().unwrap_or(Value::Bool(false)),
        "признак breaking"
    );
    let parts = sent["parts"].as_array().expect("части");
    assert!(!parts.is_empty(), "части не пусты");
    let mut prev: Option<u64> = None;
    for p in parts {
        let v = p["version"].as_u64().expect("целая version");
        assert!(prev.is_none_or(|q| v > q), "версии строго возрастают");
        prev = Some(v);
        assert!(
            p["schema_version"].as_u64().expect("schema_version") > 0,
            "schema_version > 0"
        );
        assert!(p["expected_rows"].as_u64().is_some(), "целые expected_rows");
    }
}

// ---------------------------------------------------------------------------
// Успешная публикация
// ---------------------------------------------------------------------------

#[test]
fn publishes_once_and_prints_only_server_receipt() {
    let m = manifest();
    let text = m.to_string();
    let srv = happy(m.clone());
    let case = Case::new(&text);

    let run = case.publish(&srv, &[]);
    run.ok();
    assert_eq!(
        run.receipt(),
        receipt_for(&m, STAMP),
        "stdout — квитанция сервера"
    );
    assert!(
        run.out.trim_start().starts_with('{') && run.out.trim_end().ends_with('}'),
        "stdout — один объект JSON без текста вокруг:\n{}",
        run.out
    );

    assert_eq!(
        srv.routes(),
        vec!["/readyz", PATH],
        "сначала готовность, затем один POST"
    );
    let posts = srv.posts();
    assert_eq!(posts.len(), 1, "без --check-replay повтора нет");
    check_request(&posts[0], &m);
    case.untouched(&text);

    let readyz = srv
        .hits()
        .into_iter()
        .find(|r| r.route() == "/readyz")
        .expect("готовность");
    assert_eq!(readyz.method, "GET");
    assert!(
        readyz.header("authorization").is_none(),
        "готовность без авторизации"
    );
    assert!(readyz.body.is_empty(), "у GET /readyz нет тела");
}

#[test]
fn publishes_sparse_versions_and_default_breaking() {
    // Разреженные версии допустимы: единственная часть с version = 2.
    // Поле breaking в манифесте отсутствует и по умолчанию ложно.
    let mut m = manifest_of(7, &[(2, 5, 0)]);
    m.as_object_mut().expect("объект").remove("breaking");
    let text = m.to_string();
    let srv = happy(m.clone());
    let case = Case::new(&text);

    let run = case.publish(&srv, &["--timeout", "600"]);
    run.ok();
    assert_eq!(run.receipt(), receipt_for(&m, STAMP));
    assert_eq!(run.receipt()["breaking"], json!(false));
    let posts = srv.posts();
    assert_eq!(posts.len(), 1);
    check_request(&posts[0], &m);
    assert_eq!(posts[0].json()["parts"][0]["version"], json!(2));
    case.untouched(&text);
}

// ---------------------------------------------------------------------------
// Повтор
// ---------------------------------------------------------------------------

#[test]
fn check_replay_sends_byte_identical_second_post() {
    let m = manifest();
    let text = m.to_string();
    let srv = happy(m.clone());
    let case = Case::new(&text);

    let run = case.publish(&srv, &["--check-replay"]);
    run.ok();
    assert_eq!(run.receipt(), receipt_for(&m, STAMP));

    let posts = srv.posts();
    assert_eq!(posts.len(), 2, "повтор — ровно один дополнительный POST");
    for p in &posts {
        check_request(p, &m);
    }
    assert_eq!(posts[0].body, posts[1].body, "повтор байт в байт");
    assert_eq!(posts[0].path, posts[1].path);
    assert_eq!(
        posts[0].header("authorization"),
        posts[1].header("authorization")
    );
    assert_eq!(srv.routes().first().map(String::as_str), Some("/readyz"));
    case.untouched(&text);
}

/// Второй ответ сам по себе валиден, но отличается от первого, либо это отказ.
#[test]
fn replay_mismatch_or_rejection_fails_without_third_post() {
    let m = manifest();
    let text = m.to_string();
    let others: Vec<(u16, String)> = vec![
        (200, receipt_for(&m, "2026-12-16T10:00:01Z").to_string()),
        (
            409,
            json!({"status": "conflict", "detail": MARK}).to_string(),
        ),
        (500, json!({"detail": MARK}).to_string()),
        (503, json!({"detail": MARK}).to_string()),
    ];
    for second in others {
        let first = receipt_for(&m, STAMP).to_string();
        let seen = Arc::new(AtomicUsize::new(0));
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => ready(),
            ("POST", PATH) if seen.fetch_add(1, Ordering::SeqCst) == 0 => {
                Resp::Json(200, first.clone())
            }
            ("POST", PATH) => Resp::Json(second.0, second.1.clone()),
            _ => Resp::Json(404, json!({"detail": MARK}).to_string()),
        });
        let case = Case::new(&text);
        let run = case.publish(&srv, &["--check-replay"]);
        run.failed();
        if second.0 != 200 {
            // Ошибка отнесена к повтору, а первый POST остаётся подтверждённым.
            // Сверяем отдельные фрагменты, а не всю строку целиком.
            run.mentions("повтор:")
                .mentions(&second.0.to_string())
                .mentions("первый POST подтверждён как published");
        }
        let posts = srv.posts();
        assert_eq!(posts.len(), 2, "после расхождения новых запросов нет");
        assert_eq!(posts[0].body, posts[1].body, "повтор байт в байт");
        case.untouched(&text);
    }
}

// ---------------------------------------------------------------------------
// Отказы сервера и неготовность
// ---------------------------------------------------------------------------

#[test]
fn server_failures_stop_after_one_post() {
    let m = manifest();
    let text = m.to_string();
    let cases: Vec<(u16, Value)> = vec![
        (409, json!({"status": "conflict", "detail": MARK})),
        (
            422,
            json!({"status": "rejected", "source": "raw.USERS", "generation": "initial",
                   "batch_id": 42,
                   "violations": [{"version": 1, "id": 18291, "revision": 7,
                                   "column": MARK, "error": MARK}]}),
        ),
        (400, json!({"detail": MARK})),
        (401, json!({"detail": MARK})),
        (403, json!({"detail": MARK})),
        (500, json!({"detail": MARK})),
        (503, json!({"detail": MARK})),
    ];
    for (code, body) in cases {
        let srv = answering(code, body);
        let case = Case::new(&text);
        // Даже с --check-replay второго POST после отказа быть не должно.
        let run = case.publish(&srv, &["--check-replay"]);
        run.failed().mentions(&code.to_string());
        // Отказ первого POST не выдаётся за повтор и ничего не подтверждает.
        run.lacks("повтор:")
            .lacks("первый POST подтверждён как published");
        if code >= 500 {
            run.mentions("публикация: исход неизвестен");
        }
        let posts = srv.posts();
        assert_eq!(posts.len(), 1, "после отказа {code} повтора нет");
        check_request(&posts[0], &m);
        case.untouched(&text);

        // Повторный ручной вызов шлёт тот же batch_id: позиция не ушла вперёд.
        let again = answering(code, json!({"detail": MARK}));
        case.publish(&again, &[]).failed();
        assert_eq!(again.posts().len(), 1);
        assert_eq!(again.posts()[0].json()["batch_id"], m["batch_id"]);
        case.untouched(&text);
    }
}

#[test]
fn not_ready_stops_before_publishing() {
    let text = manifest().to_string();
    let srv = mock(|r| match r.route() {
        "/readyz" => Resp::Json(503, json!({"detail": MARK}).to_string()),
        _ => Resp::Json(200, json!({"detail": MARK}).to_string()),
    });
    let case = Case::new(&text);
    case.publish(&srv, &["--check-replay"])
        .failed()
        .mentions("503");
    assert!(srv.posts().is_empty(), "при неготовности публикации нет");
    case.untouched(&text);
}

// ---------------------------------------------------------------------------
// Ответ 200, не прошедший строгую сверку
// ---------------------------------------------------------------------------

#[test]
fn unsound_receipt_fails_and_blocks_replay() {
    let m = manifest();
    let text = m.to_string();
    let edit = |f: &dyn Fn(&mut Value)| {
        let mut r = receipt_for(&m, STAMP);
        f(&mut r);
        r.to_string()
    };
    let bad: Vec<(&str, String)> = vec![
        (
            "статус не published",
            edit(&|r| r["status"] = json!("accepted")),
        ),
        (
            "нет published_at",
            edit(&|r| {
                r.as_object_mut().expect("объект").remove("published_at");
            }),
        ),
        (
            "published_at числом",
            edit(&|r| r["published_at"] = json!(1_765_000_000)),
        ),
        (
            "отсутствует хеш",
            edit(&|r| {
                r.as_object_mut().unwrap().remove("content_hash");
            }),
        ),
        ("чужой batch_id", edit(&|r| r["batch_id"] = json!(43))),
        ("чужой source", edit(&|r| r["source"] = json!("raw.ORDERS"))),
        (
            "content_hash объектом",
            edit(&|r| r["content_hash"] = json!({"hash": null})),
        ),
        ("breaking не тот", edit(&|r| r["breaking"] = json!(true))),
        ("сумма строк не сходится", edit(&|r| r["rows"] = json!(1))),
        (
            "старый ответ с parts",
            edit(&|r| {
                r.as_object_mut().unwrap().remove("content_hash");
                r["parts"] =
                    json!([{"version":0,"schema_version":2,"rows":1,"content_hash":hex64(1)}]);
            }),
        ),
        (
            "content_hash не hex64",
            edit(&|r| r["content_hash"] = json!("NOTAHASH")),
        ),
        (
            "чужое поколение",
            edit(&|r| r["generation"] = json!("wrong")),
        ),
        (
            "квитанция массивом вместо объекта",
            json!([receipt_for(&m, STAMP)]).to_string(),
        ),
        ("не JSON", format!("не JSON {MARK}")),
        ("пустое тело", String::new()),
    ];
    for (what, body) in bad {
        let srv = mock({
            let body = body.clone();
            move |r| match r.route() {
                "/readyz" => ready(),
                _ => Resp::Json(200, body.clone()),
            }
        });
        let case = Case::new(&text);
        case.publish(&srv, &["--check-replay"]).failed_for(what);
        assert_eq!(
            srv.posts().len(),
            1,
            "«{what}»: несверенный ответ не повторяют"
        );
        case.untouched(&text);
    }
}

// ---------------------------------------------------------------------------
// Таймаут и неизвестный исход
// ---------------------------------------------------------------------------

#[test]
fn timeout_is_unknown_outcome_without_retry() {
    let text = manifest().to_string();
    // Молчание на публикации: один POST и никакого повтора.
    let srv = mock(|r| match r.route() {
        "/readyz" => ready(),
        _ => Resp::Stall,
    });
    let case = Case::new(&text);
    case.publish(&srv, &["--timeout", "1", "--check-replay"])
        .failed();
    assert_eq!(
        srv.posts().len(),
        1,
        "после неизвестного исхода автоповтора нет"
    );
    case.untouched(&text);

    // Молчание на готовности: публикации не было вовсе.
    let mute = mock(|_| Resp::Stall);
    case.publish(&mute, &["--timeout", "1"]).failed();
    assert!(mute.posts().is_empty(), "публикации не было");
    case.untouched(&text);
}

#[test]
fn closed_port_is_unknown_outcome() {
    // Порт занимаем и сразу освобождаем: соединения на него не будет.
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("сокет")
        .local_addr()
        .expect("адрес")
        .port();
    let text = manifest().to_string();
    let case = Case::new(&text);
    case.run(&case.args(port, &["--timeout", "2"]), Some(TOKEN))
        .failed();
    case.untouched(&text);
}

// ---------------------------------------------------------------------------
// Аргументы, токен и манифест: ни одного запроса к серверу
// ---------------------------------------------------------------------------

#[test]
fn bad_invocation_stops_before_any_request() {
    let text = manifest().to_string();
    let cases: Vec<(&str, Vec<&str>, Option<&str>)> = vec![
        ("нет токена", vec![], None),
        ("пустой токен", vec![], Some("")),
        ("короткий токен", vec![], Some("short")),
        (
            "пробел в токене",
            vec![],
            Some("плохой токен с пробелом и ещё хвост 0123456789"),
        ),
        ("таймаут 0", vec!["--timeout", "0"], Some(TOKEN)),
        ("таймаут 601", vec!["--timeout", "601"], Some(TOKEN)),
        ("таймаут не число", vec!["--timeout", "много"], Some(TOKEN)),
        ("неизвестный флаг", vec!["--force"], Some(TOKEN)),
        ("лишний позиционный", vec!["raw.USERS"], Some(TOKEN)),
    ];
    for (what, extra, token) in cases {
        let srv = happy(manifest());
        let case = Case::new(&text);
        case.run(&case.args(srv.port, &extra), token)
            .failed_for(what);
        assert!(
            srv.hits().is_empty(),
            "«{what}»: запросов быть не должно: {:?}",
            srv.routes()
        );
        case.untouched(&text);
    }

    // Отдельно: нет --port, нет --manifest, нет файла манифеста.
    let srv = happy(manifest());
    let case = Case::new(&text);
    let no_port = vec!["--manifest".to_string(), case.manifest_path()];
    let no_manifest = vec!["--port".to_string(), srv.port.to_string()];
    let absent = vec![
        "--port".to_string(),
        srv.port.to_string(),
        "--manifest".to_string(),
        case.dir
            .path()
            .join("нет.json")
            .to_string_lossy()
            .into_owned(),
    ];
    for args in [no_port, no_manifest, absent] {
        case.run(&args, Some(TOKEN)).failed();
    }
    assert!(srv.hits().is_empty());
    case.untouched(&text);
}

#[test]
fn invalid_manifests_stop_before_any_request() {
    let edit = |f: &dyn Fn(&mut Value)| {
        let mut m = manifest();
        f(&mut m);
        m.to_string()
    };
    let bad: Vec<(&str, String)> = vec![
        (
            "повтор версии",
            edit(&|m| {
                m["parts"] = json!([{"version": 1, "schema_version": 2, "expected_rows": 1},
                                {"version": 1, "schema_version": 3, "expected_rows": 2}]);
            }),
        ),
        (
            "убывающие версии",
            edit(&|m| {
                m["parts"] = json!([{"version": 3, "schema_version": 2, "expected_rows": 1},
                                {"version": 2, "schema_version": 3, "expected_rows": 2}]);
            }),
        ),
        (
            "schema_version = 0",
            edit(&|m| m["parts"][0]["schema_version"] = json!(0)),
        ),
        (
            "отрицательные строки",
            edit(&|m| m["parts"][0]["expected_rows"] = json!(-1)),
        ),
        (
            "дробные строки",
            edit(&|m| m["parts"][0]["expected_rows"] = json!(1.5)),
        ),
        ("пустые части", edit(&|m| m["parts"] = json!([]))),
        (
            "нет частей",
            edit(&|m| {
                m.as_object_mut().expect("объект").remove("parts");
            }),
        ),
        (
            "часть массивом вместо объекта",
            edit(&|m| m["parts"][0] = json!([0, 2, 1])),
        ),
        (
            "parts объектом вместо массива",
            edit(&|m| m["parts"] = json!({"0": {}})),
        ),
        (
            "лишнее поле части",
            edit(&|m| m["parts"][0]["content_hash"] = json!(hex64(1))),
        ),
        ("старое поле kind", edit(&|m| m["kind"] = json!("delta"))),
        (
            "старое значение kind",
            edit(&|m| m["kind"] = json!("snapshot")),
        ),
        ("неизвестный kind", edit(&|m| m["kind"] = json!("full"))),
        (
            "kind объектом",
            edit(&|m| m["kind"] = json!({"delta": null})),
        ),
        ("batch_id = 0", edit(&|m| m["batch_id"] = json!(0))),
        ("булев batch_id", edit(&|m| m["batch_id"] = json!(true))),
        ("пустой source", edit(&|m| m["source"] = json!(""))),
        ("лишнее поле манифеста", edit(&|m| m["rows"] = json!(5))),
        (
            "breaking строкой",
            edit(&|m| m["breaking"] = json!("false")),
        ),
        (
            "манифест массивом вместо объекта",
            json!([manifest()]).to_string(),
        ),
        ("не JSON", "{".to_string()),
        ("пустой файл", String::new()),
        (
            "дубль ключа",
            r#"{"source":"raw.USERS","source":"raw.ORDERS","generation":"initial",
                "batch_id":42,"parts":[{"version":0,"schema_version":1,
                "expected_rows":0}]}"#
                .to_string(),
        ),
    ];
    for (what, body) in bad {
        let srv = happy(manifest());
        let case = Case::new(&body);
        case.run(&case.args(srv.port, &[]), Some(TOKEN))
            .failed_for(what);
        assert!(
            srv.hits().is_empty(),
            "«{what}»: запросов быть не должно: {:?}",
            srv.routes()
        );
        case.untouched(&body);
    }
}

#[test]
fn standalone_compares_expected_batch_hash_before_replay() {
    let m = manifest();
    let case = Case::new(&m.to_string());
    let srv = happy(m);
    case.publish(
        &srv,
        &["--expected-hash", &"f".repeat(64), "--check-replay"],
    )
    .failed()
    .mentions("content_hash");
    assert_eq!(srv.posts().len(), 1);
}

#[test]
fn receipt_allows_extensions_without_exposing_them() {
    let m = manifest();
    let mut extended = receipt_for(&m, STAMP);
    extended["extra"] = json!({"note":MARK});
    extended["kind"] = json!({"delta":null});
    let srv = mock(move |r| match r.route() {
        "/readyz" => ready(),
        _ => Resp::Json(200, extended.to_string()),
    });
    let case = Case::new(&m.to_string());
    let run = case.publish(&srv, &[]);
    run.ok();
    assert_eq!(run.receipt(), receipt_for(&m, STAMP));
}

#[test]
fn gateway_url_rejects_nonlocal_http_before_transport_and_allows_loopback() {
    let m = manifest();
    let case = Case::new(&m.to_string());
    let run = |url: &str| {
        Command::new(BIN)
            .current_dir(case.dir.path())
            .args(["publish", "--manifest", &case.manifest_path()])
            .env("TYPEQL_SYNC_SERVER_URL", url)
            .env("TYPEQL_SYNC_LOADER_TOKEN", TOKEN)
            .output()
            .unwrap()
    };
    let result = run("http://gateway.invalid");
    assert!(!result.status.success());
    let err = String::from_utf8_lossy(&result.stderr);
    assert!(err.contains("https") && !err.contains(TOKEN), "{err}");
    let srv = happy(m);
    let ok = run(&format!("http://127.0.0.1:{}", srv.port));
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    assert_eq!(srv.posts().len(), 1);
}

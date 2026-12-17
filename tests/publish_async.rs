//! Сквозные проверки флага `--respond-async` команды `typeql-sync publish`.
//!
//! Флаг необязателен: без него поведение прежнее и здесь не проверяется.
//! С ним клиент добавляет к публикации заголовок `Prefer: respond-async` и
//! обязан выдержать оба исхода:
//!
//! * `200 published` — старый сервер ответил сразу, квитанция сверяется как и
//!   раньше, опроса операций нет;
//! * `202` с телом, где есть как минимум `status` (`queued` или `checking`) и
//!   `operation_id` — ровно 32 строчных hex. Дополнительные поля тела
//!   игнорируются, дубли ключей `status` и `operation_id` отвергаются.
//!   На каждом `202`, включая ответы опроса, обязателен единственный заголовок
//!   `Location` строго вида `/api/v1/operations/{id}`: без query, без хоста,
//!   без иной формы. Клиент опрашивает `GET /api/v1/operations/{id}?wait=20`
//!   тем же `Bearer` на том же `127.0.0.1:<порт>`, пока не получит финальную
//!   квитанцию v1 на `200` — без обёртки, в том же виде, что и у синхронного
//!   ответа.
//!
//! Жёсткие границы: абсолютный URL, иной путь, любой query в `Location`,
//! отсутствующий или повторённый `Location`, подмена идентификатора,
//! идентификатор не из 32 строчных hex и редирект не принимаются;
//! 409 и 422 окончательны. При потере связи или 5xx повторяется GET,
//! при утрате операции повторяется POST. Срок общий на всю асинхронную
//! публикацию, включая готовность, опрос и повтор.
//!
//! Транспорт настоящий: одноразовый сервер на `std::net::TcpListener`,
//! всегда `127.0.0.1:0`. Токен фиктивный, реальных данных и стендов нет.
//!
//! Запуск: `cargo test --features http --test publish_async`.
#![cfg(feature = "http")]

use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_typeql-sync");
/// Фиктивный токен: настоящих секретов в тестах нет. Длина больше 32 символов,
/// только печатаемый ASCII без пробелов — как и требует заголовок.
const TOKEN: &str = "test-loader-token-0123456789abcdef-0123456789";
/// Маркер в телах ответов сервера: он не должен попадать в вывод команды.
const SECRET_MARK: &str = "MUST-NOT-LEAK-9c1b";
const PUBLISH_PATH: &str = "/api/v1/batches/publish";
/// Идентификатор операции по контракту: ровно 32 строчных hex.
const OP_ID: &str = "7f3a9c1b4e2d60a85f19c3b70d4e8a26";
/// Другой корректный идентификатор: им проверяется запрет подмены.
const OTHER_ID: &str = "0123456789abcdef0123456789abcdef";
const STAMP: &str = "2026-12-16T10:00:00Z";

fn op_path(id: &str) -> String {
    format!("/api/v1/operations/{id}")
}
/// Путь опроса, который обязан отправлять клиент.
fn poll_path(id: &str) -> String {
    format!("{}?wait=20", op_path(id))
}

// ---------------------------------------------------------------------------
// Одноразовый HTTP-сервер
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
}

/// Ответ обработчика. `Stall` — соединение принято, ответа нет: так
/// проверяется таймаут клиента, причём без вечного сна в самом тесте.
enum Resp {
    Reply(u16, String, Vec<(&'static str, String)>),
    Raw(String),
    Disconnect,
    Stall,
}

fn json_resp(code: u16, body: &Value) -> Resp {
    Resp::Reply(code, body.to_string(), Vec::new())
}

/// Корректный `202` по контракту: тело с `status` и `operation_id` и ровно
/// один `Location` вида `/api/v1/operations/{id}`.
fn accepted(status: &str, id: &str) -> Resp {
    Resp::Reply(
        202,
        queued(status, id).to_string(),
        vec![("Location", op_path(id))],
    )
}

/// `202` с произвольными телом и набором заголовков `Location`: так задаются
/// нарушения контракта.
fn accepted_raw(body: String, locations: &[String]) -> Resp {
    Resp::Reply(
        202,
        body,
        locations.iter().map(|l| ("Location", l.clone())).collect(),
    )
}

struct Mock {
    port: u16,
    hits: Arc<Mutex<Vec<Req>>>,
    stop: Arc<AtomicBool>,
}

impl Mock {
    fn hits(&self) -> Vec<Req> {
        self.hits.lock().expect("журнал запросов").clone()
    }
    fn routes(&self) -> Vec<String> {
        self.hits().iter().map(|r| r.route().to_string()).collect()
    }
    fn paths(&self) -> Vec<String> {
        self.hits().iter().map(|r| r.path.clone()).collect()
    }
    fn of(&self, method: &str) -> Vec<Req> {
        self.hits()
            .into_iter()
            .filter(|r| r.method == method)
            .collect()
    }
    fn posts(&self) -> Vec<Req> {
        self.of("POST")
    }
    fn polls(&self) -> Vec<Req> {
        self.hits()
            .into_iter()
            .filter(|r| r.route().starts_with("/api/v1/operations/"))
            .collect()
    }
}

/// Слушатель закрывается вместе с тестом: рабочие потоки видят флаг остановки,
/// а приёмный цикл будится собственным соединением.
impl Drop for Mock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
    }
}

fn mock(handler: impl Fn(&Req) -> Resp + Send + Sync + 'static) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").expect("сокет");
    let port = listener.local_addr().expect("адрес").port();
    let hits = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let (handler, log, flag) = (Arc::new(handler), hits.clone(), stop.clone());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            if flag.load(Ordering::SeqCst) {
                return;
            }
            let (handler, log, flag) = (handler.clone(), log.clone(), flag.clone());
            std::thread::spawn(move || serve(stream, &*handler, &log, &flag));
        }
    });
    Mock { port, hits, stop }
}

fn serve(
    stream: TcpStream,
    handler: &dyn Fn(&Req) -> Resp,
    log: &Mutex<Vec<Req>>,
    stop: &AtomicBool,
) {
    let mut out = stream.try_clone().expect("поток ответа");
    let mut rd = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if rd.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut parts = line.split_whitespace();
        let (method, path) = match (parts.next(), parts.next()) {
            (Some(m), Some(p)) => (m.to_string(), p.to_string()),
            _ => return,
        };
        let mut headers = HashMap::new();
        loop {
            let mut h = String::new();
            if rd.read_line(&mut h).unwrap_or(0) == 0 {
                return;
            }
            let h = h.trim_end().to_string();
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
        // Запрос попадает в журнал до ответа: видны и задержанные вызовы.
        log.lock().expect("журнал запросов").push(req.clone());
        let text = match handler(&req) {
            Resp::Reply(code, text, extra) => {
                let mut head = format!(
                    "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\n",
                    if code == 200 { "OK" } else { "ERR" },
                    text.len()
                );
                for (name, value) in extra {
                    head.push_str(&format!("{name}: {value}\r\n"));
                }
                head.push_str("\r\n");
                head.push_str(&text);
                head
            }
            Resp::Raw(text) => text,
            Resp::Disconnect => return,
            Resp::Stall => {
                // Ждём таймаут клиента, но не дольше жизни теста.
                for _ in 0..100 {
                    if stop.load(Ordering::SeqCst) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
                return;
            }
        };
        if out.write_all(text.as_bytes()).is_err() || out.flush().is_err() {
            return;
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
        assert_eq!(self.code, 0, "stdout:\n{}\nstderr:\n{}", self.out, self.err);
        self
    }
    fn failed(&self) -> &Run {
        assert!(self.code != 0, "ожидался отказ\nstdout:\n{}", self.out);
        assert!(
            self.out.trim().is_empty(),
            "при отказе stdout должен быть пуст:\n{}",
            self.out
        );
        self
    }
    /// Ни токена, ни тел ответов, ни идентификаторов операций в диагностике.
    fn safe(&self) -> &Run {
        for needle in [TOKEN, SECRET_MARK, OP_ID, "Bearer"] {
            assert!(
                !self.out.contains(needle) && !self.err.contains(needle),
                "в выводе есть то, чего там быть не должно ({needle})\n\
                 stdout:\n{}\nstderr:\n{}",
                self.out,
                self.err
            );
        }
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
            .unwrap_or_else(|e| panic!("stdout не JSON ({e}):\n{}", self.out))
    }
}

struct Case {
    dir: TempDir,
}

impl Case {
    fn new() -> Case {
        Case {
            dir: tempfile::tempdir().expect("рабочий каталог"),
        }
    }
    fn manifest_file(&self, text: &str) -> String {
        let path = self.dir.path().join("m.json");
        std::fs::write(&path, text).expect("запись манифеста");
        path.to_string_lossy().into_owned()
    }
    fn run(&self, args: &[&str]) -> Run {
        let out = Command::new(BIN)
            .current_dir(self.dir.path())
            .arg("publish")
            .args(args)
            .env("TYPEQL_SYNC_LOADER_TOKEN", TOKEN)
            .output()
            .expect("запуск typeql-sync");
        Run {
            code: out.status.code().unwrap_or(-1),
            out: String::from_utf8_lossy(&out.stdout).into_owned(),
            err: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }
    /// Локальное состояние: кроме самого манифеста ничего появиться не должно.
    fn stray(&self) -> Vec<String> {
        std::fs::read_dir(self.dir.path())
            .expect("чтение каталога")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n != "m.json")
            .collect()
    }
}

/// Аргументы публикации: порт, манифест и обязательный здесь `--respond-async`.
fn args(port: u16, path: &str, extra: &[&str]) -> Vec<String> {
    let mut a = vec![
        "--port".to_string(),
        port.to_string(),
        "--manifest".to_string(),
        path.to_string(),
        "--respond-async".to_string(),
    ];
    a.extend(extra.iter().map(|s| s.to_string()));
    a
}

fn run_async(case: &Case, port: u16, path: &str, extra: &[&str]) -> Run {
    let a = args(port, path, extra);
    case.run(&a.iter().map(String::as_str).collect::<Vec<_>>())
}

// ---------------------------------------------------------------------------
// Манифест и квитанция
// ---------------------------------------------------------------------------

fn manifest() -> Value {
    json!({
        "source": "raw.USERS",
        "generation": "initial",
        "batch_id": 42,
        "breaking": false,
        "parts": [
            {"version": 0, "schema_version": 2, "expected_rows": 1},
            {"version": 1, "schema_version": 3, "expected_rows": 1532},
        ],
    })
}

fn receipt(m: &Value) -> Value {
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
        "breaking": m["breaking"],
        "published_at": STAMP,
        "rows": rows,
        "content_hash": if rows == 0 {typeql_sync::protocol::batch_hash(&[])} else {"a".repeat(64)},
    })
}

fn queued(status: &str, id: &str) -> Value {
    json!({"status": status, "operation_id": id})
}

/// Сервер асинхронного пути: `/readyz` готов, POST отдаёт корректный 202,
/// первые `pending` опросов — снова 202 с обязательным `Location`, затем
/// финальная квитанция v1 без обёртки.
fn async_mock(m: Value, pending: usize) -> Mock {
    let polls = Arc::new(AtomicUsize::new(0));
    mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
        ("GET", path) if path == op_path(OP_ID) => {
            if polls.fetch_add(1, Ordering::SeqCst) < pending {
                accepted("checking", OP_ID)
            } else {
                json_resp(200, &receipt(&m))
            }
        }
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    })
}

/// Общая проверка запроса публикации.
fn check_post(r: &Req, m: &Value) {
    assert_eq!(r.route(), PUBLISH_PATH);
    assert_eq!(
        r.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str()),
        "токен уходит заголовком bearer"
    );
    assert_eq!(
        r.header("prefer").map(str::trim),
        Some("respond-async"),
        "при --respond-async обязателен Prefer"
    );
    let sent: Value = serde_json::from_slice(&r.body).expect("тело запроса — JSON");
    assert_eq!(sent, *m, "тело запроса совпадает с манифестом");
}

// ---------------------------------------------------------------------------
// Успешные сценарии
// ---------------------------------------------------------------------------

#[test]
fn accepted_then_polled_once_prints_receipt() {
    let m = manifest();
    let srv = async_mock(m.clone(), 0);
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &[]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));

    // Порядок: готовность, публикация, ровно один опрос по ожидаемому адресу.
    assert_eq!(
        srv.routes(),
        vec![
            "/readyz".to_string(),
            PUBLISH_PATH.to_string(),
            op_path(OP_ID)
        ]
    );
    assert_eq!(srv.paths()[2], poll_path(OP_ID), "опрос идёт с ?wait=20");
    check_post(&srv.posts()[0], &m);
    assert!(case.stray().is_empty(), "локальное состояние не трогаем");
}

#[test]
fn poll_uses_same_token_and_readyz_has_none() {
    let m = manifest();
    let srv = async_mock(m.clone(), 1);
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());
    run_async(&case, srv.port, &path, &[]).ok().safe();

    let ready = srv
        .hits()
        .into_iter()
        .find(|r| r.route() == "/readyz")
        .expect("запрос готовности");
    assert!(
        ready.header("authorization").is_none(),
        "/readyz без токена"
    );

    let bearer = format!("Bearer {TOKEN}");
    for poll in srv.polls() {
        assert_eq!(poll.method, "GET");
        assert_eq!(poll.header("authorization"), Some(bearer.as_str()));
        assert!(poll.body.is_empty(), "у опроса нет тела");
        assert_eq!(poll.path, poll_path(OP_ID));
    }
}

#[test]
fn repeated_202_keeps_same_id_without_new_post() {
    let m = manifest();
    // Два промежуточных 202 подряд, затем финальная квитанция.
    let srv = async_mock(m.clone(), 2);
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let started = Instant::now();
    let run = run_async(&case, srv.port, &path, &[]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    assert_eq!(
        srv.posts().len(),
        1,
        "повторного POST при 202 быть не должно"
    );
    let polls = srv.polls();
    assert_eq!(polls.len(), 3);
    for poll in &polls {
        assert_eq!(
            poll.path,
            poll_path(OP_ID),
            "идентификатор операции прежний"
        );
    }
    // Сервер отвечает сразу, поэтому между быстрыми опросами нужна пауза.
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "опрос не должен идти без пауз, прошло {:?}",
        started.elapsed()
    );
}

#[test]
fn extra_fields_in_202_are_ignored() {
    let m = manifest();
    let body = m.clone();
    // Минимум по контракту — status и operation_id; остальное не мешает.
    let extra = json!({
        "status": "queued",
        "operation_id": OP_ID,
        "retry_after": 1,
        "note": SECRET_MARK,
        "links": {"self": SECRET_MARK},
    })
    .to_string();
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted_raw(extra.clone(), &[op_path(OP_ID)]),
        ("GET", path) if path == op_path(OP_ID) => json_resp(200, &receipt(&body)),
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &[]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    assert_eq!(srv.paths().last().cloned(), Some(poll_path(OP_ID)));
}

#[test]
fn checking_status_and_both_queued_states_are_accepted() {
    let m = manifest();
    let body = m.clone();
    let posts = Arc::new(AtomicUsize::new(0));
    // Первый 202 — checking, промежуточный опрос — queued: оба допустимы.
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("checking", OP_ID),
        ("GET", path) if path == op_path(OP_ID) => {
            if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                accepted("queued", OP_ID)
            } else {
                json_resp(200, &receipt(&body))
            }
        }
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &[]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    assert_eq!(srv.polls().len(), 2);
}

#[test]
fn final_receipt_is_plain_v1_without_wrapper() {
    let m = manifest();
    let body = m.clone();
    // Обёртка вокруг квитанции контрактом не предусмотрена и не принимается.
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
        ("GET", path) if path == op_path(OP_ID) => {
            json_resp(200, &json!({"status": "done", "result": receipt(&body)}))
        }
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    run_async(&case, srv.port, &path, &["--timeout", "5"])
        .failed()
        .safe();
    assert_eq!(srv.posts().len(), 1);
    assert_eq!(
        srv.polls().len(),
        1,
        "после негодной квитанции опрос прекращается"
    );
}

#[test]
fn synchronous_200_from_old_server_still_works() {
    let m = manifest();
    let body = m.clone();
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => json_resp(200, &receipt(&body)),
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &[]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    // Старый сервер ответил сразу: опроса операций нет.
    assert!(srv.polls().is_empty(), "лишний опрос: {:?}", srv.routes());
    assert_eq!(srv.posts().len(), 1);
    check_post(&srv.posts()[0], &m);
}

// ---------------------------------------------------------------------------
// Повтор после подтверждённой публикации
// ---------------------------------------------------------------------------

#[test]
fn replay_answered_synchronously_by_the_same_receipt() {
    let m = manifest();
    let body = m.clone();
    let posts = Arc::new(AtomicUsize::new(0));
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => {
            if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                accepted("queued", OP_ID)
            } else {
                // Повтор уже известной публикации: та же квитанция сразу.
                json_resp(200, &receipt(&body))
            }
        }
        ("GET", path) if path == op_path(OP_ID) => json_resp(200, &receipt(&body)),
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &["--check-replay"]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    let posts = srv.posts();
    assert_eq!(posts.len(), 2, "повтор — ровно один дополнительный POST");
    assert_eq!(posts[0].body, posts[1].body, "повтор байт в байт");
    assert_eq!(posts[0].header("prefer"), posts[1].header("prefer"));
    assert_eq!(
        posts[0].header("authorization"),
        posts[1].header("authorization")
    );
}

#[test]
fn sync_first_then_replay_accepted_with_new_operation() {
    // Первый POST отвечает сразу, а повтор уходит в асинхронный путь:
    // операция видна впервые, поэтому идентификатор у неё свой.
    let m = manifest();
    let body = m.clone();
    let posts = Arc::new(AtomicUsize::new(0));
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => {
            if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                json_resp(200, &receipt(&body))
            } else {
                accepted("queued", OTHER_ID)
            }
        }
        ("GET", path) if path == op_path(OTHER_ID) => json_resp(200, &receipt(&body)),
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &["--check-replay", "--progress"]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    // Первый POST ответил сразу, поэтому сигнала приёмки нет совсем: 202
    // повтора его не печатает, а счётчики учитывают опрос и сам повтор.
    assert_eq!(run.err, "typeql-sync poll_get=1 replay_post=1\n");
    // Готовность один раз, два POST и ровно один опрос новой операции.
    assert_eq!(
        srv.routes(),
        vec![
            "/readyz".to_string(),
            PUBLISH_PATH.to_string(),
            PUBLISH_PATH.to_string(),
            op_path(OTHER_ID),
        ]
    );
    let polls = srv.polls();
    assert_eq!(polls.len(), 1);
    assert_eq!(polls[0].path, poll_path(OTHER_ID));
    let posts = srv.posts();
    assert_eq!(posts[0].body, posts[1].body, "повтор байт в байт");
    check_post(&posts[1], &m);
}

#[test]
fn replay_answered_by_202_with_previous_id_then_same_receipt() {
    let m = manifest();
    let srv = async_mock(m.clone(), 0);
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &["--check-replay"]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    assert_eq!(srv.posts().len(), 2);
    let polls = srv.polls();
    assert_eq!(polls.len(), 2, "по одному опросу на каждую отправку");
    for poll in &polls {
        assert_eq!(
            poll.path,
            poll_path(OP_ID),
            "повтор ведёт к прежней операции"
        );
    }
    assert_eq!(
        srv.routes(),
        vec![
            "/readyz".to_string(),
            PUBLISH_PATH.to_string(),
            op_path(OP_ID),
            PUBLISH_PATH.to_string(),
            op_path(OP_ID),
        ],
        "готовность проверяется один раз, порядок остальных запросов строгий"
    );
}

#[test]
fn replay_failure_is_reported_separately_after_first_publication() {
    let m = manifest();
    let body = m.clone();
    let posts = Arc::new(AtomicUsize::new(0));
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => {
            if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                accepted("queued", OP_ID)
            } else {
                json_resp(500, &json!({"detail": SECRET_MARK}))
            }
        }
        ("GET", path) if path == op_path(OP_ID) => json_resp(200, &receipt(&body)),
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &["--check-replay"]);
    run.failed().safe().mentions("повтор");
    assert_eq!(srv.posts().len(), 2, "третьей отправки быть не должно");
    assert!(case.stray().is_empty());
}

// ---------------------------------------------------------------------------
// Нарушения адреса операции: ни одного опроса и ни одного повторного POST
// ---------------------------------------------------------------------------

/// Случай отказа на стадии 202: код, тело и все заголовки `Location` целиком.
/// Тело задаётся текстом, чтобы можно было проверить и дубли ключей JSON.
struct Bad {
    what: &'static str,
    code: u16,
    body: String,
    locations: Vec<String>,
}

fn bad(what: &'static str, body: String, locations: &[String]) -> Bad {
    Bad {
        what,
        code: 202,
        body,
        locations: locations.to_vec(),
    }
}

/// Корректное тело 202: нарушение в таком случае только в заголовках.
fn good_body() -> String {
    queued("queued", OP_ID).to_string()
}

fn bad_accept_cases() -> Vec<Bad> {
    let good_loc = [op_path(OP_ID)];
    let id_cases = [
        ("идентификатор короче 32", "7f3a9c1b4e2d60a85f19c3b70d4e8a2"),
        (
            "идентификатор длиннее 32",
            "7f3a9c1b4e2d60a85f19c3b70d4e8a260",
        ),
        ("верхний регистр hex", "7F3A9C1B4E2D60A85F19C3B70D4E8A26"),
        ("не hex", "7f3a9c1b4e2d60a85f19c3b70d4e8azz"),
        ("дефисы вместо hex", "7f3a9c1b-4e2d-60a8-5f19-c3b70d4e8a"),
        ("подчёркивание", "7f3a9c1b4e2d60a85f19c3b70d4e8a_6"),
        ("пустой идентификатор", ""),
        ("пробел внутри", "7f3a9c1b4e2d60a8 5f19c3b70d4e8a2"),
        ("не ascii", "7f3a9c1b4e2d60a85f19c3b70d4e8aые"),
        ("обход каталога", "../batches/publish"),
        ("экранированный слеш", "7f3a9c1b4e2d60a85f19c3b70d4%2F26"),
    ];

    let mut cases: Vec<Bad> = id_cases
        .iter()
        .map(|&(what, id)| bad(what, queued("queued", id).to_string(), &[op_path(id)]))
        .collect();

    cases.extend([
        // Форма Location: любой хост, схема, query или фрагмент недопустимы.
        bad(
            "абсолютный URL",
            good_body(),
            &[format!("http://127.0.0.1:9{}", op_path(OP_ID))],
        ),
        bad(
            "чужой хост",
            good_body(),
            &[format!("http://example.invalid{}", op_path(OP_ID))],
        ),
        bad(
            "протокольно-относительный",
            good_body(),
            &[format!("//127.0.0.1{}", op_path(OP_ID))],
        ),
        bad("иной путь", good_body(), &[format!("/api/v1/ops/{OP_ID}")]),
        bad(
            "путь без версии",
            good_body(),
            &[format!("/operations/{OP_ID}")],
        ),
        bad(
            "хвостовой слеш",
            good_body(),
            &[format!("{}/", op_path(OP_ID))],
        ),
        bad(
            "query wait=20 в Location",
            good_body(),
            &[format!("{}?wait=20", op_path(OP_ID))],
        ),
        bad(
            "пустой query",
            good_body(),
            &[format!("{}?", op_path(OP_ID))],
        ),
        bad(
            "произвольный параметр",
            good_body(),
            &[format!("{}?debug=1", op_path(OP_ID))],
        ),
        bad("фрагмент", good_body(), &[format!("{}#x", op_path(OP_ID))]),
        bad(
            "относительный без слеша",
            good_body(),
            &[format!("operations/{OP_ID}")],
        ),
        // Единственность Location.
        bad("нет Location", good_body(), &[]),
        bad(
            "два одинаковых Location",
            good_body(),
            &[op_path(OP_ID), op_path(OP_ID)],
        ),
        bad(
            "два разных Location",
            good_body(),
            &[op_path(OP_ID), op_path(OTHER_ID)],
        ),
        // Расхождение тела и адреса.
        bad(
            "Location на другую операцию",
            good_body(),
            &[op_path(OTHER_ID)],
        ),
        // Тело 202.
        bad(
            "нет operation_id",
            json!({"status": "queued"}).to_string(),
            &good_loc,
        ),
        bad(
            "нет status",
            json!({"operation_id": OP_ID}).to_string(),
            &good_loc,
        ),
        bad(
            "неизвестный статус",
            queued("running", OP_ID).to_string(),
            &good_loc,
        ),
        bad(
            "статус published в 202",
            queued("published", OP_ID).to_string(),
            &good_loc,
        ),
        bad(
            "числовой operation_id",
            json!({"status": "queued", "operation_id": 7}).to_string(),
            &good_loc,
        ),
        bad(
            "статус не строка",
            json!({"status": 1, "operation_id": OP_ID}).to_string(),
            &good_loc,
        ),
        bad(
            "тело не объект",
            json!([queued("queued", OP_ID)]).to_string(),
            &good_loc,
        ),
        bad("пустое тело", String::new(), &good_loc),
        bad(
            "битый JSON",
            format!("{{\"status\":\"queued\" {SECRET_MARK}"),
            &good_loc,
        ),
        // Дубли ключей контракта отвергаются, даже если оба значения годны.
        bad(
            "дубль operation_id",
            format!(
                "{{\"status\":\"queued\",\"operation_id\":\"{OP_ID}\",\
                     \"operation_id\":\"{OTHER_ID}\"}}"
            ),
            &good_loc,
        ),
        bad(
            "дубль одинакового operation_id",
            format!(
                "{{\"status\":\"queued\",\"operation_id\":\"{OP_ID}\",\
                     \"operation_id\":\"{OP_ID}\"}}"
            ),
            &good_loc,
        ),
        bad(
            "дубль status",
            format!(
                "{{\"status\":\"queued\",\"status\":\"checking\",\
                     \"operation_id\":\"{OP_ID}\"}}"
            ),
            &good_loc,
        ),
    ]);

    // Коды, которых в контракте нет: ни публикации, ни опроса из них не следует.
    for code in [201u16, 203, 302, 303, 307] {
        cases.push(Bad {
            what: "неожиданный код вместо 202",
            code,
            body: good_body(),
            locations: good_loc.to_vec(),
        });
    }
    cases
}

#[test]
fn invalid_acceptance_stops_before_any_poll() {
    for case_def in bad_accept_cases() {
        let (code, body, locations) = (
            case_def.code,
            case_def.body.clone(),
            case_def.locations.clone(),
        );
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
            ("POST", PUBLISH_PATH) => Resp::Reply(
                code,
                body.clone(),
                locations.iter().map(|l| ("Location", l.clone())).collect(),
            ),
            // Любой опрос здесь уже нарушение, поэтому ответ заведомо годный.
            _ => json_resp(200, &receipt(&manifest())),
        });
        let case = Case::new();
        let m = manifest();
        let path = case.manifest_file(&m.to_string());

        let run = run_async(
            &case,
            srv.port,
            &path,
            &["--check-replay", "--timeout", "5"],
        );
        assert!(
            run.code != 0,
            "ответ «{}» ({}) должен быть отвергнут\nstdout:\n{}\nstderr:\n{}",
            case_def.what,
            case_def.code,
            run.out,
            run.err
        );
        run.failed().safe();
        assert!(
            srv.polls().is_empty(),
            "«{}»: опроса быть не должно, запросы {:?}",
            case_def.what,
            srv.paths()
        );
        assert_eq!(
            srv.posts().len(),
            1,
            "«{}»: повторного POST нет",
            case_def.what
        );
        assert!(
            case.stray().is_empty(),
            "«{}»: состояние не меняется",
            case_def.what
        );
    }
}

/// Те же нарушения, но уже в промежуточном `202` опроса: клиент обязан
/// остановиться после первого же негодного ответа, без нового POST.
fn bad_poll_answer(what: &str, answer: Resp) {
    let m = manifest();
    let answer = Mutex::new(Some(answer));
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
        ("GET", path) if path == op_path(OP_ID) => answer
            .lock()
            .expect("ответ опроса")
            .take()
            .unwrap_or_else(|| json_resp(200, &json!({"detail": SECRET_MARK}))),
        _ => json_resp(200, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(
        &case,
        srv.port,
        &path,
        &["--check-replay", "--timeout", "5"],
    );
    assert!(
        run.code != 0,
        "«{what}» должен быть отвергнут\nstdout:\n{}",
        run.out
    );
    run.failed().safe();
    assert_eq!(srv.posts().len(), 1, "«{what}»: повторного POST нет");
    assert_eq!(srv.polls().len(), 1, "«{what}»: лишних опросов нет");
    assert!(case.stray().is_empty(), "«{what}»: состояние не меняется");
}

#[test]
fn poll_202_without_location_stops() {
    bad_poll_answer(
        "202 опроса без Location",
        accepted_raw(queued("checking", OP_ID).to_string(), &[]),
    );
}

#[test]
fn poll_202_with_duplicate_location_stops() {
    bad_poll_answer(
        "два Location в 202 опроса",
        accepted_raw(
            queued("checking", OP_ID).to_string(),
            &[op_path(OP_ID), op_path(OP_ID)],
        ),
    );
}

#[test]
fn poll_202_with_query_in_location_stops() {
    bad_poll_answer(
        "query в Location опроса",
        accepted_raw(
            queued("checking", OP_ID).to_string(),
            &[format!("{}?wait=20", op_path(OP_ID))],
        ),
    );
}

#[test]
fn poll_202_with_absolute_location_stops() {
    bad_poll_answer(
        "абсолютный Location в опросе",
        accepted_raw(
            queued("checking", OP_ID).to_string(),
            &[format!("http://127.0.0.1:9{}", op_path(OP_ID))],
        ),
    );
}

#[test]
fn location_must_not_change_between_polls() {
    bad_poll_answer(
        "Location на другую операцию",
        accepted_raw(queued("checking", OP_ID).to_string(), &[op_path(OTHER_ID)]),
    );
}

#[test]
fn operation_id_must_not_change_between_polls() {
    bad_poll_answer(
        "другой operation_id в опросе",
        accepted("checking", OTHER_ID),
    );
}

#[test]
fn poll_202_with_duplicate_status_key_stops() {
    bad_poll_answer(
        "дубль status в 202 опроса",
        accepted_raw(
            format!(
                "{{\"status\":\"checking\",\"status\":\"queued\",\
                     \"operation_id\":\"{OP_ID}\"}}"
            ),
            &[op_path(OP_ID)],
        ),
    );
}

#[test]
fn poll_202_with_short_operation_id_stops() {
    bad_poll_answer(
        "короткий operation_id в опросе",
        accepted_raw(
            queued("checking", "7f3a9c1b4e2d60a85f19c3b70d4e8a2").to_string(),
            &[op_path("7f3a9c1b4e2d60a85f19c3b70d4e8a2")],
        ),
    );
}

#[test]
fn poll_202_with_extra_fields_is_accepted() {
    // Зеркало к отказам: лишние поля в 202 опроса не мешают дойти до квитанции.
    let m = manifest();
    let body = m.clone();
    let polls = Arc::new(AtomicUsize::new(0));
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
        ("GET", path) if path == op_path(OP_ID) => {
            if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                accepted_raw(
                    json!({"status": "checking", "operation_id": OP_ID,
                           "progress": 0.5, "note": SECRET_MARK})
                    .to_string(),
                    &[op_path(OP_ID)],
                )
            } else {
                json_resp(200, &receipt(&body))
            }
        }
        _ => json_resp(404, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(&case, srv.port, &path, &[]);
    run.ok().safe();
    assert_eq!(run.receipt(), receipt(&m));
    assert_eq!(srv.posts().len(), 1);
    assert_eq!(srv.polls().len(), 2);
}

// ---------------------------------------------------------------------------
// Отказы на опросе: команда останавливается без нового POST
// ---------------------------------------------------------------------------

fn poll_failure(label: &str, answer: impl Fn() -> Resp + Send + Sync + 'static) {
    let m = manifest();
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
        ("GET", path) if path == op_path(OP_ID) => answer(),
        _ => json_resp(200, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let run = run_async(
        &case,
        srv.port,
        &path,
        &["--check-replay", "--timeout", "2"],
    );
    assert!(
        run.code != 0,
        "«{label}» должен быть отвергнут\nstdout:\n{}",
        run.out
    );
    run.failed().safe();
    assert_eq!(srv.posts().len(), 1, "«{label}»: повторного POST нет");
    assert_eq!(srv.polls().len(), 1, "«{label}»: лишних опросов нет");
    assert!(case.stray().is_empty(), "«{label}»: состояние не меняется");
}

#[test]
fn poll_conflict_409_stops() {
    poll_failure("409", || {
        json_resp(409, &json!({"status": "conflict", "detail": SECRET_MARK}))
    });
}

#[test]
fn poll_rejected_422_stops() {
    poll_failure("422", || {
        json_resp(422, &json!({"status": "rejected", "detail": SECRET_MARK}))
    });
}

#[test]
fn poll_retries_network_and_server_errors_with_retry_after() {
    for status in [0, 500, 503] {
        let attempts = AtomicUsize::new(0);
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({})),
            ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
            ("GET", path) if path == op_path(OP_ID) => {
                if attempts.fetch_add(1, Ordering::SeqCst) > 0 {
                    json_resp(200, &receipt(&manifest()))
                } else if status == 0 {
                    Resp::Disconnect
                } else {
                    Resp::Reply(status, "{}".into(), vec![("Retry-After", "1".into())])
                }
            }
            _ => panic!(),
        });
        let case = Case::new();
        let path = case.manifest_file(&manifest().to_string());
        let before = std::time::Instant::now();
        run_async(&case, srv.port, &path, &["--timeout", "5"])
            .ok()
            .safe();
        assert!(before.elapsed() >= std::time::Duration::from_secs(1));
        assert_eq!(srv.posts().len(), 1);
        assert_eq!(srv.polls().len(), 2);
    }
}

#[test]
fn retry_after_from_202_cannot_exceed_command_deadline() {
    let srv = mock(move |r| match r.route() {
        "/readyz" => json_resp(200, &json!({})),
        PUBLISH_PATH => Resp::Reply(
            202,
            queued("queued", OP_ID).to_string(),
            vec![("Location", op_path(OP_ID)), ("Retry-After", "60".into())],
        ),
        _ => panic!(),
    });
    let case = Case::new();
    let path = case.manifest_file(&manifest().to_string());
    run_async(&case, srv.port, &path, &["--timeout", "2"])
        .failed()
        .safe();
    assert!(srv.polls().is_empty());
}

#[test]
fn missing_operation_repeats_identical_post() {
    for code in [400, 404] {
        let posts = AtomicUsize::new(0);
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({})),
            ("POST", PUBLISH_PATH) if posts.fetch_add(1, Ordering::SeqCst) == 0 => {
                accepted("queued", OP_ID)
            }
            ("POST", PUBLISH_PATH) => json_resp(200, &receipt(&manifest())),
            ("GET", path) if path == op_path(OP_ID) => json_resp(code, &json!({})),
            _ => panic!(),
        });
        let case = Case::new();
        let path = case.manifest_file(&manifest().to_string());
        run_async(&case, srv.port, &path, &["--timeout", "5"])
            .ok()
            .safe();
        let sent = srv.posts();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].body, sent[1].body);
        assert!(
            sent.iter()
                .all(|r| r.header("prefer") == Some("respond-async"))
        );
    }
}

#[test]
fn poll_broken_json_stops() {
    poll_failure("битый JSON", || {
        let body = format!("{{нет {SECRET_MARK}");
        Resp::Raw(format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        ))
    });
}

#[test]
fn poll_receipt_not_matching_manifest_stops() {
    poll_failure("чужая квитанция", || {
        let mut bad = receipt(&manifest());
        bad["batch_id"] = json!(43);
        json_resp(200, &bad)
    });
}

#[test]
fn poll_redirect_is_not_followed() {
    poll_failure("редирект", || {
        Resp::Reply(302, "{}".to_string(), vec![("Location", op_path("other"))])
    });
}

#[test]
fn poll_timeout_is_unknown_outcome() {
    poll_failure("таймаут", || Resp::Stall);
}

// ---------------------------------------------------------------------------
// Общий предел времени
// ---------------------------------------------------------------------------

#[test]
fn total_deadline_limits_endless_polling() {
    let m = manifest();
    let srv = mock(move |r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
        ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
        // Сервер никогда не заканчивает операцию: остановить обязан клиент.
        ("GET", path) if path == op_path(OP_ID) => accepted("checking", OP_ID),
        _ => json_resp(200, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&m.to_string());

    let started = Instant::now();
    let run = run_async(
        &case,
        srv.port,
        &path,
        &["--timeout", "2", "--check-replay"],
    );
    let spent = started.elapsed();
    run.failed().safe();
    assert!(
        spent < Duration::from_secs(20),
        "предел не сработал, прошло {spent:?}"
    );
    assert_eq!(
        srv.posts().len(),
        1,
        "после истечения срока новых отправок нет"
    );
    assert!(!srv.polls().is_empty());
    assert!(case.stray().is_empty());
}

#[test]
fn timeout_out_of_range_stops_before_any_request() {
    for value in ["0", "601", "много"] {
        let srv = async_mock(manifest(), 0);
        let case = Case::new();
        let path = case.manifest_file(&manifest().to_string());
        run_async(&case, srv.port, &path, &["--timeout", value])
            .failed()
            .safe();
        assert!(
            srv.hits().is_empty(),
            "таймаут {value}: запросов быть не должно"
        );
    }
}

#[test]
fn not_ready_stops_before_publishing() {
    let srv = mock(|r| match (r.method.as_str(), r.route()) {
        ("GET", "/readyz") => json_resp(503, &json!({"detail": SECRET_MARK})),
        _ => json_resp(200, &json!({"detail": SECRET_MARK})),
    });
    let case = Case::new();
    let path = case.manifest_file(&manifest().to_string());
    run_async(&case, srv.port, &path, &[])
        .failed()
        .safe()
        .mentions("503");
    assert!(srv.posts().is_empty(), "при неготовности публикации нет");
}

// ---------------------------------------------------------------------------
// Сигналы хода работы: флаг --progress
// ---------------------------------------------------------------------------
//
// Флаг независим от `--respond-async` и по умолчанию выключен. Весь вывод
// идёт в stderr и состоит только из счётчиков:
//
// * `typeql-sync accepted=202` — ровно один раз, сразу после полной проверки
//   самого первого `202` исходного POST и до начала опроса;
// * `typeql-sync poll_get=N replay_post=M` — одной строкой в конце сетевого
//   этапа и при успехе, и при ошибке.
//
// stdout не меняется, переменных данных в сигналах нет.
mod progress {
    use super::*;
    use std::process::{Child, Stdio};
    use std::sync::mpsc::{self, Receiver};

    const ACCEPTED: &str = "typeql-sync accepted=202";
    /// Предел ожидания в тестах: жёстких таймингов не проверяем, только то,
    /// что сигнал приходит до конца работы.
    const WAIT: Duration = Duration::from_secs(20);

    fn counters(poll_get: usize, replay_post: usize) -> String {
        format!("typeql-sync poll_get={poll_get} replay_post={replay_post}")
    }

    /// Строки прогресса в stderr: только они начинаются с имени команды.
    fn signals(err: &str) -> Vec<String> {
        err.lines()
            .map(str::trim_end)
            .filter(|l| l.starts_with("typeql-sync "))
            .map(str::to_string)
            .collect()
    }

    /// Проверяет, что сигналы — это ровно ожидаемый список строк.
    fn assert_signals(run: &Run, want: &[String]) {
        assert_eq!(
            signals(&run.err),
            want,
            "сигналы --progress\nstderr:\n{}",
            run.err
        );
    }

    #[test]
    fn synchronous_200_reports_zero_counters() {
        let m = manifest();
        let body = m.clone();
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
            ("POST", PUBLISH_PATH) => json_resp(200, &receipt(&body)),
            _ => json_resp(404, &json!({"detail": SECRET_MARK})),
        });
        let case = Case::new();
        let path = case.manifest_file(&m.to_string());
        // Без --respond-async: флаг прогресса самостоятелен.
        let run = case.run(&[
            "--port",
            &srv.port.to_string(),
            "--manifest",
            &path,
            "--progress",
        ]);
        run.ok().safe();
        assert_eq!(run.receipt(), receipt(&m), "stdout не меняется");
        // Приёмки 202 не было, опроса и повтора тоже.
        assert_signals(&run, &[counters(0, 0)]);
    }

    #[test]
    fn repeated_202_and_replay_count_every_attempt() {
        let m = manifest();
        // Два промежуточных 202, затем квитанция; повтор снова даёт 202.
        let srv = async_mock(m.clone(), 2);
        let case = Case::new();
        let path = case.manifest_file(&m.to_string());

        let run = run_async(&case, srv.port, &path, &["--check-replay", "--progress"]);
        run.ok().safe();
        assert_eq!(run.receipt(), receipt(&m), "stdout не меняется");
        // Три опроса в первой публикации и один в повторе; приёмка — только
        // у первичного POST, 202 повтора её не печатает.
        assert_eq!(srv.polls().len(), 4);
        assert_eq!(srv.posts().len(), 2);
        assert_signals(&run, &[ACCEPTED.to_string(), counters(4, 1)]);
    }

    #[test]
    fn invalid_location_reports_no_acceptance() {
        let m = manifest();
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
            ("POST", PUBLISH_PATH) => accepted_raw(
                queued("queued", OP_ID).to_string(),
                &[format!("http://127.0.0.1:9{}", op_path(OP_ID))],
            ),
            _ => json_resp(200, &receipt(&manifest())),
        });
        let case = Case::new();
        let path = case.manifest_file(&m.to_string());

        let run = run_async(&case, srv.port, &path, &["--check-replay", "--progress"]);
        run.failed().safe();
        // Проверка 202 не прошла: приёмки нет, опроса и повтора тоже.
        assert!(srv.polls().is_empty());
        assert_signals(&run, &[counters(0, 0)]);
    }

    #[test]
    fn conflict_on_poll_still_reports_counters() {
        let m = manifest();
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
            ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
            ("GET", path) if path == op_path(OP_ID) => {
                json_resp(409, &json!({"status": "conflict", "detail": SECRET_MARK}))
            }
            _ => json_resp(404, &json!({"detail": SECRET_MARK})),
        });
        let case = Case::new();
        let path = case.manifest_file(&m.to_string());

        let run = run_async(&case, srv.port, &path, &["--check-replay", "--progress"]);
        run.failed().safe();
        // Приёмка состоялась, начатый опрос посчитан, повтора после 409 нет.
        assert_signals(&run, &[ACCEPTED.to_string(), counters(1, 0)]);
    }

    #[test]
    fn without_flag_there_are_no_signals() {
        let m = manifest();
        let srv = async_mock(m.clone(), 1);
        let case = Case::new();
        let path = case.manifest_file(&m.to_string());

        let run = run_async(&case, srv.port, &path, &["--check-replay"]);
        run.ok().safe();
        assert_eq!(run.receipt(), receipt(&m));
        assert!(
            signals(&run.err).is_empty(),
            "без --progress сигналов быть не должно\nstderr:\n{}",
            run.err
        );
    }

    /// Запускает команду с открытыми каналами и отдаёт строки stderr по мере
    /// появления: так видно сигнал до завершения работы.
    fn spawn(case: &Case, port: u16, path: &str, extra: &[&str]) -> (Child, Receiver<String>) {
        let a = args(port, path, extra);
        let mut child = Command::new(BIN)
            .current_dir(case.dir.path())
            .arg("publish")
            .args(&a)
            .env("TYPEQL_SYNC_LOADER_TOKEN", TOKEN)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("запуск typeql-sync");
        let err = child.stderr.take().expect("stderr");
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    return;
                }
            }
        });
        (child, rx)
    }

    #[test]
    fn acceptance_is_visible_while_polling_is_still_blocked() {
        let m = manifest();
        let body = m.clone();
        // Ворота держат опрос открытым, пока тест не прочитает сигнал.
        let gate = Arc::new(AtomicBool::new(false));
        let held = gate.clone();
        let srv = mock(move |r| match (r.method.as_str(), r.route()) {
            ("GET", "/readyz") => json_resp(200, &json!({"status": "ready"})),
            ("POST", PUBLISH_PATH) => accepted("queued", OP_ID),
            ("GET", path) if path == op_path(OP_ID) => {
                // Ответ только по сигналу теста. Если сигнала так и не было,
                // отдаём 500: успех без прочитанной строки приёмки невозможен.
                for _ in 0..200 {
                    if held.load(Ordering::SeqCst) {
                        return json_resp(200, &receipt(&body));
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                json_resp(500, &json!({"detail": SECRET_MARK}))
            }
            _ => json_resp(404, &json!({"detail": SECRET_MARK})),
        });
        let case = Case::new();
        let path = case.manifest_file(&m.to_string());
        let (mut child, lines) = spawn(&case, srv.port, &path, &["--progress", "--timeout", "60"]);

        // Первый сигнал приходит, пока ответ на опрос ещё не отдан.
        let first = lines
            .recv_timeout(WAIT)
            .expect("сигнал приёмки не пришёл до конца опроса");
        assert_eq!(first, ACCEPTED, "первым идёт сигнал приёмки");
        assert!(
            child.try_wait().expect("состояние процесса").is_none(),
            "сигнал должен быть виден до завершения команды"
        );

        gate.store(true, Ordering::SeqCst);
        let code = child.wait().expect("ожидание команды").code().unwrap_or(-1);
        let mut out = String::new();
        child
            .stdout
            .take()
            .expect("stdout")
            .read_to_string(&mut out)
            .expect("чтение stdout");
        let mut rest = Vec::new();
        while let Ok(line) = lines.recv_timeout(WAIT) {
            rest.push(line);
        }

        assert_eq!(code, 0, "stderr:\n{}", rest.join("\n"));
        assert_eq!(
            serde_json::from_str::<Value>(&out).expect("stdout — JSON"),
            receipt(&m),
            "stdout не меняется"
        );
        assert_eq!(
            signals(&rest.join("\n")),
            vec![counters(1, 0)],
            "в конце ровно одна строка счётчиков"
        );
        assert_eq!(srv.polls().len(), 1);
    }
}

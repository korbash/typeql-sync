//! Сквозные проверки произвольного API на Lua (`sync.connector`) через CLI.
//!
//! Транспорт настоящий: HTTP-сервер поднимается на 127.0.0.1 в самом тесте
//! на `std::net::TcpListener`, внешних систем и секретов нет. Конфигурация,
//! контракты и каталог состояния лежат во временном каталоге.
//!
//! Договорённости, на которые опираются тесты:
//! * база запросов — `TYPEQL_SYNC_<ПОДКЛЮЧЕНИЕ>` (может содержать префикс пути);
//! * необязательный токен — `TYPEQL_SYNC_<ПОДКЛЮЧЕНИЕ>_TOKEN`,
//!   уходит заголовком `Authorization: Bearer <токен>`;
//! * у назначения ClickHouse адрес берётся так же из `TYPEQL_SYNC_CH`.
//!
//! Запуск: `cargo test --features http --test api`.
#![cfg(feature = "http")]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_typeql-sync");

// ---------------------------------------------------------------------------
// Минимальный HTTP-сервер на std::net
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Req {
    method: String,
    /// Полный путь с параметрами запроса, как его прислал клиент.
    path: String,
    headers: HashMap<String, String>,
    body: String,
}

impl Req {
    fn param(&self, name: &str) -> Option<String> {
        let (_, query) = self.path.split_once('?')?;
        query.split('&').find_map(|kv| {
            let (k, v) = kv.split_once('=')?;
            (k == name).then(|| v.to_string())
        })
    }
    fn route(&self) -> &str {
        self.path.split('?').next().unwrap_or("")
    }
}

struct Mock {
    addr: String,
    hits: Arc<Mutex<Vec<Req>>>,
}

impl Mock {
    fn url(&self, prefix: &str) -> String {
        format!("http://{}{prefix}", self.addr)
    }
    fn hits(&self) -> Vec<Req> {
        self.hits.lock().expect("журнал запросов").clone()
    }
    fn routes(&self) -> Vec<String> {
        self.hits().iter().map(|r| r.route().to_string()).collect()
    }
}

/// Поднять сервер. Обработчик возвращает код и тело ответа.
fn mock(handler: impl Fn(&Req) -> (u16, String) + Send + Sync + 'static) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").expect("сокет");
    let addr = listener.local_addr().expect("адрес").to_string();
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (handler, log) = (Arc::new(handler), hits.clone());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (handler, log) = (handler.clone(), log.clone());
            std::thread::spawn(move || serve(stream, &*handler, &log));
        }
    });
    Mock { addr, hits }
}

fn serve(stream: TcpStream, handler: &dyn Fn(&Req) -> (u16, String), log: &Mutex<Vec<Req>>) {
    let mut out = stream.try_clone().expect("поток ответа");
    let mut rd = BufReader::new(stream);
    // Соединение может быть переиспользовано клиентом: читаем запросы подряд.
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
            body: String::from_utf8_lossy(&body).into_owned(),
        };
        let (code, text) = handler(&req);
        log.lock().expect("журнал запросов").push(req);
        let resp = format!(
            "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{text}",
            if code == 200 { "OK" } else { "ERR" },
            text.len()
        );
        if out.write_all(resp.as_bytes()).is_err() || out.flush().is_err() {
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
    fn lacks(&self, needle: &str) -> &Run {
        assert!(
            !(self.out.contains(needle) || self.err.contains(needle)),
            "в выводе есть лишнее {needle:?}\nstdout:\n{}\nstderr:\n{}",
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

/// Синтетический рабочий каталог: конфиг, контракты, своё состояние и свой env.
struct Case {
    dir: TempDir,
    state: TempDir,
    env: Vec<(String, String)>,
}

impl Case {
    fn new(lua: &str, contracts: &serde_json::Value, env: &[(&str, &str)]) -> Case {
        let case = Case {
            dir: tempfile::tempdir().expect("каталог конфигурации"),
            state: tempfile::tempdir().expect("каталог состояния"),
            env: env
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        write(case.dir.path(), "sync.lua", lua);
        write(
            case.dir.path(),
            "sync.contracts.json",
            &serde_json::to_string_pretty(contracts).expect("контракты"),
        );
        case
    }

    fn run(&self, entry: &str) -> Run {
        self.run_with(entry, &[])
    }

    fn run_with(&self, entry: &str, extra: &[&str]) -> Run {
        let mut cmd = Command::new(BIN);
        cmd.current_dir(self.dir.path())
            .arg("sync.lua")
            .arg(entry)
            .arg("--state")
            .arg(self.state.path())
            .args(extra);
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        let o = cmd.output().expect("запуск typeql-sync");
        Run {
            code: o.status.code().unwrap_or(-1),
            out: String::from_utf8_lossy(&o.stdout).into_owned(),
            err: String::from_utf8_lossy(&o.stderr).into_owned(),
        }
    }
}

fn write(dir: &Path, name: &str, text: &str) {
    std::fs::write(dir.join(name), text).expect("запись файла");
}

// ---------------------------------------------------------------------------
// Контракт и данные
// ---------------------------------------------------------------------------

/// Те же ветви, что в `examples/sync.contracts.json`, плюс массив `tags` у V2.
fn contracts(entries: &[&str]) -> serde_json::Value {
    let map: serde_json::Map<String, serde_json::Value> = entries
        .iter()
        .map(|e| {
            let tag = e.replace('.', "_").to_uppercase();
            (
                e.to_string(),
                serde_json::json!({
                    "generation": 0,
                    "branches": [
                        { "version": 0, "schema_version": 31,
                          "table": format!("{tag}_DELETED"), "fields": [] },
                        { "version": 1, "schema_version": 41,
                          "table": format!("{tag}_V1"),
                          "fields": [{ "name": "amount", "type": "decimal" }],
                          "forbid": ["discount", "tags"] },
                        { "version": 2, "schema_version": 52,
                          "table": format!("{tag}_V2"),
                          "fields": [
                              { "name": "amount", "type": "decimal" },
                              { "name": "discount", "type": "decimal", "nullable": true },
                              { "name": "tags", "type": "json", "nullable": true,
                                "default": [] }
                          ] }
                    ]
                }),
            )
        })
        .collect();
    serde_json::json!({ "entries": map })
}

/// Ревизия выше 2^53: через f64 такое значение потеряло бы точность.
const BIG_REV: i64 = 9_007_199_254_740_993;

/// Две страницы по две записи, третья пустая. На второй странице повтор пары
/// (1, 10) из первой и явный Deleted.
fn page(n: usize) -> String {
    match n {
        1 => format!(
            r#"[{{"id":1,"revision":10,"amount":"150.00"}},
                {{"id":2,"revision":{BIG_REV},"amount":"90.50","discount":"5.00",
                  "tags":[["a",1],["b",2]]}}]"#
        ),
        2 => r#"[{"id":1,"revision":10,"amount":"150.00"},
                 {"id":3,"revision":12,"amount":"40.00","discount":null,"tags":[]},
                 {"id":4,"revision":13,"_deleted":true}]"#
            .to_string(),
        _ => "[]".to_string(),
    }
}

/// Простой постраничный читатель: размер страницы берём из `:batch{ read }`.
const PAGER: &str = r#"
    local function orders(api)
        local page = 1
        while true do
            local rows = api:get("/orders", { page = page, limit = api.read })
            if #rows == 0 then break end
            for _, row in ipairs(rows) do api:emit(row) end
            page = page + 1
        end
    end
"#;

/// `tail` дописывает остаток цепочки: `:batch` задаётся ровно один раз.
fn pager_config(tail: &str) -> String {
    format!(
        "{PAGER}
         return {{
            [\"raw.ORDERS\"] = sync.connector(\"shop\", orders):full(){tail},
         }}"
    )
}

/// Цепочка по умолчанию: две записи на страницу.
const READ2: &str = ":batch{ read = 2 }";

// ---------------------------------------------------------------------------
// Пагинация, повторы, типы
// ---------------------------------------------------------------------------

/// Две страницы, повтор внутри поставки, V1 и V2, явный null, вложенные
/// массивы и ревизия больше 2^53. Повторный запуск не даёт новых состояний.
#[test]
fn pagination_v1_v2_repeats_null_and_big_revision() {
    let api = mock(|req| {
        (
            200,
            page(req.param("page").unwrap_or_default().parse().unwrap_or(0)),
        )
    });
    let case = Case::new(
        &pager_config(READ2),
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &api.url(""))],
    );

    case.run("raw.ORDERS")
        .code(0)
        .has("read=5 repeated=1 new=4 rejected=0")
        // V1, две V2 и явный Deleted
        .has("v0=1 v1=1 v2=2")
        .has("принято");
    assert_eq!(
        api.routes(),
        vec!["/orders", "/orders", "/orders"],
        "две страницы с данными и одна пустая"
    );
    // Размер страницы пришёл из :batch{ read = 2 }.
    assert_eq!(api.hits()[0].param("limit").as_deref(), Some("2"));

    // Повторный запуск: все пары известны, поставки нет.
    case.run("raw.ORDERS")
        .code(0)
        .has("read=5 repeated=5 new=0")
        .has("без поставки");

    // Записанные блоки разбираем структурно: форматирование и экранирование
    // JSON внутри состояния подстрокой проверять нельзя.
    let rows = written_rows(case.state.path());
    assert_eq!(rows.len(), 4, "в черновик попали не все новые состояния");
    let row = rows
        .iter()
        .find(|r| lit_i64(&r["id"]) == Some(2))
        .expect("нет строки id = 2");
    // Точная ревизия 2^53+1 сохранена как целое, а не как f64.
    assert_eq!(lit_i64(&row["revision"]), Some(BIG_REV));
    // Вложенные массивы сохранены как есть.
    let values = row["values"].as_array().expect("values");
    assert!(
        values.contains(&serde_json::json!([["a", 1], ["b", 2]])),
        "вложенные массивы не сохранены: {values:?}"
    );
    assert!(values.contains(&serde_json::json!("90.50")));
}

/// Повтор известной пары пропускается до разбора нагрузки: ни невалидная метка
/// `_version`, ни новое поле не делают его отказом.
#[test]
fn known_pair_with_invalid_label_is_skipped_before_payload() {
    // Первый запуск забирает три страницы, дальше начинается второй запуск.
    let seen = Arc::new(AtomicUsize::new(0));
    let api = mock(move |req| {
        let n: usize = req.param("page").unwrap_or_default().parse().unwrap_or(0);
        if seen.fetch_add(1, Ordering::SeqCst) < 3 {
            return (200, page(n));
        }
        // Второй запуск отдаёт ту же пару (1, 10) с неизвестной меткой и
        // с полем, которого нет ни в одной ветви.
        if n == 1 {
            return (
                200,
                r#"[{"id":1,"revision":10,"_version":99,"mystery":{"x":[1,2]}}]"#.to_string(),
            );
        }
        (200, "[]".to_string())
    });
    let case = Case::new(
        &pager_config(READ2),
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &api.url(""))],
    );
    case.run("raw.ORDERS").code(0).has("new=4");
    case.run("raw.ORDERS")
        .code(0)
        .has("read=1 repeated=1 new=0 rejected=0")
        .has("без поставки");
}

/// База подключения может содержать префикс пути, а токен уходит заголовком.
/// Самого токена в конфиге нет — только имя подключения.
#[test]
fn base_prefix_and_token_from_environment() {
    let api = mock(|req| {
        if req.headers.get("authorization").map(String::as_str) != Some("Bearer t0ken") {
            return (401, r#"{"error":"no token"}"#.to_string());
        }
        if !req.route().starts_with("/api/") {
            return (404, r#"{"error":"bad prefix"}"#.to_string());
        }
        (
            200,
            page(req.param("page").unwrap_or_default().parse().unwrap_or(0)),
        )
    });
    let case = Case::new(
        &pager_config(READ2),
        &contracts(&["raw.ORDERS"]),
        &[
            ("TYPEQL_SYNC_SHOP", &api.url("/api")),
            ("TYPEQL_SYNC_SHOP_TOKEN", "t0ken"),
        ],
    );
    case.run("raw.ORDERS").code(0).has("new=4").has("принято");
    assert_eq!(api.routes()[0], "/api/orders");

    // Без токена вход останавливается, а не читает пустой результат.
    let case = Case::new(
        &pager_config(READ2),
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &api.url("/api"))],
    );
    case.run("raw.ORDERS").code(1).lacks("принято");
}

/// Тело POST — таблица Lua, уходит как JSON.
#[test]
fn post_sends_json_body() {
    let api = mock(|req| {
        if req.method != "POST" || req.route() != "/search" {
            return (404, "{}".to_string());
        }
        if !req.body.contains("\"foo\"") || !req.body.contains("\"x\"") {
            return (400, format!("{{\"body\":{:?}}}", req.body));
        }
        (200, page(1))
    });
    let lua = r#"
        return {
            ["raw.ORDERS"] = sync.connector("shop", function(api)
                for _, row in ipairs(api:post("/search", { foo = "x" })) do
                    api:emit(row)
                end
            end):full(),
        }
    "#;
    let case = Case::new(
        lua,
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &api.url(""))],
    );
    case.run("raw.ORDERS").code(0).has("new=2").has("принято");
    assert_eq!(api.hits().len(), 1);
    assert_eq!(api.hits()[0].method, "POST");
}

/// Невыбранный вход не выполняет свой callback: запроса к его адресу нет.
#[test]
fn unselected_entry_never_calls_the_api() {
    let api = mock(|req| {
        (
            200,
            page(req.param("page").unwrap_or_default().parse().unwrap_or(0)),
        )
    });
    let lua = format!(
        "{PAGER}
         return {{
            [\"raw.ORDERS\"] = sync.connector(\"shop\", orders):full():batch{{ read = 2 }},
            [\"raw.OTHER\"] = sync.connector(\"shop\", function(api)
                for _, row in ipairs(api:get(\"/other\")) do api:emit(row) end
            end):full(),
         }}"
    );
    let case = Case::new(
        &lua,
        &contracts(&["raw.ORDERS", "raw.OTHER"]),
        &[("TYPEQL_SYNC_SHOP", &api.url(""))],
    );
    case.run("raw.ORDERS").code(0).has("new=4");
    assert!(
        !api.routes().iter().any(|r| r == "/other"),
        "невыбранный вход сходил в API: {:?}",
        api.routes()
    );
}

/// Ошибка HTTP на второй странице после частичной выдачи: поставки нет,
/// прогресс не двинулся. После исправления повторный запуск проходит целиком.
#[test]
fn http_error_after_partial_output_keeps_the_position() {
    let broken = Arc::new(AtomicUsize::new(1));
    let flag = broken.clone();
    let api = mock(move |req| {
        let n: usize = req.param("page").unwrap_or_default().parse().unwrap_or(0);
        if n == 2 && flag.load(Ordering::SeqCst) == 1 {
            return (500, r#"{"error":"page 2 is broken"}"#.to_string());
        }
        (200, page(n))
    });
    let case = Case::new(
        &pager_config(READ2),
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &api.url(""))],
    );
    case.run("raw.ORDERS").code(1).lacks("принято");

    broken.store(0, Ordering::SeqCst);
    // Прогресса не было: все четыре состояния новые именно сейчас.
    case.run("raw.ORDERS")
        .code(0)
        .has("read=5 repeated=1 new=4")
        .has("принято");
}

// ---------------------------------------------------------------------------
// Связка: произвольный GET -> ClickHouse
// ---------------------------------------------------------------------------

/// Весь путь целиком: чтение API, запись блоков в ClickHouse и приём TypeQL.
/// `bytes = 1` даёт отдельный блок на запись, поэтому запросов к ClickHouse
/// столько же, сколько записанных частей. Ошибка ClickHouse не продвигает
/// приём, после исправления повторный запуск проходит.
#[test]
fn connector_to_clickhouse() {
    let api = mock(|req| {
        (
            200,
            page(req.param("page").unwrap_or_default().parse().unwrap_or(0)),
        )
    });
    let broken = Arc::new(AtomicUsize::new(1));
    let flag = broken.clone();
    let ch = mock(move |_| {
        if flag.load(Ordering::SeqCst) == 1 {
            (
                500,
                "Code: 60. Table staging.blocks doesn't exist".to_string(),
            )
        } else {
            (200, String::new())
        }
    });
    let case = Case::new(
        &pager_config(
            ":to(sync.clickhouse(\"ch\", \"staging.blocks\")):batch{ read = 2, bytes = 1 }",
        ),
        &contracts(&["raw.ORDERS"]),
        &[
            ("TYPEQL_SYNC_SHOP", &api.url("")),
            ("TYPEQL_SYNC_CH", &ch.url("")),
        ],
    );

    // Отказ назначения: приёма нет, прогресс не продвинут.
    case.run("raw.ORDERS").code(1).lacks("принято");
    assert!(!ch.hits().is_empty(), "запроса к ClickHouse не было");

    broken.store(0, Ordering::SeqCst);
    let failed = ch.hits().len();
    case.run("raw.ORDERS")
        .code(0)
        .has("read=5 repeated=1 new=4")
        .has("принято");

    // Запросы успешного запуска разбираем как JSONEachRow.
    let sent = ch.hits();
    let ok_requests = &sent[failed..];
    assert!(!ok_requests.is_empty(), "запроса к ClickHouse не было");
    for r in ok_requests {
        assert_eq!(r.method, "POST");
        let query = r.param("query").expect("нет параметра query");
        assert!(
            query.contains("staging.blocks") && query.contains("JSONEachRow"),
            "запрос вставки не в ту таблицу: {query}"
        );
    }
    let rows = staging(ok_requests);
    assert_eq!(rows.len(), 4, "в ClickHouse ушли не все новые состояния");
    // bytes = 1 закрывает блок на каждой строке, поэтому запрос на строку.
    assert_eq!(ok_requests.len(), rows.len());

    let mut ids: Vec<i64> = rows.iter().map(|r| num(&r.id)).collect();
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3, 4]);

    let by_id = |id: i64| {
        rows.iter()
            .find(|r| num(&r.id) == id)
            .unwrap_or_else(|| panic!("нет строки id={id}"))
    };
    // V1: только amount, точное десятичное строкой.
    assert_eq!(by_id(1).version, 1);
    assert_eq!(by_id(1).payload["amount"], serde_json::json!("150.00"));
    assert!(by_id(1).payload.get("discount").is_none());
    // V2: явный null, вложенные массивы и ревизия больше 2^53.
    assert_eq!(by_id(2).version, 2);
    assert_eq!(num(&by_id(2).revision), BIG_REV);
    // Колонка JSON передаётся текстом литерала: разбираем её структурно.
    assert_eq!(
        json_cell(&by_id(2).payload["tags"]),
        serde_json::json!([["a", 1], ["b", 2]])
    );
    assert_eq!(by_id(3).payload["discount"], serde_json::Value::Null);
    assert_eq!(json_cell(&by_id(3).payload["tags"]), serde_json::json!([]));
    // Явный Deleted: техническая ветвь 0 без полей нагрузки.
    assert_eq!(by_id(4).version, 0);
    assert!(by_id(4).payload.get("amount").is_none());
    // Все строки одной попытки изолированы общим идентификатором.
    let attempts: std::collections::BTreeSet<&str> =
        rows.iter().map(|r| r.attempt_id.as_str()).collect();
    assert_eq!(
        attempts.len(),
        1,
        "строки попали в разные попытки: {attempts:?}"
    );

    // Повторный запуск: новых состояний нет, поставки нет.
    let before = ch.hits().len();
    case.run("raw.ORDERS")
        .code(0)
        .has("new=0")
        .has("без поставки");
    assert_eq!(
        ch.hits().len(),
        before,
        "пустая поставка писала в ClickHouse"
    );
}

/// Поток: `bytes = 1` закрывает блок на каждой `api:emit`, поэтому строки
/// первой страницы должны уйти в ClickHouse ещё до следующего запроса GET.
/// Ошибка этого запроса погашена `pcall`, но дальнейшие обращения к HTTP
/// заблокированы, а прогресс не движется.
///
/// Один сервер обслуживает и API, и ClickHouse: по общему журналу виден
/// точный порядок обращений.
#[test]
fn rows_reach_clickhouse_before_the_next_request() {
    let srv = mock(|req| match req.route() {
        "/ch" => (200, String::new()),
        "/api/orders" => {
            let n: usize = req.param("page").unwrap_or_default().parse().unwrap_or(0);
            if n == 1 {
                (200, page(1))
            } else {
                (500, r#"{"error":"gone"}"#.to_string())
            }
        }
        _ => (404, "{}".to_string()),
    });
    let lua = r#"
        return {
            ["raw.ORDERS"] = sync.connector("shop", function(api)
                for _, row in ipairs(api:get("/orders", { page = 1 })) do
                    api:emit(row)
                end
                -- Ошибку второй страницы читатель гасит сам.
                local ok = pcall(function() api:get("/orders", { page = 2 }) end)
                if ok then error("вторая страница должна была отказать") end
                -- После отказа HTTP закрыт: третий запрос не уходит на сервер.
                pcall(function() api:get("/orders", { page = 3 }) end)
            end)
                :full()
                :to(sync.clickhouse("ch", "staging.blocks"))
                :batch { read = 1000, bytes = 1 },
        }
    "#;
    let case = Case::new(
        lua,
        &contracts(&["raw.ORDERS"]),
        &[
            ("TYPEQL_SYNC_SHOP", &srv.url("/api")),
            ("TYPEQL_SYNC_CH", &srv.url("/ch")),
        ],
    );

    case.run("raw.ORDERS").code(1).lacks("принято");

    assert_eq!(
        srv.routes(),
        vec!["/api/orders", "/ch", "/ch", "/api/orders"],
        "обе строки страницы должны уйти в ClickHouse до следующего GET, \
         а после отказа HTTP должен быть закрыт"
    );
    let rows = staging(
        &srv.hits()
            .iter()
            .filter(|r| r.route() == "/ch")
            .cloned()
            .collect::<Vec<_>>(),
    );
    let mut ids: Vec<i64> = rows.iter().map(|r| num(&r.id)).collect();
    ids.sort();
    assert_eq!(ids, vec![1, 2], "в ClickHouse ушли не те строки");

    // Приёма не было: принятых поставок нет, повтор читает те же состояния как новые.
    let accepted = case.run_with("raw.ORDERS", &["--accepted"]);
    accepted.code(0);
    assert!(
        accepted.out.trim().is_empty(),
        "появилась принятая поставка:\n{}",
        accepted.out
    );
}

// ---------------------------------------------------------------------------
// Малые регрессии: ошибка читателя не превращается в тихий приём
// ---------------------------------------------------------------------------

/// Проверка только принятых поставок: их нет.
fn no_accepted(case: &Case) {
    let accepted = case.run_with("raw.ORDERS", &["--accepted"]);
    accepted.code(0);
    assert!(
        accepted.out.trim().is_empty(),
        "появилась принятая поставка:\n{}",
        accepted.out
    );
}

/// Неверный аргумент `api:get` погашен `pcall` уже после годной строки.
/// Это всё равно отказ входа: приёма нет, в сеть никто не ходил.
#[test]
fn swallowed_bad_get_still_fails_the_entry() {
    let srv = mock(|_| (200, "[]".to_string()));
    let lua = r#"
        return {
            ["raw.ORDERS"] = sync.connector("shop", function(api)
                api:emit { id = 1, revision = 1, amount = "10" }
                pcall(function() api:get({}) end)
            end):full(),
        }
    "#;
    let case = Case::new(
        lua,
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &srv.url(""))],
    );
    case.run("raw.ORDERS").code(1).lacks("принято");
    no_accepted(&case);
    assert!(
        srv.hits().is_empty(),
        "неразборчивый путь ушёл в сеть: {:?}",
        srv.routes()
    );
}

/// Повтор уже отобранной пары пропускается до разбора нагрузки: ни функция,
/// ни разреженная таблица в полях не должны даже разбираться.
#[test]
fn repeat_with_unconvertible_payload_is_skipped() {
    let srv = mock(|_| (200, "[]".to_string()));
    let lua = r#"
        return {
            ["raw.ORDERS"] = sync.connector("shop", function(api)
                api:emit { id = 1, revision = 1, amount = "10" }
                api:emit { id = 1, revision = 1, bad = function() end }
                api:emit { id = 1, revision = 1, bad = { [2] = 42 } }
            end):full(),
        }
    "#;
    let case = Case::new(
        lua,
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &srv.url(""))],
    );
    case.run("raw.ORDERS")
        .code(0)
        .has("read=3 repeated=2 new=1 rejected=0")
        .has("принято");
}

/// Таблица из ответа API, дополненная строковым ключом, перестаёт быть
/// массивом. Молчаливо потерять `note` нельзя — это ошибка входа.
#[test]
fn array_with_extra_key_is_an_error_not_a_lost_field() {
    let srv = mock(|req| match req.route() {
        "/empty" => (200, "[]".to_string()),
        _ => (404, "{}".to_string()),
    });
    let lua = r#"
        return {
            ["raw.ORDERS"] = sync.connector("shop", function(api)
                local a = api:get("/empty")
                a.note = "x"
                api:emit { id = 1, revision = 1, amount = "10",
                           discount = api.null, tags = a }
            end):full(),
        }
    "#;
    let case = Case::new(
        lua,
        &contracts(&["raw.ORDERS"]),
        &[("TYPEQL_SYNC_SHOP", &srv.url(""))],
    );
    case.run("raw.ORDERS").code(1).lacks("принято");
    no_accepted(&case);
}

// ---------------------------------------------------------------------------

/// Одна строка staging ClickHouse.
struct Staged {
    id: serde_json::Value,
    revision: serde_json::Value,
    version: i64,
    attempt_id: String,
    payload: serde_json::Value,
}

/// Тела запросов к ClickHouse в формате JSONEachRow: строка на запись.
/// Колонки `id`, `revision` и `row_json` содержат литералы JSON — разбираем их.
fn staging(requests: &[Req]) -> Vec<Staged> {
    let mut out = Vec::new();
    for r in requests {
        for line in r.body.lines().filter(|l| !l.trim().is_empty()) {
            let v: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("строка JSONEachRow неразборчива: {e}\n{line}"));
            let lit = |name: &str| -> serde_json::Value {
                let text = v[name]
                    .as_str()
                    .unwrap_or_else(|| panic!("колонка {name} не текст: {v}"));
                serde_json::from_str(text)
                    .unwrap_or_else(|e| panic!("колонка {name}: литерал `{text}`: {e}"))
            };
            out.push(Staged {
                id: lit("id"),
                revision: lit("revision"),
                version: v["version"].as_i64().expect("version"),
                attempt_id: v["attempt_id"].as_str().expect("attempt_id").to_string(),
                payload: lit("row_json"),
            });
        }
    }
    out
}

/// Значение колонки типа `json`: литерал лежит строкой.
fn json_cell(v: &serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::String(s) => {
            serde_json::from_str(s).unwrap_or_else(|e| panic!("колонка json: литерал `{s}`: {e}"))
        }
        other => other.clone(),
    }
}

fn num(v: &serde_json::Value) -> i64 {
    v.as_i64().unwrap_or_else(|| panic!("не целое: {v}"))
}

/// Физические строки всех записанных блоков состояния (`v<ветвь>-s…-b…json`).
fn written_rows(root: &Path) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(p) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&p) else {
            continue;
        };
        for e in entries.flatten() {
            let path = e.path();
            let name = e.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                stack.push(path);
            } else if name.starts_with('v') && name.contains("-b") && name.ends_with(".json") {
                let text = std::fs::read_to_string(&path).expect("блок черновика");
                let block: serde_json::Value =
                    serde_json::from_str(&text).expect("блок — это JSON");
                out.extend(block["rows"].as_array().expect("rows").clone());
            }
        }
    }
    out
}

/// `Id` и `Revision` сериализуются тегом варианта: целое лежит внутри.
fn lit_i64(v: &serde_json::Value) -> Option<i64> {
    match v {
        serde_json::Value::Number(n) => n.as_i64(),
        serde_json::Value::Object(m) => m.values().find_map(|x| x.as_i64()),
        _ => None,
    }
}

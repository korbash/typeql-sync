//! Синтетические проверки записи черновика в staging-таблицу.
//! Сервер поднимается локально в тесте; переменные окружения процесса
//! тестов не изменяются — объекты назначения создаются явным конструктором.

use serde_json::{Value, json};
#[cfg(feature = "http")]
use std::io::{BufRead, BufReader, Read, Write};
#[cfg(feature = "http")]
use std::net::{SocketAddr, TcpListener};
#[cfg(feature = "http")]
use std::sync::{Arc, Mutex};
use typeql_sync::destination;
#[cfg(feature = "http")]
use typeql_sync::destination::Destination;
use typeql_sync::model::*;

// ---------------------------------------------------------------------------
// Локальный HTTP-mock
// ---------------------------------------------------------------------------

#[cfg(feature = "http")]
#[derive(Clone, Debug)]
struct Req {
    line: String,
    headers: Vec<(String, String)>,
    body: String,
}

#[cfg(feature = "http")]
#[derive(Clone)]
struct Reply {
    code: u16,
    headers: Vec<(&'static str, &'static str)>,
    body: String,
    /// Объявленная длина больше настоящей + обрыв соединения.
    truncate: bool,
}

#[cfg(feature = "http")]
fn reply(code: u16, body: &str) -> Reply {
    Reply {
        code,
        headers: vec![],
        body: body.to_string(),
        truncate: false,
    }
}

#[cfg(feature = "http")]
struct Mock {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Req>>>,
}

/// Отвечает по списку; последний ответ повторяется.
#[cfg(feature = "http")]
fn mock(replies: Vec<Reply>) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        let mut n = 0usize;
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            if r.read_line(&mut line).is_err() || line.is_empty() {
                continue;
            }
            let mut headers = Vec::new();
            let mut len = 0usize;
            loop {
                let mut h = String::new();
                if r.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty() {
                    break;
                }
                let (k, v) = h.split_once(':').unwrap_or((h.trim(), ""));
                if k.eq_ignore_ascii_case("content-length") {
                    len = v.trim().parse().unwrap_or(0);
                }
                headers.push((k.trim().to_lowercase(), v.trim().to_string()));
            }
            let mut body = vec![0u8; len];
            if len > 0 {
                r.read_exact(&mut body).unwrap();
            }
            log.lock().unwrap().push(Req {
                line: line.trim().to_string(),
                headers,
                body: String::from_utf8_lossy(&body).to_string(),
            });
            let rep = replies[n.min(replies.len() - 1)].clone();
            n += 1;
            let declared = if rep.truncate {
                rep.body.len() + 64
            } else {
                rep.body.len()
            };
            let mut out = format!(
                "HTTP/1.1 {} X\r\nConnection: close\r\nContent-Length: {declared}\r\n",
                rep.code
            );
            for (k, v) in rep.headers {
                out.push_str(&format!("{k}: {v}\r\n"));
            }
            out.push_str("\r\n");
            out.push_str(&rep.body);
            let _ = s.write_all(out.as_bytes());
            let _ = s.flush();
            // Обрыв: объявлено больше, чем отправлено.
            drop(s);
        }
    });
    Mock { addr, seen }
}

#[cfg(feature = "http")]
impl Mock {
    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
    fn reqs(&self) -> Vec<Req> {
        self.seen.lock().unwrap().clone()
    }
}

// ---------------------------------------------------------------------------
// Синтетические данные
// ---------------------------------------------------------------------------

fn schema() -> BranchSchema {
    BranchSchema {
        version: 2,
        schema_version: 1,
        table: "orders_v2".into(),
        fields: vec![
            Field {
                name: "amount".into(),
                ty: FieldType::Int,
                nullable: false,
                default: None,
                aliases: vec![],
            },
            Field {
                name: "note".into(),
                ty: FieldType::Text,
                nullable: true,
                default: None,
                aliases: vec![],
            },
        ],
        ignore: vec![],
        forbid: vec![],
    }
}

fn block(n: usize) -> PartBlock {
    let s = schema();
    let rows: Vec<PhysicalRow> = (0..n)
        .map(|i| PhysicalRow {
            batch_id: "17".into(),
            id: Id::Int(i as i64 + 1),
            revision: Revision::Int(100 + i as i64),
            values: vec![
                json!(9007199254740993i64),
                // Кавычки и перевод строки проверяют учёт экранирования.
                if i % 2 == 0 {
                    Value::Null
                } else {
                    json!("ёж \"в\" тумане\n")
                },
            ],
        })
        .collect();
    PartBlock {
        version: s.version,
        schema_version: s.schema_version,
        table: s.table.clone(),
        seq: 3,
        rows,
        content_hash: "deadbeef".into(),
    }
}

// ---------------------------------------------------------------------------
// Состав строки staging
// ---------------------------------------------------------------------------

#[test]
fn record_keeps_types_and_nulls() {
    let s = schema();
    let b = block(2);
    let r = destination::record("orders", 4, "att-1", &s, &b, 0).unwrap();
    assert_eq!(r["entry"], json!("orders"));
    assert_eq!(r["generation"], json!(4));
    assert_eq!(r["attempt_id"], json!("att-1"));
    assert_eq!(r["version"], json!(2));
    assert_eq!(r["schema_version"], json!(1));
    assert_eq!(r["part_table"], json!("orders_v2"));
    assert_eq!(r["block_seq"], json!(3));
    assert_eq!(r["row_no"], json!(0));
    assert_eq!(r["_batch_id"], json!("17"));
    // Литералы с типом.
    assert_eq!(r["id"].as_str().unwrap(), "1");
    assert_eq!(r["revision"].as_str().unwrap(), "100");
    let payload: Value = serde_json::from_str(r["row_json"].as_str().unwrap()).unwrap();
    assert_eq!(payload["amount"].to_string(), "9007199254740993");
    assert!(payload.get("note").is_some() && payload["note"].is_null());

    let t = destination::record("orders", 4, "att-1", &s, &b, 1).unwrap();
    assert_eq!(t["row_no"], json!(1));
    let p2: Value = serde_json::from_str(t["row_json"].as_str().unwrap()).unwrap();
    assert!(p2["note"].as_str().unwrap().contains('\n'));
}

#[test]
fn table_names_are_strict() {
    destination::check_table("staging.blocks", 2).unwrap();
    destination::check_table("STAGING.BLOCKS", 3).unwrap();
    for bad in [
        "staging.blocks; DROP TABLE x",
        "a.b.c",
        "",
        "a.",
        "1bad",
        "a b",
        "`x`",
    ] {
        assert!(destination::check_table(bad, 2).is_err(), "{bad}");
    }
    assert!(destination::check_table("a.b.c.d", 3).is_err());
}

#[test]
fn local_target_has_no_destination() {
    assert!(destination::open(&Target::Local).unwrap().is_none());
}

#[cfg(feature = "http")]
#[test]
fn only_https_or_local_http_allowed() {
    for bad in [
        "http://clickhouse.example.com:8123",
        "ftp://localhost",
        "https://host/?query=1",
        "https://user:p@host",
        "не адрес",
    ] {
        assert!(
            destination::ClickHouse::new(bad, None, None, "staging.blocks").is_err(),
            "{bad}"
        );
    }
    destination::ClickHouse::new("https://ch.example.com", None, None, "staging.blocks").unwrap();
    destination::ClickHouse::new("http://127.0.0.1:8123", None, None, "staging.blocks").unwrap();
    assert!(
        destination::Snowflake::new("http://acct.snowflakecomputing.com", "t", None, "S.B")
            .is_err()
    );
}

// ---------------------------------------------------------------------------
// ClickHouse
// ---------------------------------------------------------------------------

#[cfg(feature = "http")]
#[test]
fn clickhouse_posts_jsoneachrow_in_small_chunks() {
    let m = mock(vec![reply(200, "")]);
    // Малый предел заставляет разделить блок на несколько запросов.
    let d = destination::ClickHouse::new(&m.url(), None, None, "staging.blocks")
        .unwrap()
        .with_limit(900);
    d.write("orders", 4, "att-1", &schema(), &block(6)).unwrap();

    let reqs = m.reqs();
    assert!(
        reqs.len() > 1,
        "блок должен делиться: запросов {}",
        reqs.len()
    );
    let mut row_nos = Vec::new();
    for q in &reqs {
        assert!(q.line.starts_with("POST "), "{}", q.line);
        assert!(q.line.contains("wait_end_of_query=1"), "{}", q.line);
        // Профиль с async_insert=1 иначе подтвердил бы вставку до записи.
        assert!(q.line.contains("async_insert=0"), "{}", q.line);
        assert!(q.line.contains("FORMAT+JSONEachRow") || q.line.contains("FORMAT%20JSONEachRow"));
        assert!(q.line.contains("staging.blocks"));
        assert!(q.body.len() <= 900, "кусок {} байт", q.body.len());
        for line in q.body.lines() {
            let v: Value = serde_json::from_str(line).unwrap();
            row_nos.push(v["row_no"].as_u64().unwrap());
        }
    }
    assert_eq!(row_nos, (0..6).collect::<Vec<u64>>(), "row_no сквозной");
}

#[cfg(feature = "http")]
#[test]
fn clickhouse_reports_exception_and_bad_reply() {
    let m = mock(vec![Reply {
        code: 500,
        headers: vec![("X-ClickHouse-Exception-Code", "60")],
        body: "Code: 60. Table staging.blocks doesn't exist".into(),
        truncate: false,
    }]);
    let d = destination::ClickHouse::new(
        &m.url(),
        Some("u".into()),
        Some("p".into()),
        "staging.blocks",
    )
    .unwrap();
    let e = d
        .write("orders", 4, "att-1", &schema(), &block(2))
        .unwrap_err()
        .to_string();
    assert!(e.contains("60"), "{e}");
    assert!(
        !e.contains("doesn't exist"),
        "тело ответа не раскрывается: {e}"
    );
    assert!(
        m.reqs()[0]
            .headers
            .iter()
            .any(|(k, _)| k == "authorization")
    );

    // Успешный код, но непустой ответ — вставка не подтверждена.
    let m2 = mock(vec![reply(200, "1\n")]);
    let d2 = destination::ClickHouse::new(&m2.url(), None, None, "staging.blocks").unwrap();
    assert!(
        d2.write("orders", 4, "att-1", &schema(), &block(1))
            .is_err()
    );
}

#[cfg(feature = "http")]
#[test]
fn clickhouse_rejects_202_and_truncated_reply() {
    // Асинхронный приём не является подтверждением вставки.
    let m = mock(vec![reply(202, "")]);
    let d = destination::ClickHouse::new(&m.url(), None, None, "staging.blocks").unwrap();
    let e = d
        .write("orders", 4, "att-1", &schema(), &block(2))
        .unwrap_err()
        .to_string();
    assert!(e.contains("202"), "{e}");

    // 200 с Content-Length больше настоящего и обрывом соединения.
    let m2 = mock(vec![Reply {
        code: 200,
        headers: vec![],
        body: String::new(),
        truncate: true,
    }]);
    let d2 = destination::ClickHouse::new(&m2.url(), None, None, "staging.blocks").unwrap();
    let e2 = d2
        .write("orders", 4, "att-1", &schema(), &block(2))
        .unwrap_err()
        .to_string();
    assert!(e2.contains("не дочитан"), "{e2}");
}

// ---------------------------------------------------------------------------
// Snowflake
// ---------------------------------------------------------------------------

#[cfg(feature = "http")]
#[test]
fn snowflake_accepts_async_statement() {
    let m = mock(vec![
        reply(202, &json!({"statementHandle": "abc-123"}).to_string()),
        reply(200, &json!({"code": "090001", "data": [["3"]]}).to_string()),
    ]);
    let d = destination::Snowflake::new(&m.url(), "tok", Some("WH".into()), "STAGING.BLOCKS")
        .unwrap()
        .with_limits(destination::SF_MAX_BODY, std::time::Duration::from_secs(5));
    d.write("orders", 4, "att-1", &schema(), &block(3)).unwrap();

    let reqs = m.reqs();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].line.starts_with("POST /api/v2/statements"));
    assert!(reqs[1].line.starts_with("GET /api/v2/statements/abc-123"));
    for q in &reqs {
        assert!(
            q.headers
                .iter()
                .any(|(k, v)| k == "authorization" && v == "Bearer tok")
        );
        let ua = q.headers.iter().find(|(k, _)| k == "user-agent").unwrap();
        assert!(ua.1.starts_with("typeql-sync/"), "{}", ua.1);
    }

    let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
    let sql = body["statement"].as_str().unwrap();
    assert!(sql.contains("FLATTEN(INPUT=>PARSE_JSON(?))"), "{sql}");
    assert!(sql.contains("\"row_json\""));
    assert!(!sql.contains("att-1"), "данные не попадают в текст SQL");
    assert_eq!(body["warehouse"], json!("WH"));
    assert_eq!(body["bindings"]["1"]["type"], json!("TEXT"));
    let rows: Value =
        serde_json::from_str(body["bindings"]["1"]["value"].as_str().unwrap()).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 3);
    assert_eq!(rows[2]["row_no"], json!(2));
    assert_eq!(rows[0]["attempt_id"], json!("att-1"));
}

#[cfg(feature = "http")]
#[test]
fn snowflake_cancels_statement_after_poll_timeout() {
    let m = mock(vec![
        reply(202, r#"{"statementHandle":"slow"}"#),
        reply(202, "{}"),
        reply(200, "{}"),
    ]);
    let d = destination::Snowflake::new(&m.url(), "tok", None, "ST.S")
        .unwrap()
        .with_limits(
            destination::SF_MAX_BODY,
            std::time::Duration::from_millis(150),
        );
    assert!(d.write("orders", 4, "att-1", &schema(), &block(1)).is_err());
    let requests = m.reqs();
    assert!(
        requests
            .last()
            .unwrap()
            .line
            .starts_with("POST /api/v2/statements/slow/cancel ")
    );
}

#[cfg(feature = "http")]
#[test]
fn snowflake_splits_by_escaped_size() {
    let m = mock(vec![reply(200, &json!({"code": "090001"}).to_string())]);
    let d = destination::Snowflake::new(&m.url(), "tok", None, "STAGING.BLOCKS")
        .unwrap()
        .with_limits(3000, std::time::Duration::from_secs(5));
    d.write("orders", 4, "att-1", &schema(), &block(8)).unwrap();

    let reqs = m.reqs();
    assert!(reqs.len() > 1, "запросов {}", reqs.len());
    let mut row_nos = Vec::new();
    for q in &reqs {
        assert!(q.body.len() <= 3000, "тело {} байт", q.body.len());
        let body: Value = serde_json::from_str(&q.body).unwrap();
        assert!(body.get("warehouse").is_none(), "склад необязателен");
        let rows: Value =
            serde_json::from_str(body["bindings"]["1"]["value"].as_str().unwrap()).unwrap();
        for r in rows.as_array().unwrap() {
            row_nos.push(r["row_no"].as_u64().unwrap());
        }
    }
    assert_eq!(row_nos, (0..8).collect::<Vec<u64>>(), "row_no сквозной");
}

#[cfg(feature = "http")]
#[test]
fn snowflake_reports_failure() {
    let m = mock(vec![reply(
        200,
        &json!({"code": "002003", "sqlState":"42S02", "message": "Table does not exist: privateValue"}).to_string(),
    )]);
    let d = destination::Snowflake::new(&m.url(), "tok", None, "STAGING.BLOCKS").unwrap();
    let e = d
        .write("orders", 4, "att-1", &schema(), &block(1))
        .unwrap_err()
        .to_string();
    assert!(e.contains("002003"), "{e}");
    assert!(
        e.contains("SQLSTATE 42S02")
            && !e.contains("privateValue")
            && !e.contains("Table does not exist"),
        "{e}"
    );

    // Число записанных строк не совпало.
    let m2 = mock(vec![reply(
        200,
        &json!({"code": "090001", "data": [["1"]]}).to_string(),
    )]);
    let d2 = destination::Snowflake::new(&m2.url(), "tok", None, "STAGING.BLOCKS").unwrap();
    let e2 = d2
        .write("orders", 4, "att-1", &schema(), &block(2))
        .unwrap_err()
        .to_string();
    assert!(e2.contains("1") && e2.contains("2"), "{e2}");

    // Отказ транспорта: ключ не раскрывается.
    let m3 = mock(vec![reply(401, "unauthorized")]);
    let d3 = destination::Snowflake::new(&m3.url(), "tok", None, "STAGING.BLOCKS").unwrap();
    let e3 = d3
        .write("orders", 4, "att-1", &schema(), &block(1))
        .unwrap_err()
        .to_string();
    assert!(e3.contains("401"), "{e3}");
    assert!(!e3.contains("tok"), "{e3}");
}

#[cfg(feature = "http")]
#[test]
fn snowflake_truncated_reply_is_error() {
    let m = mock(vec![Reply {
        code: 200,
        headers: vec![],
        body: json!({"code": "090001"}).to_string(),
        truncate: true,
    }]);
    let d = destination::Snowflake::new(&m.url(), "tok", None, "STAGING.BLOCKS").unwrap();
    let e = d
        .write("orders", 4, "att-1", &schema(), &block(1))
        .unwrap_err()
        .to_string();
    assert!(e.contains("не дочитан"), "{e}");
}

#[cfg(feature = "http")]
#[test]
fn oversized_row_is_diagnosed() {
    let m = mock(vec![reply(200, "")]);
    let d = destination::ClickHouse::new(&m.url(), None, None, "staging.blocks")
        .unwrap()
        .with_limit(10);
    let e = d
        .write("orders", 4, "att-1", &schema(), &block(1))
        .unwrap_err()
        .to_string();
    assert!(e.contains("предел"), "{e}");
    assert!(m.reqs().is_empty(), "чрезмерная строка не отправляется");

    let m2 = mock(vec![reply(200, &json!({"code": "090001"}).to_string())]);
    let d2 = destination::Snowflake::new(&m2.url(), "tok", None, "STAGING.BLOCKS")
        .unwrap()
        .with_limits(1024, std::time::Duration::from_secs(5));
    let e2 = d2
        .write("orders", 4, "att-1", &schema(), &block(1))
        .unwrap_err()
        .to_string();
    assert!(e2.contains("предел"), "{e2}");
}

/// Обычный опрос не посылает в ClickHouse манифест публикации.
#[cfg(feature = "http")]
#[test]
fn clickhouse_is_staging_only_and_repoll_sends_no_rows() {
    let mock = mock(vec![reply(200, "")]);
    let dir = tempfile::tempdir().unwrap();
    let lua = r#"return { ["raw.T"] = sync.json("rows.jsonl"):incremental()
        :to(sync.clickhouse("round_a_mock","staging.blocks")) }"#;
    let contract = json!({"entries":{"raw.T":{"generation":0,"branches":[schema()]}}});
    std::fs::write(dir.path().join("sync.lua"), lua).unwrap();
    std::fs::write(dir.path().join("sync.contracts.json"), contract.to_string()).unwrap();
    std::fs::write(
        dir.path().join("rows.jsonl"),
        r#"{"id":7,"revision":3,"amount":10,"note":null}"#,
    )
    .unwrap();
    for _ in 0..2 {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_typeql-sync"))
            .current_dir(dir.path())
            .args(["sync.lua", "raw.T", "--state", "state"])
            .env("TYPEQL_SYNC_ROUND_A_MOCK", mock.url())
            .env_remove("TYPEQL_SYNC_ROUND_A_MOCK_USER")
            .env_remove("TYPEQL_SYNC_ROUND_A_MOCK_PASSWORD")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("локальная имитация"));
    }
    let requests = mock.reqs();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].line.contains("staging.blocks"));
    let record: Value = serde_json::from_str(&requests[0].body).unwrap();
    assert_eq!(record["id"], "7");
    assert_eq!(record["revision"], "3");
    assert!(record.get("parts").is_none());
}

#[cfg(feature = "http")]
mod pipeline {
    use super::*;
    use typeql_sync::{CheckpointStore, local::FileCheckpointStore, physical};
    const ENTRY: &str = "raw.T";

    fn sql(data: Value) -> Reply {
        reply(200, &json!({"code":"090001","data":data}).to_string())
    }
    fn count(n: u64) -> Reply {
        sql(json!([[n.to_string()]]))
    }
    fn prefix() -> Reply {
        sql(json!([["0", "0", "0", "0"]]))
    }
    fn contracts() -> Contracts {
        serde_json::from_value(json!({"entries":{ENTRY:{"generation":0,"publication_generation":"operator-X","first_generation":true,"branches":[
            {"version":0,"schema_version":1,"table":"RAW.DELETED","fields":[]},
            {"version":1,"schema_version":1,"table":"RAW.T","fields":[{"name":"amount","type":"int"}]}
        ]}}})).unwrap()
    }
    fn layouts(id: &str, rev: &str, amount: &str) -> Reply {
        let mut layout = json!({"_batch_id":{"type":"NUMBER(38,0)","nullable":false},"id":{"type":id,"nullable":false},"revision":{"type":rev,"nullable":false}});
        let deleted = layout.to_string();
        layout["amount"] = json!({"type":amount,"nullable":false});
        sql(json!([
            ["0", "1", "RAW.DELETED", deleted],
            ["1", "1", "RAW.T", layout.to_string()]
        ]))
    }
    const INT: &str = "NUMBER(38,0)";
    fn registry(n: u64) -> Reply {
        sql(json!([[
            n.to_string(),
            "0",
            u64::from(n != 0).to_string(),
            n.to_string()
        ]]))
    }
    fn idle() -> Reply {
        sql(json!([["0", "0", "0"]]))
    }
    fn checks(rows: u64, live: u64, missing: u64) -> Reply {
        sql(json!([[
            "0",
            "0",
            missing.to_string(),
            rows.to_string(),
            live.to_string()
        ]]))
    }
    fn integrity(max: &str) -> Reply {
        sql(json!([[max, "2", "2"]]))
    }
    fn start() -> Vec<Reply> {
        vec![layouts(INT, INT, INT), prefix(), idle()]
    }
    fn physical_row() -> PhysicalRow {
        PhysicalRow {
            batch_id: "1".into(),
            id: Id::Int(7),
            revision: Revision::Int(1),
            values: vec![json!(5)],
        }
    }
    fn prepare() -> Vec<Reply> {
        let mut responses = start();
        responses.extend([
            reply(202, r#"{"statementHandle":"part-1"}"#),
            count(1), // staging, poll
            count(0), // L
            count(1),
            prefix(),
            sql(json!([["1", "1", "1", "1"]])),
            checks(1, 0, 0),
            count(1),
            count(1),
            sql(json!([["1", "0", "0"]])),
            sql(json!([[
                "1",
                "7",
                "1",
                "1",
                "1",
                serde_json::to_string(&physical_row()).unwrap()
            ]])),
        ]);
        responses
    }
    fn receipt() -> Reply {
        let hash =
            physical::content_hash(&contracts().entries[ENTRY].branches[1], &[physical_row()]);
        reply(200,&json!({"status":"published","source":ENTRY,"generation":"operator-X","batch_id":1,"breaking":false,
            "published_at":"2026-06-01T10:00:00Z","rows":1,"content_hash":format!("{:x}",<sha2::Sha256 as sha2::Digest>::digest(hash.as_bytes()))}).to_string())
    }
    struct Case {
        dir: tempfile::TempDir,
        types: (&'static str, &'static str),
        db: Mock,
        server: Mock,
    }
    impl Case {
        fn new(db: Vec<Reply>, server: Vec<Reply>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("sync.contracts.json"),
                serde_json::to_vec(&contracts()).unwrap(),
            )
            .unwrap();
            std::fs::write(dir.path().join("sync.lua"),r#"return { ["raw.T"]=sync.json("data.jsonl"):full{revision="batch"}:batch{write=1,read=1}:to(sync.snowflake("sf","STAGE.DATA")) }"#).unwrap();
            std::fs::write(dir.path().join("data.jsonl"), "{\"id\":7,\"amount\":5}\n").unwrap();
            Self {
                dir,
                types: ("int", "int"),
                db: mock(db),
                server: mock(server),
            }
        }
        fn run(&self, async_mode: bool, success: bool) -> String {
            self.command(async_mode, success, &[])
        }
        fn command(&self, async_mode: bool, success: bool, args: &[&str]) -> String {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_typeql-sync"))
                .current_dir(self.dir.path())
                .args(args)
                .arg(self.dir.path().join("sync.lua"))
                .args([ENTRY, "--state", "state"])
                .env("TYPEQL_SYNC_SF", self.db.url())
                .env("TYPEQL_SYNC_SF_TOKEN", "mock")
                .env("TYPEQL_SYNC_SF_WAREHOUSE", "TEST")
                .env("TYPEQL_SYNC_SF_DATABASE", "DB")
                .env("TYPEQL_SYNC_SF_SCHEMA", "RAW")
                .env("TYPEQL_SYNC_SF_ROLE", "LOADER")
                .env("TYPEQL_SYNC_SF_TIMEOUT", "90")
                .env("TYPEQL_SYNC_SERVER_URL", self.server.url())
                .env("TYPEQL_SYNC_SF_BATCHES", "REG.BATCHES")
                .env("TYPEQL_SYNC_SF_SCHEMAS", "REG.SCHEMAS")
                .env("TYPEQL_SYNC_SF_ID_TYPE", self.types.0)
                .env("TYPEQL_SYNC_SF_REVISION_TYPE", self.types.1)
                .env("TYPEQL_SYNC_LOADER_TOKEN", "a".repeat(64))
                .env(
                    "TYPEQL_SYNC_SERVER_PORT",
                    self.server.addr.port().to_string(),
                )
                .env(
                    "TYPEQL_SYNC_RESPOND_ASYNC",
                    if async_mode { "1" } else { "0" },
                )
                .output()
                .unwrap();
            let err = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                output.status.success(),
                success,
                "{err}, SQL requests {}",
                self.db.reqs().len()
            );
            format!("{err}{}", String::from_utf8_lossy(&output.stdout))
        }
        fn cp(&self) -> Checkpoint {
            FileCheckpointStore::new(&self.dir.path().join("state"))
                .read(ENTRY, 0)
                .unwrap()
        }
        fn statements(&self) -> Vec<Value> {
            self.db
                .reqs()
                .iter()
                .filter(|r| r.line.starts_with("POST"))
                .map(|r| serde_json::from_str(&r.body).unwrap())
                .collect()
        }
    }
    fn unknown() -> Reply {
        Reply {
            truncate: true,
            ..count(1)
        }
    }
    #[test]
    fn run_sql_202_insert_reconciled_and_http_publish() {
        for async_mode in [false, true] {
            let mut db = prepare();
            db.extend([unknown(), exact(), exact(), count(2)]);
            let mut server = vec![reply(200, "{}")];
            if async_mode {
                let mut accepted = reply(
                    202,
                    r#"{"status":"queued","operation_id":"0123456789abcdef0123456789abcdef"}"#,
                );
                accepted.headers.push((
                    "Location",
                    "/api/v1/operations/0123456789abcdef0123456789abcdef",
                ));
                server.push(accepted);
            }
            server.push(receipt());
            let c = Case::new(db, server);
            c.run(async_mode, true);
            assert_eq!(c.cp().position.unwrap().batch_revision, Some(1));
            let reqs = c.server.reqs();
            assert_eq!(reqs.len(), if async_mode { 3 } else { 2 });
            assert!(reqs[1].line.starts_with("POST /api/v1/batches/publish "));
            assert_eq!(
                reqs[1]
                    .headers
                    .iter()
                    .any(|(k, v)| k == "prefer" && v == "respond-async"),
                async_mode
            );
            let manifest: Value = serde_json::from_str(&reqs[1].body).unwrap();
            assert_eq!(
                manifest,
                json!({"source":ENTRY,"generation":"operator-X","batch_id":1,"breaking":false,"parts":[{"version":1,"schema_version":1,"expected_rows":1}]})
            );
            let queries = c.statements();
            let texts = queries
                .iter()
                .map(|q| q["statement"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                texts
                    .iter()
                    .filter(|q| q.starts_with("INSERT INTO RAW.T "))
                    .count(),
                1
            );
            assert!(texts.iter().any(|q| {
                q.contains("NOT EXISTS (SELECT 1 FROM REG.BATCHES WHERE source=? AND batch_id=1)")
            }));
            assert!(
                texts
                    .iter()
                    .any(|q| q.contains("MINUS SELECT * FROM wanted"))
            );
            assert!(texts.last().unwrap().starts_with("DELETE FROM STAGE.DATA"));
            assert!(
                c.db.reqs()
                    .iter()
                    .any(|q| q.line.starts_with("GET /api/v2/statements/part-1 "))
            );
            for q in &queries {
                let text = q["statement"].as_str().unwrap();
                assert!(!text.contains(ENTRY));
                assert_eq!(
                    text.matches('?').count(),
                    q["bindings"].as_object().unwrap().len()
                );
                assert_eq!(q["warehouse"], "TEST");
                assert_eq!(q["database"], "DB");
                assert_eq!(q["schema"], "RAW");
                assert_eq!(q["role"], "LOADER");
                assert_eq!(q["timeout"], 90);
            }
        }
    }

    #[test]
    fn unknown_mismatched_insert_never_retried_even_after_restart() {
        let mut db = prepare();
        db.extend([unknown(), mismatch(), layouts(INT, INT, INT), mismatch()]);
        let c = Case::new(db, vec![reply(500, "")]);
        for _ in 0..2 {
            assert!(c.run(false, false).contains("повтор INSERT запрещён"));
            assert!(c.cp().position.is_none());
            assert!(matches!(c.cp().pending, Some(Pending::Transfer { .. })));
        }
        assert_eq!(
            c.statements()
                .iter()
                .filter(|r| r["statement"]
                    .as_str()
                    .unwrap()
                    .starts_with("INSERT INTO RAW.T "))
                .count(),
            1
        );
        assert!(c.server.reqs().is_empty());
    }
    #[test]
    fn incomplete_stage_or_wrong_count_never_transfers() {
        for mismatch in [false, true] {
            let mut db = start();
            let published = registry(1);
            db[1] = published.clone();
            db.push(integrity("1"));
            db.push(count(1));
            if mismatch {
                db.extend([
                    count(1),
                    count(1),
                    count(2),
                    published,
                    sql(json!([["1", "1", "1", "1"]])),
                ])
            } else {
                db.push(reply(500, ""))
            }
            db.push(count(1));
            let c = Case::new(db, vec![reply(500, "")]);
            std::fs::write(
                c.dir.path().join("data.jsonl"),
                "{\"id\":7,\"amount\":5}\n{\"id\":8,\"amount\":6}\n",
            )
            .unwrap();
            let j = typeql_sync::config::load(&c.dir.path().join("sync.lua"))
                .unwrap()
                .jobs
                .remove(0);
            let before = Position {
                batches: 1,
                batch_revision: Some(1),
                binding: j.binding(),
                ..Default::default()
            };
            FileCheckpointStore::new(&c.dir.path().join("state"))
                .save(
                    ENTRY,
                    0,
                    &Checkpoint {
                        position: Some(before.clone()),
                        pending: None,
                    },
                )
                .unwrap();
            let error = c.run(false, false);
            assert!(
                error.contains(if mismatch {
                    "неполная запись staging"
                } else {
                    "500"
                }),
                "{error}"
            );
            assert_eq!(c.cp().position, Some(before));
            assert!(c.cp().pending.is_none());
            assert!(c.statements().iter().all(|q| {
                !q["statement"]
                    .as_str()
                    .unwrap()
                    .contains("INSERT INTO RAW.")
            }));
            assert!(c.server.reqs().is_empty());
        }
    }
    #[test]
    fn registry_gap_or_abandoned_draft_stops_read() {
        for gap in [true, false] {
            let mut db = start();
            if gap {
                db[1] = sql(json!([["2", "0", "1", "3"]]))
            } else {
                db[2] = sql(json!([["1", "0", "0"]]))
            }
            let c = Case::new(db, vec![reply(500, "")]);
            assert!(c.run(false, false).contains(if gap {
                "непрерывность"
            } else {
                "исход попытки"
            }));
            assert!(c.server.reqs().is_empty());
            assert!(c.cp().position.is_none());
        }
    }
    #[test]
    fn lost_publish_response_replays_only_identical_manifest() {
        let mut db = prepare();
        db.extend([count(1), exact(), exact(), count(2)]);
        let c = Case::new(
            db,
            vec![
                reply(200, "{}"),
                Reply {
                    truncate: true,
                    ..receipt()
                },
                reply(200, "{}"),
                receipt(),
            ],
        );
        c.run(false, true);
        let requests = c.server.reqs();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[1].body, requests[3].body);
        let pos = c.cp().position.unwrap();
        assert_eq!((pos.batches, pos.batch_revision), (1, Some(1)));
        assert_eq!(
            c.statements()
                .iter()
                .filter(|q| q["statement"]
                    .as_str()
                    .unwrap()
                    .starts_with("INSERT INTO RAW.T "))
                .count(),
            1
        );
    }

    #[test]
    fn incremental_checks_candidates_including_equal_bound_and_other_by() {
        for by in [false, true] {
            let mut db = start();
            db[1] = registry(1);
            db.extend([
                integrity("10"),
                count(2),
                sql(json!([["2", "2", "1", "2"]])),
                count(2),
                sql(json!([
                    ["1", "7", "10", "1", null],
                    ["2", "8", "10", "1", null]
                ])),
                count(2),
                registry(1),
                sql(json!([["2", "2", "1", "2"]])),
                count(0),
                count(0),
                idle(),
                count(2),
            ]);
            let c = Case::new(db, vec![reply(500, "")]);
            let path = c.dir.path().join("sync.lua");
            let mode = if by { "by='id'" } else { "" };
            std::fs::write(&path,format!(r#"return {{ ["raw.T"]=sync.json("data.jsonl"):incremental{{{mode}}}:batch{{read=2,write=2}}:to(sync.snowflake("sf","STAGE.DATA")) }}"#)).unwrap();
            std::fs::write(c.dir.path().join("data.jsonl"),"{\"id\":7,\"revision\":10,\"amount\":5}\n{\"id\":8,\"revision\":10,\"amount\":6}\n").unwrap();
            let j = typeql_sync::config::load(&path).unwrap().jobs.remove(0);
            let mut p = Position {
                batches: 1,
                binding: j.binding(),
                b: Some(Revision::Int(if by { 7 } else { 10 })),
                h: Some(Revision::Int(if by { 8 } else { 10 })),
                ..Default::default()
            };
            if by {
                p.cursor.by = Some("id".into())
            }
            FileCheckpointStore::new(&c.dir.path().join("state"))
                .save(
                    ENTRY,
                    0,
                    &Checkpoint {
                        position: Some(p.clone()),
                        pending: None,
                    },
                )
                .unwrap();
            c.run(false, true);
            assert_eq!(c.cp().position, Some(p));
            assert!(c.server.reqs().is_empty());
            let sql = c.statements();
            let q = sql
                .iter()
                .find(|q| {
                    q["statement"]
                        .as_str()
                        .unwrap()
                        .contains("LEFT JOIN hist h ON c.k=h.k")
                })
                .unwrap();
            let integrity = sql
                .iter()
                .find(|q| q["statement"].as_str().unwrap().contains("MAX(r),COUNT(*)"))
                .unwrap();
            for statement in [q, integrity] {
                let text = statement["statement"].as_str().unwrap();
                assert_eq!(text.contains("h.r>="), !by);
                assert_eq!(text.contains("h.r<="), !by);
            }
            assert!(
                q["statement"]
                    .as_str()
                    .unwrap()
                    .contains("CASE WHEN seen=0 THEN p END")
            );
            assert_eq!(
                integrity["bindings"].as_object().unwrap().len(),
                if by { 2 } else { 4 }
            );
            assert_eq!(
                q["bindings"].as_object().unwrap().len(),
                if by { 6 } else { 8 }
            );
            assert_eq!(
                sql.iter()
                    .filter(|q| q["statement"]
                        .as_str()
                        .unwrap()
                        .contains("LEFT JOIN hist h ON c.k=h.k"))
                    .count(),
                1
            );
        }
    }

    fn queued() -> Reply {
        let mut accepted = reply(
            202,
            r#"{"status":"queued","operation_id":"0123456789abcdef0123456789abcdef"}"#,
        );
        accepted.headers.push((
            "Location",
            "/api/v1/operations/0123456789abcdef0123456789abcdef",
        ));
        accepted
    }

    #[test]
    fn lost_operation_reposts_with_original_prefer_after_restart() {
        let mut db = prepare();
        db.extend([count(1), exact(), exact(), count(2)]);
        let c = Case::new(
            db,
            vec![
                reply(200, "{}"),
                queued(),
                reply(403, ""),
                reply(404, ""),
                reply(200, "{}"),
                receipt(),
            ],
        );
        c.run(true, false);
        let Some(Pending::Frozen(f)) = c.cp().pending else {
            panic!()
        };
        assert!(f.respond_async && f.operation_id.is_some() && f.refusal.is_none());
        std::fs::remove_file(c.dir.path().join("data.jsonl")).unwrap();
        c.run(false, true);
        let calls = c.server.reqs();
        assert_eq!(calls[1].body, calls[5].body);
        for i in [1, 5] {
            assert!(
                calls[i]
                    .headers
                    .iter()
                    .any(|(k, v)| k == "prefer" && v == "respond-async")
            );
        }
        let receipt = c.cp().position.unwrap().receipt.unwrap();
        assert_eq!(receipt.generation, "operator-X");
        assert_eq!(receipt.published_at, "2026-06-01T10:00:00Z");
    }

    // Сохранённая операция номера 2. Сервер уже получил POST,
    // а у загрузчика прежняя позиция и подтверждённый operation_id.
    fn save_checking(c: &Case, coverage: Coverage) -> Position {
        let path = c.dir.path().join("sync.lua");
        std::fs::write(&path,r#"return { ["raw.T"]=sync.json("data.jsonl"):incremental():to(sync.snowflake("sf","STAGE.DATA")) }"#).unwrap();
        let j = typeql_sync::config::load(&path).unwrap().jobs.remove(0);
        let old = Position {
            batches: 1,
            h: Some(Revision::Int(10)),
            b: Some(Revision::Int(10)),
            binding: j.binding(),
            publication_generation: Some("operator-X".into()),
            ..Default::default()
        };
        let mut row = physical_row();
        row.revision = Revision::Int(20);
        row.batch_id = "2".into();
        let f = &contracts().entries[ENTRY].branches[1];
        let part = physical::part_summary(f, &[physical::block(f, 0, vec![row])]).unwrap();
        let frozen = Frozen {
            request: PublishRequest::new(ENTRY, "operator-X", 2, "attempt".into(), vec![part])
                .unwrap(),
            coverage,
            respond_async: true,
            refusal: None,
            operation_id: Some("0123456789abcdef0123456789abcdef".into()),
            proposed: Position {
                batches: 2,
                h: Some(Revision::Int(20)),
                b: Some(Revision::Int(20)),
                ..old.clone()
            },
        };
        FileCheckpointStore::new(&c.dir.path().join("state"))
            .save(
                ENTRY,
                0,
                &Checkpoint {
                    position: Some(old.clone()),
                    pending: Some(Pending::Frozen(Box::new(frozen))),
                },
            )
            .unwrap();
        old
    }

    #[test]
    fn poll_rejection_requires_reported_pair_and_sql_evidence() {
        for (found, all) in [(true, true), (true, false), (false, false)] {
            let db = vec![
                sql(if found {
                    json!([["7", "20"]])
                } else {
                    json!([])
                }),
                count(2),
            ];
            let body = json!({"status":"rejected","source":ENTRY,"generation":"operator-X","batch_id":2,
                "violations":[{"version":1,"id":7,"revision":20,"column":"amount","error":"Unexpected NULL"}]});
            let c = Case::new(db, vec![reply(422, &body.to_string())]);
            let old = save_checking(
                &c,
                if all {
                    Coverage::AllPairs
                } else {
                    Coverage::Between {
                        lower: Some(Revision::Int(10)),
                        upper: Revision::Int(10),
                    }
                },
            );
            let error = c.run(true, false);
            let Some(Pending::Frozen(f)) = c.cp().pending else {
                panic!()
            };
            assert_eq!(c.cp().position, Some(old));
            if found {
                assert!(
                    matches!(f.refusal, Some(Refusal::ConfirmedDuplicates(_))),
                    "{error}"
                );
                assert!(
                    error.contains(if all {
                        "повтор в проверенной области"
                    } else {
                        "нарушена гарантия конфигурации"
                    }),
                    "{error}"
                );
            } else {
                assert!(matches!(f.refusal, Some(Refusal::Rejected(_))), "{error}");
                assert!(!error.contains("нарушена гарантия"));
            }
            let queries = c.statements();
            let reported = queries
                .iter()
                .find(|q| q["statement"].as_str().unwrap().contains("JOIN reported"))
                .unwrap();
            assert_eq!(reported["bindings"]["5"]["value"], r#"[["7","20"]]"#);
            assert_eq!(c.server.reqs().len(), 1);
        }
    }

    #[test]
    fn missing_publication_generation_stops_before_sql() {
        let c = Case::new(vec![reply(500, "")], vec![reply(500, "")]);
        let mut config = contracts();
        config
            .entries
            .get_mut(ENTRY)
            .unwrap()
            .publication_generation = None;
        std::fs::write(
            c.dir.path().join("sync.contracts.json"),
            serde_json::to_vec(&config).unwrap(),
        )
        .unwrap();
        assert!(c.run(false, false).contains("publication_generation"));
        assert!(c.db.reqs().is_empty() && c.server.reqs().is_empty());
    }

    #[test]
    fn discard_checks_registry_and_all_layouts_without_mutating_input() {
        for published in [true, false] {
            let db = vec![
                layouts(INT, INT, INT),
                sql(if published {
                    json!([["2", "0", "1", "2"]])
                } else {
                    json!([["1", "0", "1", "1"]])
                }),
                sql(json!([["1", "0", "0"]])),
            ];
            let c = Case::new(db, vec![reply(500, "")]);
            save_checking(&c, Coverage::AllPairs);
            let discard = || {
                c.command(
                    false,
                    false,
                    &["recover", "discard", "--confirm-cleared", "2"],
                )
            };
            assert!(discard().contains("нет окончательного отказа"));
            assert!(c.statements().is_empty());
            let mut cp = c.cp();
            let Some(Pending::Frozen(f)) = &mut cp.pending else {
                panic!()
            };
            f.refusal = Some(Refusal::Conflict("conflict".into()));
            FileCheckpointStore::new(&c.dir.path().join("state"))
                .save(ENTRY, 0, &cp)
                .unwrap();
            let error = discard();
            assert!(
                error.contains(if published {
                    "номер опубликован"
                } else {
                    "строки черновика"
                }),
                "{error}"
            );
            let queries = c.statements();
            assert!(
                queries
                    .iter()
                    .all(|q| q["statement"].as_str().unwrap().starts_with("SELECT")
                        || q["statement"].as_str().unwrap().starts_with("WITH own"))
            );
            if !published {
                let check = queries.last().unwrap()["statement"].as_str().unwrap();
                assert!(check.contains("RAW.DELETED") && check.contains("RAW.T"));
            }
            assert!(c.cp().pending.is_some());
            assert!(c.server.reqs().is_empty());
        }
    }

    fn exact() -> Reply {
        sql(json!([["1", "1", "0", "0", "0"]]))
    }
    fn mismatch() -> Reply {
        sql(json!([["1", "1", "1", "1", "0"]]))
    }
    fn absent() -> Reply {
        sql(json!([["1", "0", "1", "0", "0"]]))
    }
    fn ready() -> Reply {
        reply(200, "{}")
    }
    fn inserted(c: &Case) -> Vec<Req> {
        c.db.reqs()
            .into_iter()
            .filter(|r| r.body.contains("INSERT INTO RAW."))
            .collect()
    }
    fn save(c: &Case, cp: &Checkpoint) {
        FileCheckpointStore::new(&c.dir.path().join("state"))
            .save(ENTRY, 0, cp)
            .unwrap()
    }
    fn pos(c: &Case) {
        let j = typeql_sync::config::load(&c.dir.path().join("sync.lua"))
            .unwrap()
            .jobs
            .remove(0);
        save(
            c,
            &Checkpoint {
                position: Some(Position {
                    binding: j.binding(),
                    batches: 1,
                    batch_revision: Some(1),
                    ..Default::default()
                }),
                pending: None,
            },
        );
    }
    fn receipt_for(n: i64, rows: &[(usize, PhysicalRow)]) -> Reply {
        let c = contracts();
        let hashes = rows
            .iter()
            .map(|(i, row)| {
                physical::content_hash(&c.entries[ENTRY].branches[*i], std::slice::from_ref(row))
            })
            .collect::<String>();
        reply(200,&json!({"status":"published","source":ENTRY,"generation":"operator-X","batch_id":n,"breaking":false,
          "published_at":"2026-06-01T10:00:00Z","rows":rows.len(),"content_hash":format!("{:x}",<sha2::Sha256 as sha2::Digest>::digest(hashes.as_bytes())),"extra":"ok"}).to_string())
    }
    #[test]
    fn transfer_unauthorized_or_unknown_empty_resumes_same_request() {
        for denied in [true, false] {
            let mut db = prepare();
            if denied {
                db.push(reply(
                    401,
                    r#"{"code":"390303","message":"access denied mock"}"#,
                ))
            } else {
                db.extend([unknown(), absent(), layouts(INT, INT, INT), absent()])
            }
            db.extend([
                layouts(INT, INT, INT),
                absent(),
                count(1),
                exact(),
                exact(),
                count(3),
            ]);
            let c = Case::new(db, vec![ready(), receipt()]);
            let err = c.run(false, false);
            if denied {
                assert!(
                    err.contains("390303")
                        && !err.contains("access denied")
                        && !err.contains("mock"),
                    "{err}"
                )
            }
            let mut cp = c.cp();
            let Some(Pending::Transfer {
                part: 0,
                intent: Some(ref mut intent),
                ..
            }) = cp.pending
            else {
                panic!()
            };
            assert_eq!(intent.timeout_secs, 90);
            assert_eq!(intent.not_executed, denied);
            if !denied {
                assert!(
                    intent
                        .check_retry(intent.recorded_at + chrono::Duration::seconds(119))
                        .is_err()
                );
                assert!(
                    intent
                        .check_retry(intent.recorded_at + chrono::Duration::seconds(120))
                        .is_ok()
                );
                let err = c.run(false, false);
                assert!(err.contains("не раньше"), "{err}");
                assert_eq!(inserted(&c).len(), 1);
                let Some(Pending::Transfer {
                    intent: Some(old), ..
                }) = c.cp().pending
                else {
                    panic!()
                };
                assert_eq!(old.recorded_at, intent.recorded_at);
                intent.recorded_at -= chrono::Duration::seconds(121);
                save(&c, &cp);
            }
            assert!(c.server.reqs().is_empty());
            std::fs::remove_file(c.dir.path().join("data.jsonl")).unwrap();
            c.run(false, true);
            let calls = inserted(&c);
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].body, calls[1].body);
            assert!(calls[0].line.contains("?requestId="));
            assert_eq!(
                calls[0].line.replace(" HTTP", "&retry=true HTTP"),
                calls[1].line
            );
            assert!(calls[1].body.contains("NOT EXISTS (SELECT 1 FROM RAW.T"));
            assert_eq!(c.cp().position.unwrap().batches, 1);
        }
    }

    #[test]
    fn crash_after_transfer_checkpoint_before_send() {
        let mut row = physical_row();
        row.revision = Revision::Int(20);
        row.batch_id = "2".into();
        let c = Case::new(
            vec![
                layouts(INT, INT, INT),
                absent(),
                count(1),
                exact(),
                exact(),
                count(2),
            ],
            vec![ready(), receipt_for(2, &[(1, row)])],
        );
        save_checking(&c, Coverage::AllPairs);
        let mut cp = c.cp();
        let Some(Pending::Frozen(mut frozen)) = cp.pending.take() else {
            panic!()
        };
        frozen.operation_id = None;
        cp.pending = Some(Pending::Transfer {
            frozen,
            part: 0,
            intent: Some(TransferIntent {
                recorded_at: chrono::Utc::now() - chrono::Duration::seconds(121),
                timeout_secs: 90,
                not_executed: false,
            }),
        });
        save(&c, &cp);
        c.run(false, true);
        assert_eq!(inserted(&c).len(), 1);
        assert_eq!(c.cp().position.unwrap().batches, 2);
    }
    #[test]
    fn deleted_and_live_resume_second_part_only() {
        let mut db = start();
        db[1] = registry(1);
        let deleted = PhysicalRow {
            batch_id: "2".into(),
            id: Id::Int(3),
            revision: Revision::Int(2),
            values: vec![],
        };
        let row = PhysicalRow {
            batch_id: "2".into(),
            revision: Revision::Int(2),
            ..physical_row()
        };
        db.extend([
            integrity("1"),
            count(1),
            count(1),
            count(2),
            registry(1),
            sql(json!([["1", "1", "1", "1"]])),
            checks(1, 2, 1),
            count(2),
            count(2),
            sql(json!([["2", "0", "0"]])),
            sql(json!([["1", "3", "2", "0", "1", null]])),
            sql(json!([[
                "2",
                "7",
                "2",
                "1",
                "1",
                serde_json::to_string(&row).unwrap()
            ]])),
            count(1),
            exact(),
            reply(401, ""),
            layouts(INT, INT, INT),
            exact(),
            absent(),
            count(1),
            exact(),
            exact(),
            exact(),
            count(4),
        ]);
        let c = Case::new(db, vec![ready(), receipt_for(2, &[(0, deleted), (1, row)])]);
        std::fs::write(c.dir.path().join("sync.lua"),r#"return { ["raw.T"]=sync.json("data.jsonl"):full{revision="batch",max_missing_percent=50}:batch{write=1,read=1}:to(sync.snowflake("sf","STAGE.DATA")) }"#).unwrap();
        pos(&c);
        c.run(false, false);
        assert!(matches!(
            c.cp().pending,
            Some(Pending::Transfer { part: 1, .. })
        ));
        assert!(c.server.reqs().is_empty());
        c.run(false, true);
        let calls = inserted(&c);
        assert_eq!(calls.len(), 3);
        assert!(calls[0].body.contains("RAW.DELETED"));
        assert_eq!(calls[1].body, calls[2].body);
        assert!(calls[2].body.contains("RAW.T"));
        let requests = c.server.reqs();
        assert_eq!(requests.len(), 2);
        let manifest: Value = serde_json::from_str(&requests[1].body).unwrap();
        assert_eq!(manifest["parts"].as_array().unwrap().len(), 2);
        assert_eq!(c.cp().position.unwrap().batch_revision, Some(2));
    }

    #[test]
    fn recover_discard_unpublished_transfer_and_retry_conflict() {
        for discard in [false, true] {
            let mut db = prepare();
            let mut server = vec![];
            if discard {
                db.extend([
                    reply(401, ""),
                    layouts(INT, INT, INT),
                    prefix(),
                    idle(),
                    count(2),
                ]);
                db.extend(prepare());
            } else {
                server.extend([ready(), reply(409, "")])
            }
            db.extend([count(1), exact(), exact()]);
            if !discard {
                db.extend([layouts(INT, INT, INT), exact()])
            }
            db.push(count(3));
            server.extend([ready(), receipt()]);
            let c = Case::new(db, server);
            c.run(false, false);
            assert!(c.cp().position.is_none());
            if discard {
                c.command(
                    false,
                    true,
                    &["recover", "discard", "--confirm-cleared", "1"],
                );
                assert_eq!(inserted(&c).len(), 2);
            } else {
                c.command(false, true, &["recover", "retry"]);
                assert_eq!(inserted(&c).len(), 1);
                let reqs = c.server.reqs();
                assert_eq!(reqs[1].body, reqs[3].body);
            }
            assert_eq!(c.cp().position.unwrap().batches, 1);
        }
    }

    #[test]
    fn retry_retains_evidence_and_checked_duplicate_wins() {
        let duplicates = sql(json!([["7", "20"], ["8", "10"]]));
        let reject=reply(422,&json!({"status":"rejected","source":ENTRY,"generation":"operator-X","batch_id":2,
                "violations":[{"id":7,"revision":20,"error":"duplicate"},{"id":8,"revision":10,"error":"duplicate"}]}).to_string());
        let c = Case::new(
            vec![
                duplicates.clone(),
                layouts(INT, INT, INT),
                exact(),
                duplicates,
            ],
            vec![reject.clone(), ready(), reject],
        );
        let old = save_checking(
            &c,
            Coverage::Between {
                lower: Some(Revision::Int(10)),
                upper: Revision::Int(10),
            },
        );
        for args in [&[][..], &["recover", "retry"]] {
            let err = c.command(true, false, args);
            assert!(err.contains("повтор в проверенной области"), "{err}");
            assert_eq!(c.cp().position.as_ref(), Some(&old));
            let Some(Pending::Frozen(f)) = c.cp().pending else {
                panic!()
            };
            assert!(matches!(f.refusal,Some(Refusal::ConfirmedDuplicates(ref p)) if p.len()==2));
        }
        let qs = c.statements();
        assert_eq!(qs.len(), 4);
        for q in [&qs[0], &qs[3]] {
            let t = q["statement"].as_str().unwrap();
            assert!(
                t.contains("TO_JSON(PARSE_JSON(value[0]")
                    && t.contains("JOIN reported")
                    && !t.contains("LIMIT 1")
            );
        }
    }

    #[test]
    fn malformed_or_foreign_422_cannot_authorize_discard() {
        for body in ["{".into(),json!({"source":"other","generation":"operator-X","batch_id":2,"status":"rejected","violations":[{"error":"x"}]}).to_string(),
           json!({"source":ENTRY,"generation":"operator-X","batch_id":3,"status":"rejected","violations":[{"error":"x"}]}).to_string(),
           json!({"source":ENTRY,"generation":"wrong","batch_id":2,"status":"rejected","violations":[42]}).to_string()]{
            let c=Case::new(vec![reply(500,"")],vec![reply(422,&body)]);
            save_checking(&c,Coverage::AllPairs);
            let err=c.run(true,false);
            assert!(err.contains("неизвестен"),"{err}");
            let Some(Pending::Frozen(f))=c.cp().pending else{panic!()};
            assert!(f.operation_id.is_some() && f.refusal.is_none());
            assert!(c.command(false,false,&["recover","discard","--confirm-cleared","2"]).contains("нет окончательного отказа"));
            assert!(c.db.reqs().is_empty());
        }
    }

    fn one() -> Reply {
        sql(json!([["1", "1", "1", "1"]]))
    }
    fn ready_full(c: &Case, text: &str) {
        std::fs::write(c.dir.path().join("sync.lua"),r#"return { ["raw.T"]=sync.json("data.jsonl"):full():batch{read=1,write=1}:to(sync.snowflake("sf","STAGE.DATA")) }"#).unwrap();
        std::fs::write(c.dir.path().join("data.jsonl"), text).unwrap();
    }
    fn candidate(line: &str, k: &str, r: &str, seen: &str) -> Reply {
        let rec = Record::from_bytes(line.as_bytes()).unwrap();
        sql(json!([[
            "1",
            k,
            r,
            seen,
            serde_json::to_string(&rec).unwrap()
        ]]))
    }
    #[test]
    fn full_sql_conflict_late_and_missing_stop_before_transfer() {
        for (counters, why) in [
            (["1", "0", "0"], "разные состояния"),
            (["0", "1", "0"], "поздняя ревизия"),
            (["0", "0", "1"], "исчез живой ключ"),
        ] {
            let mut db = start();
            db[1] = registry(1);
            let line = r#"{"id":7,"revision":10,"amount":5}"#;
            db.extend([
                integrity("20"),
                count(1),
                one(),
                count(2),
                count(1),
                candidate(line, "7", "10", "1"),
                count(1),
                registry(1),
                one(),
                sql(json!([[counters[0], counters[1], counters[2], "1", "2"]])),
                count(4),
            ]);
            let c = Case::new(db, vec![reply(500, "")]);
            ready_full(&c, line);
            let err = c.run(false, false);
            assert!(err.contains(why), "{err}");
            assert!(c.server.reqs().is_empty() && inserted(&c).is_empty());
            assert!(c.cp().pending.is_none() && c.cp().position.is_none());
            let qs = c.statements();
            assert_eq!(
                qs.iter()
                    .filter(|q| q["statement"]
                        .as_str()
                        .unwrap()
                        .contains("ORDER BY r DESC,v DESC"))
                    .count(),
                1
            );
        }
    }

    #[test]
    fn text_id_time_revision_single_join_and_extra_receipt_field() {
        let mut db = start();
        db[0] = layouts("VARCHAR", "TIMESTAMP_TZ(9)", INT);
        let line = r#"{"id":"a\"b\\c","revision":"2026-02-01T04:05:06+03:00","amount":5}"#;
        let rec = Record::from_bytes(line.as_bytes()).unwrap();
        let k = serde_json::to_string(&rec.id).unwrap();
        let r = "2026-02-01T01:05:06.000000000Z";
        let row = PhysicalRow {
            batch_id: "1".into(),
            id: rec.id,
            revision: rec.revision,
            values: vec![json!(5)],
        };
        db.extend([
            count(1),
            one(),
            count(0),
            count(1),
            candidate(line, &k, r, "0"),
            count(1),
            prefix(),
            one(),
            checks(1, 0, 0),
            count(1),
            count(1),
            sql(json!([["1", "0", "0"]])),
            sql(json!([[
                "1",
                k,
                r,
                "1",
                "1",
                serde_json::to_string(&row).unwrap()
            ]])),
            count(1),
            exact(),
            exact(),
            count(5),
        ]);
        let mut c = Case::new(db, vec![ready(), receipt_for(1, &[(1, row)])]);
        c.types = ("text", "time");
        ready_full(&c, line);
        c.run(false, true);
        let qs = c.statements();
        let text = qs
            .iter()
            .map(|q| q["statement"].as_str().unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        for needle in [
            "SELECT DISTINCT batch_id",
            "COUNT(DISTINCT batch_id)",
            "TO_JSON(TO_VARIANT",
            "GET(PARSE_JSON(p),'row')",
            "PARSE_JSON(d.k)::VARCHAR",
            "TO_TIMESTAMP_TZ(",
            "CONVERT_TIMEZONE('UTC'",
        ] {
            assert!(text.contains(needle), "{needle}")
        }
        assert_eq!(text.matches("LEFT JOIN hist h ON c.k=h.k").count(), 1);
        assert!(c.cp().position.unwrap().receipt.is_some());
    }

    #[test]
    fn empty_queued_batch_survives_checkpoint_loss() {
        let mut db = start();
        db.extend([
            count(0),
            count(1),
            prefix(),
            prefix(),
            checks(0, 0, 0),
            count(0),
            count(0),
            idle(),
            sql(json!([["0", "0", "0", "0", "0"]])),
            count(1),
            sql(json!([["0", "0", "0", "0", "0"]])),
            layouts(INT, INT, INT),
            prefix(),
            sql(json!([["0", "1", "1"]])),
        ]);
        let c = Case::new(db, vec![ready(), queued(), reply(403, "")]);
        std::fs::write(c.dir.path().join("data.jsonl"), "").unwrap();
        c.run(true, false);
        assert!(matches!(c.cp().pending,Some(Pending::Frozen(f)) if f.operation_id.is_some()));
        std::fs::remove_file(c.dir.path().join("state/entries/raw.T/g0/checkpoint.json")).unwrap();
        let err = c.run(true, false);
        assert!(err.contains("исход пустой дельты"), "{err}");
        assert_eq!(c.server.reqs().len(), 3);
        assert!(
            c.statements()
                .iter()
                .any(|q| q["statement"].as_str().unwrap().contains("'E',1"))
        );
        assert!(
            c.statements()
                .iter()
                .all(|q| !q["statement"].as_str().unwrap().starts_with("DELETE"))
        );
    }

    #[test]
    fn layouts_generation_and_duplicate_history_fail_closed() {
        for layout in [
            layouts("VARCHAR", INT, INT),
            layouts(INT, "TIMESTAMP_NTZ", INT),
            layouts(INT, INT, "NUMBER(30,0)"),
        ] {
            let c = Case::new(vec![layout], vec![reply(500, "")]);
            std::fs::remove_file(c.dir.path().join("data.jsonl")).unwrap();
            let err = c.run(false, false);
            assert!(err.contains("SCHEMAS.LAYOUT"), "{err}");
            assert_eq!(c.db.reqs().len(), 1);
        }
        let c = Case::new(
            vec![
                layouts(INT, INT, INT),
                registry(1),
                idle(),
                sql(json!([["20", "3", "2"]])),
            ],
            vec![reply(500, "")],
        );
        assert!(
            c.run(false, false)
                .contains("в опубликованной истории повтор пары")
        );
        assert!(
            c.statements().last().unwrap()["statement"]
                .as_str()
                .unwrap()
                .contains("COUNT(DISTINCT k,r)")
        );
        for first in [Some(false), None] {
            let c = Case::new(vec![reply(500, "")], vec![reply(500, "")]);
            let mut config = contracts();
            config.entries.get_mut(ENTRY).unwrap().first_generation = first;
            std::fs::write(
                c.dir.path().join("sync.contracts.json"),
                serde_json::to_vec(&config).unwrap(),
            )
            .unwrap();
            let err = c.run(false, false);
            assert!(err.contains("first_generation"), "{err}");
            assert!(c.db.reqs().is_empty() && c.server.reqs().is_empty());
        }
    }
    #[test]
    fn bounded_read_retries_and_cleanup_warning_after_receipt() {
        let mut db = vec![reply(429, ""), reply(503, "")];
        db.extend(prepare());
        db.extend([count(1), exact(), exact(), reply(500, "")]);
        let c = Case::new(db, vec![ready(), receipt()]);
        let message = c.run(false, true);
        assert!(message.contains("очистка staging отложена"));
        assert_eq!(c.cp().position.unwrap().batches, 1);
        let c = Case::new(vec![reply(503, "")], vec![reply(500, "")]);
        assert!(c.run(false, false).contains("503"));
        assert_eq!(c.db.reqs().len(), 3);
    }

    #[test]
    fn partial_two_row_transfer_is_never_reinserted() {
        let mut db = start();
        let other = PhysicalRow {
            id: Id::Int(8),
            ..physical_row()
        };
        let partial = sql(json!([["2", "1", "1", "0", "0"]]));
        db.extend([
            count(1),
            count(1),
            count(0),
            count(1),
            prefix(),
            sql(json!([["2", "2", "1", "2"]])),
            checks(2, 0, 0),
            count(2),
            count(2),
            sql(json!([["2", "0", "0"]])),
            sql(json!([[
                "1",
                "7",
                "1",
                "1",
                "1",
                serde_json::to_string(&physical_row()).unwrap()
            ]])),
            sql(json!([[
                "2",
                "8",
                "1",
                "1",
                "1",
                serde_json::to_string(&other).unwrap()
            ]])),
            unknown(),
            partial.clone(),
            layouts(INT, INT, INT),
            partial,
        ]);
        let c = Case::new(db, vec![reply(500, "")]);
        std::fs::write(
            c.dir.path().join("data.jsonl"),
            "{\"id\":7,\"amount\":5}\n{\"id\":8,\"amount\":5}\n",
        )
        .unwrap();
        for _ in 0..2 {
            let err = c.run(false, false);
            assert!(err.contains("частичная или несовпадающая вставка"), "{err}");
            assert!(matches!(c.cp().pending, Some(Pending::Transfer { .. })));
        }
        assert_eq!(inserted(&c).len(), 1);
        assert!(c.server.reqs().is_empty());
    }

    #[test]
    fn final_verification_catches_extra_rows_before_freezing() {
        let mut db = prepare();
        db.extend([count(1), exact(), sql(json!([["1", "2", "0", "0", "0"]]))]);
        let c = Case::new(db, vec![ready(), receipt()]);
        let err = c.run(false, false);
        assert!(err.contains("повтор INSERT запрещён"), "{err}");
        assert!(matches!(c.cp().pending, Some(Pending::Transfer { .. })));
        assert!(c.server.reqs().is_empty());
        assert_eq!(inserted(&c).len(), 1);
    }

    #[test]
    fn retry_rechecks_draft_before_removing_rejection() {
        let mut db = prepare();
        db.extend([
            count(1),
            exact(),
            exact(),
            layouts(INT, INT, INT),
            mismatch(),
        ]);
        let body = json!({"status":"rejected","source":ENTRY,"generation":"operator-X","batch_id":1,"violations":[]});
        let c = Case::new(db, vec![ready(), reply(422, &body.to_string())]);
        c.run(false, false);
        let err = c.command(false, false, &["recover", "retry"]);
        assert!(err.contains("recover discard"), "{err}");
        assert!(
            matches!(c.cp().pending,Some(Pending::Frozen(f)) if matches!(f.refusal,Some(Refusal::Rejected(_))))
        );
        assert!(c.cp().position.is_none());
        assert_eq!(c.server.reqs().len(), 2);
        assert_eq!(inserted(&c).len(), 1);
    }

    #[test]
    fn matching_422_is_final_even_without_violation_details() {
        for details in [
            None,
            Some(json!([])),
            Some(json!([42])),
            Some(json!({"error":1})),
            Some(json!([{"version":1}])),
            Some(Value::Null),
        ] {
            let mut body =
                json!({"status":"rejected","source":ENTRY,"generation":"operator-X","batch_id":2});
            if let Some(v) = details {
                body["violations"] = v
            }
            let c = Case::new(vec![reply(500, "")], vec![reply(422, &body.to_string())]);
            let old = save_checking(&c, Coverage::AllPairs);
            let err = c.run(true, false);
            assert!(err.contains("422 rejected"), "{err}");
            assert!(
                matches!(c.cp().pending,Some(Pending::Frozen(f)) if matches!(f.refusal,Some(Refusal::Rejected(_))))
            );
            assert_eq!(c.cp().position, Some(old));
            assert!(c.db.reqs().is_empty());
        }
    }

    #[test]
    fn snapshot_count_and_missing_limit_block_false_deletes() {
        for (rows, why) in [(0, "число сравниваемых строк"), (1, "max_missing_percent")]
        {
            let mut db = start();
            db[1] = registry(1);
            db.extend([
                integrity("1"),
                count(1),
                count(2),
                count(2),
                registry(1),
                one(),
                checks(rows, 2, 1),
                count(3),
            ]);
            let c = Case::new(db, vec![reply(500, "")]);
            pos(&c);
            let before = c.cp().position;
            let err = c.run(false, false);
            assert!(err.contains(why), "{err}");
            assert!(c.server.reqs().is_empty() && inserted(&c).is_empty());
            assert_eq!(c.cp().position, before);
            let statements = c.statements();
            let query = statements
                .iter()
                .find(|q| {
                    q["statement"]
                        .as_str()
                        .unwrap()
                        .contains("SELECT COUNT(*) FROM snap)")
                })
                .unwrap();
            let text = query["statement"].as_str().unwrap();
            assert!(text.contains("FROM latest WHERE v<>0") && text.contains("AND d.sv="));
        }
    }

    #[test]
    fn incremental_batch_uses_global_tail_and_only_read_keys() {
        let mut db = start();
        db[1] = registry(10);
        let live = PhysicalRow {
            batch_id: "11".into(),
            revision: Revision::Int(11),
            ..physical_row()
        };
        db.extend([
            integrity("10"),
            count(1),
            count(1),
            registry(10),
            one(),
            checks(1, 1, 0),
            count(1),
            count(1),
            sql(json!([["1", "0", "0", "0"]])),
            sql(json!([[
                "1",
                "7",
                "11",
                "1",
                "1",
                serde_json::to_string(&live).unwrap()
            ]])),
            count(1),
            exact(),
            exact(),
            count(3),
        ]);
        let c = Case::new(db, vec![ready(), receipt_for(11, &[(1, live)])]);
        let path = c.dir.path().join("sync.lua");
        std::fs::write(&path,r#"return { ["raw.T"]=sync.json("data.jsonl"):incremental{revision="batch",by="id"}:to(sync.snowflake("sf","STAGE.DATA")) }"#).unwrap();
        let j = typeql_sync::config::load(&path).unwrap().jobs.remove(0);
        let mut pos = Position {
            batches: 10,
            batch_revision: Some(10),
            binding: j.binding(),
            h: Some(Revision::Int(6)),
            b: Some(Revision::Int(6)),
            ..Default::default()
        };
        pos.cursor.by = Some("id".into());
        save(
            &c,
            &Checkpoint {
                position: Some(pos),
                pending: None,
            },
        );
        c.run(false, true);
        assert_eq!(c.cp().position.unwrap().batch_revision, Some(11));
        let qs = c.statements();
        let texts = qs
            .iter()
            .map(|q| q["statement"].as_str().unwrap())
            .collect::<Vec<_>>();
        let max = texts.iter().find(|t| t.contains("MAX(r)")).unwrap();
        assert!(max.contains("batch_id=?::NUMBER"));
        let latest = texts
            .iter()
            .find(|t| t.contains("PARTITION BY k ORDER BY r DESC"))
            .unwrap();
        assert!(latest.contains("touched AS (SELECT DISTINCT k") && latest.contains("phase='S'"));
        assert_eq!(latest.matches("JOIN touched").count(), 2);
        assert!(!texts.iter().any(|q| q.contains("COALESCE(MAX(r)")));
        assert!(
            texts
                .iter()
                .filter(|t| t.contains("batch_id<=?::NUMBER"))
                .all(|t| t.contains("JOIN touched"))
        );
        for q in &qs {
            assert_eq!(
                q["statement"].as_str().unwrap().matches('?').count(),
                q["bindings"].as_object().unwrap().len()
            );
        }
    }
}

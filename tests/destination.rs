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
        &json!({"code": "002003", "message": "Table does not exist"}).to_string(),
    )]);
    let d = destination::Snowflake::new(&m.url(), "tok", None, "STAGING.BLOCKS").unwrap();
    let e = d
        .write("orders", 4, "att-1", &schema(), &block(1))
        .unwrap_err()
        .to_string();
    assert!(e.contains("002003"), "{e}");
    assert!(
        !e.contains("Table does not exist"),
        "тело не раскрывается: {e}"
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

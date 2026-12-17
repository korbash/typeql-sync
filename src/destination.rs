//! Запись черновика поставки в выделенную staging-таблицу аналитического
//! хранилища. Это не таблицы истории TypeQL: на каждую физическую строку
//! блока пишется одна плоская строка staging, изолированная по `attempt_id`.
//!
//! Записи кодируются потоком: текущий транспортный кусок отправляется сразу
//! при заполнении предела тела HTTP-запроса, память освобождается.

use crate::model::{BranchSchema, PartBlock, Target};
use anyhow::{Result, bail};
use serde_json::{Map, Value};

/// Назначение черновика. Вызывается движком после успешного `write_part`
/// и до `finish`; любая ошибка прерывает попытку.
pub trait Destination: Send + Sync {
    fn write(
        &self,
        entry: &str,
        generation: u64,
        attempt_id: &str,
        schema: &BranchSchema,
        block: &PartBlock,
    ) -> Result<()>;
}

/// Плоская схема staging. Порядок колонок фиксирован.
pub const COLUMNS: [(&str, Kind); 12] = [
    ("entry", Kind::Text),
    ("generation", Kind::Num),
    ("attempt_id", Kind::Text),
    ("version", Kind::Num),
    ("schema_version", Kind::Num),
    ("part_table", Kind::Text),
    ("block_seq", Kind::Num),
    ("row_no", Kind::Num),
    ("_batch_id", Kind::Text),
    ("id", Kind::Text),
    ("revision", Kind::Text),
    ("row_json", Kind::Text),
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Text,
    Num,
}

/// Предел итогового тела одного HTTP-запроса к ClickHouse.
pub const MAX_BODY: usize = 8 * 1024 * 1024;
/// Запас к штатному максимуму тела запроса SQL API Snowflake (10 МБ).
pub const SF_MAX_BODY: usize = 4 * 1024 * 1024;

/// Одна строка staging как объект JSON.
pub fn record(
    entry: &str,
    generation: u64,
    attempt_id: &str,
    schema: &BranchSchema,
    block: &PartBlock,
    row_no: usize,
) -> Result<Value> {
    let row = &block.rows[row_no];
    let cells = crate::physical::projection(schema, row)?;
    let mut payload = Map::new();
    for (name, value) in cells {
        payload.insert(name, value);
    }
    let mut m = Map::new();
    m.insert("entry".into(), Value::from(entry));
    m.insert("generation".into(), Value::from(generation));
    m.insert("attempt_id".into(), Value::from(attempt_id));
    m.insert("version".into(), Value::from(block.version));
    m.insert("schema_version".into(), Value::from(block.schema_version));
    m.insert("part_table".into(), Value::from(block.table.clone()));
    m.insert("block_seq".into(), Value::from(block.seq));
    m.insert("row_no".into(), Value::from(row_no as u64));
    m.insert("_batch_id".into(), Value::from(row.batch_id.clone()));
    // Литералы JSON с типом: 7 и "7" различимы на приёме.
    m.insert(
        "id".into(),
        Value::from(serde_json::to_string(&row.id.to_value())?),
    );
    m.insert(
        "revision".into(),
        Value::from(serde_json::to_string(&row.revision.to_value())?),
    );
    m.insert(
        "row_json".into(),
        Value::from(serde_json::to_string(&Value::Object(payload))?),
    );
    Ok(Value::Object(m))
}

/// Строгий идентификатор части имени таблицы.
fn ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 255
        && s.chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// `db.table` (ClickHouse — до 2 частей, Snowflake — до 3).
pub fn check_table(table: &str, max_parts: usize) -> Result<()> {
    let parts: Vec<&str> = table.split('.').collect();
    if parts.len() > max_parts || !parts.iter().all(|p| ident(p)) {
        bail!("имя таблицы `{table}` не является допустимым идентификатором");
    }
    Ok(())
}

#[cfg(feature = "http")]
pub(crate) use web::check_url;
#[cfg(feature = "http")]
pub use web::{ClickHouse, Snowflake};

#[derive(Debug)]
pub(crate) struct NotExecuted(String);
impl std::fmt::Display for NotExecuted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Snowflake: оператор не исполнен, {}", self.0)
    }
}
impl std::error::Error for NotExecuted {}

#[cfg(feature = "http")]
mod web {
    use super::*;
    use crate::model::conn_env_name;
    use anyhow::{Context, anyhow};
    use std::io::Read;
    use std::time::{Duration, Instant};

    const AGENT: &str = concat!("typeql-sync/", env!("CARGO_PKG_VERSION"));

    fn client() -> Result<reqwest::blocking::Client> {
        reqwest::blocking::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .user_agent(AGENT)
            .timeout(Duration::from_secs(120))
            .build()
            .context("HTTP клиент")
    }

    fn env_opt(key: &str) -> Option<String> {
        std::env::var(key).ok().filter(|v| !v.is_empty())
    }

    /// Адрес без строки параметров — пригоден для сообщений об ошибке.
    pub(crate) fn check_url(raw: &str) -> Result<String> {
        let url = reqwest::Url::parse(raw).map_err(|_| anyhow!("адрес назначения неразборчив"))?;
        if url.fragment().is_some()
            || url.query().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            bail!("адрес назначения не должен содержать параметры или учётные данные");
        }
        let local = matches!(
            url.host_str(),
            Some("localhost" | "127.0.0.1" | "::1" | "[::1]")
        );
        match url.scheme() {
            "https" => {}
            "http" if local => {}
            _ => bail!("допустим только https (http — лишь для локального сервера)"),
        }
        Ok(url.as_str().trim_end_matches('/').to_string())
    }

    /// Стоимость строки внутри TEXT binding: JSON-экранирование без кавычек.
    fn escaped_len(line: &str) -> usize {
        let mut n = 0usize;
        for c in line.chars() {
            n += match c {
                '"' | '\\' | '\n' | '\r' | '\t' => 2,
                c if (c as u32) < 0x20 => 6,
                c => c.len_utf8(),
            };
        }
        n
    }

    /// Ленивое кодирование записей блока: в памяти одна строка за раз.
    fn lines<'a>(
        entry: &'a str,
        generation: u64,
        attempt_id: &'a str,
        schema: &'a BranchSchema,
        block: &'a PartBlock,
    ) -> impl Iterator<Item = Result<String>> + 'a {
        (0..block.rows.len()).map(move |i| {
            let r = record(entry, generation, attempt_id, schema, block, i)?;
            Ok(serde_json::to_string(&r)?)
        })
    }

    // -----------------------------------------------------------------
    // ClickHouse: HTTP-интерфейс, JSONEachRow
    // -----------------------------------------------------------------

    pub struct ClickHouse {
        url: String,
        user: Option<String>,
        password: Option<String>,
        table: String,
        client: reqwest::blocking::Client,
        limit: usize,
    }

    impl ClickHouse {
        pub fn new(
            url: &str,
            user: Option<String>,
            password: Option<String>,
            table: &str,
        ) -> Result<ClickHouse> {
            check_table(table, 2)?;
            Ok(ClickHouse {
                url: check_url(url)?,
                user,
                password,
                table: table.to_string(),
                client: client()?,
                limit: MAX_BODY,
            })
        }

        pub fn from_env(conn: &str, table: &str) -> Result<ClickHouse> {
            let key = conn_env_name(conn);
            let url = env_opt(&key).ok_or_else(|| {
                anyhow!("не задана переменная окружения {key} с адресом ClickHouse")
            })?;
            let user = env_opt(&format!("{key}_USER"));
            let password = env_opt(&format!("{key}_PASSWORD"));
            ClickHouse::new(&url, user, password, table)
        }

        /// Предел тела транспортного куска (для проверок).
        pub fn with_limit(mut self, limit: usize) -> Self {
            self.limit = limit;
            self
        }

        fn send(&self, body: String, rows: usize) -> Result<()> {
            let cols = COLUMNS
                .iter()
                .map(|(n, _)| format!("`{n}`"))
                .collect::<Vec<_>>()
                .join(", ");
            let query = format!("INSERT INTO {} ({cols}) FORMAT JSONEachRow", self.table);
            let mut req = self
                .client
                .post(&self.url)
                // async_insert=0 обязателен: при async_insert=1 и
                // wait_for_async_insert=0 из профиля ответ пришёл бы до записи.
                .query(&[
                    ("query", query.as_str()),
                    ("wait_end_of_query", "1"),
                    ("async_insert", "0"),
                ]);
            if let Some(u) = &self.user {
                req = req.basic_auth(u, self.password.clone());
            }
            let mut resp = req
                .header("Content-Type", "application/x-ndjson")
                .body(body)
                .send()
                .map_err(|_| anyhow!("ClickHouse: запрос вставки {rows} строк не выполнен"))?;
            let status = resp.status().as_u16();
            let exception = resp
                .headers()
                .get("X-ClickHouse-Exception-Code")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.chars().take(16).collect::<String>());
            // Ответ читается полностью: обрыв не считается успехом.
            let mut text = String::new();
            let read = resp.read_to_string(&mut text);
            if let Some(code) = exception {
                bail!("ClickHouse отклонил вставку, код исключения {code}");
            }
            if status != 200 {
                bail!("ClickHouse ответил {status} вместо 200 на вставку {rows} строк");
            }
            read.map_err(|_| anyhow!("ClickHouse: ответ на вставку {rows} строк не дочитан"))?;
            // При wait_end_of_query=1 успешная вставка не возвращает данных.
            if !text.trim().is_empty() {
                bail!("ClickHouse вернул данные в ответе на вставку — вставка не подтверждена");
            }
            Ok(())
        }
    }

    impl Destination for ClickHouse {
        fn write(
            &self,
            entry: &str,
            generation: u64,
            attempt_id: &str,
            schema: &BranchSchema,
            block: &PartBlock,
        ) -> Result<()> {
            let mut body = String::new();
            let mut rows = 0usize;
            for line in lines(entry, generation, attempt_id, schema, block) {
                let line = line?;
                let cost = line.len() + 1;
                if cost > self.limit {
                    bail!(
                        "строка staging занимает {cost} байт при пределе тела запроса {}: уменьшите размер записи источника",
                        self.limit
                    );
                }
                if body.len() + cost > self.limit {
                    self.send(std::mem::take(&mut body), rows)?;
                    rows = 0;
                }
                body.push_str(&line);
                body.push('\n');
                rows += 1;
            }
            if rows > 0 {
                self.send(body, rows)?;
            }
            Ok(())
        }
    }

    // -----------------------------------------------------------------
    // Snowflake: SQL API v2, один TEXT binding с массивом записей
    // -----------------------------------------------------------------

    pub struct Snowflake {
        context: Vec<(&'static str, String)>,
        base: String,
        token: String,
        warehouse: Option<String>,
        table: String,
        client: reqwest::blocking::Client,
        limit: usize,
        wait: Duration,
    }

    impl Snowflake {
        pub fn new(
            base: &str,
            token: &str,
            warehouse: Option<String>,
            table: &str,
        ) -> Result<Snowflake> {
            check_table(table, 3)?;
            Ok(Snowflake {
                context: vec![],
                base: check_url(base)?,
                token: token.to_string(),
                warehouse,
                table: table.to_string(),
                client: client()?,
                limit: SF_MAX_BODY,
                wait: Duration::from_secs(120),
            })
        }

        pub fn from_env(conn: &str, table: &str) -> Result<Snowflake> {
            let key = conn_env_name(conn);
            let base = env_opt(&key).ok_or_else(|| {
                anyhow!("не задана переменная окружения {key} с адресом Snowflake")
            })?;
            let token = env_opt(&format!("{key}_TOKEN")).ok_or_else(|| {
                anyhow!("не задана переменная окружения {key}_TOKEN с ключом доступа Snowflake")
            })?;
            // Склад необязателен: у пользователя может быть склад по умолчанию.
            let warehouse = env_opt(&format!("{key}_WAREHOUSE"));
            let mut db = Snowflake::new(&base, &token, warehouse, table)?;
            for field in ["database", "schema", "role"] {
                let name = format!("{key}_{}", field.to_ascii_uppercase());
                let value = env_opt(&name).with_context(|| format!("нужна переменная {name}"))?;
                db.context.push((field, value));
            }
            if let Some(seconds) = env_opt(&format!("{key}_TIMEOUT")) {
                let seconds = seconds
                    .parse::<u64>()
                    .context("таймаут SQL API в секундах")?;
                if !(1..=604800).contains(&seconds) {
                    bail!("таймаут SQL API вне 1..604800")
                }
                db.wait = Duration::from_secs(seconds);
            }
            Ok(db)
        }

        pub(crate) fn timeout_secs(&self) -> u64 {
            self.wait.as_secs().max(1)
        }

        pub fn with_limits(mut self, limit: usize, wait: Duration) -> Self {
            self.limit = limit;
            self.wait = wait;
            self
        }

        /// Данные передаются одним параметром; SQL содержит только имена.
        fn statement(&self) -> String {
            let cols = COLUMNS
                .iter()
                .map(|(n, _)| format!("\"{n}\""))
                .collect::<Vec<_>>()
                .join(", ");
            let sel = COLUMNS
                .iter()
                .map(|(n, k)| match k {
                    Kind::Text => format!("f.value:\"{n}\"::VARCHAR"),
                    Kind::Num => format!("f.value:\"{n}\"::NUMBER"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "INSERT INTO {} ({cols}) SELECT {sel} FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(?))) f",
                self.table
            )
        }

        /// Постоянная часть тела запроса: SQL, склад и обвязка binding.
        fn overhead(&self) -> usize {
            let mut body = self.envelope(String::from("[]"));
            body["bindings"]["1"]["value"] = Value::from("");
            serde_json::to_string(&body)
                .map(|s| s.len())
                .unwrap_or(1024)
                + 64
        }

        fn envelope(&self, arg: String) -> Value {
            let mut body = serde_json::json!({
                "statement": self.statement(),
                "timeout": self.timeout_secs(),
                "bindings": { "1": { "type": "TEXT", "value": arg } },
            });
            for (name, value) in &self.context {
                body[*name] = Value::from(value.clone());
            }
            if let Some(w) = &self.warehouse {
                body["warehouse"] = Value::from(w.clone());
            }
            body
        }

        fn send(&self, mut arg: String, rows: usize) -> Result<()> {
            arg.push(']');
            let body = self.envelope(arg);
            let text = self.execute(&body, None, false)?;
            self.check_body(&text, rows)
        }

        // Для запросов хранилища неоднозначный или разбитый ответ не является
        // доказательством записи. Чтение дельты запрашивает ограниченные страницы.
        pub(crate) fn sql(
            &self,
            statement: &str,
            args: &[&str],
        ) -> Result<Vec<Vec<Option<String>>>> {
            self.statement_data(statement, args, None)
        }
        pub(crate) fn statement_data(
            &self,
            statement: &str,
            args: &[&str],
            request: Option<(&str, bool)>,
        ) -> Result<Vec<Vec<Option<String>>>> {
            let mut body = self.envelope(String::new());
            body["statement"] = Value::from(statement);
            body["bindings"] = Value::Object(
                args.iter()
                    .enumerate()
                    .map(|(i, a)| {
                        (
                            (i + 1).to_string(),
                            serde_json::json!({"type":"TEXT","value":a}),
                        )
                    })
                    .collect(),
            );
            if serde_json::to_vec(&body)?.len() > self.limit {
                bail!("Snowflake: превышен предел тела SQL API")
            }
            let read = statement.trim_start().starts_with("SELECT")
                || statement.trim_start().starts_with("WITH");
            let text = self.execute(&body, request, read)?;
            let v: Value = serde_json::from_str(&text)
                .map_err(|_| anyhow!("Snowflake: повреждённый ответ SQL API"))?;
            if v["code"] != "090001" {
                bail!("Snowflake: SQL не подтверждён, {}", self.detail(&v))
            }
            let data: Vec<Vec<Option<String>>> = serde_json::from_value(v["data"].clone())
                .map_err(|_| anyhow!("Snowflake: нет полных данных SQL API"))?;
            let meta = &v["resultSetMetaData"];
            if meta["numRows"]
                .as_u64()
                .is_some_and(|n| n != data.len() as u64)
                || meta["partitionInfo"]
                    .as_array()
                    .is_some_and(|p| p.len() > 1)
            {
                bail!("Snowflake: неполный результат SQL API, уменьшите размер страницы");
            }
            Ok(data)
        }

        fn detail(&self, v: &Value) -> String {
            let code = v["code"]
                .as_str()
                .filter(|s| s.len() <= 16 && s.bytes().all(|x| x.is_ascii_digit()))
                .unwrap_or("?");
            // message может дословно содержать SQL, привязки и значения полей.
            let state = v["sqlState"]
                .as_str()
                .filter(|s| {
                    s.len() == 5
                        && s.bytes()
                            .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase())
                })
                .unwrap_or("?");
            format!("код {code}, SQLSTATE {state}")
        }

        fn request(&self, method: reqwest::Method, url: &str) -> reqwest::blocking::RequestBuilder {
            self.client
                .request(method, url)
                .bearer_auth(&self.token)
                .header("X-Snowflake-Authorization-Token-Type", "OAUTH")
                .header("User-Agent", AGENT)
                .header("Accept", "application/json")
                .timeout(self.wait)
        }

        fn failure(&self, status: u16, text: &str, initial: bool) -> anyhow::Error {
            let value: Value = serde_json::from_str(text).unwrap_or_default();
            let why = format!("HTTP {status}, {}", self.detail(&value));
            if (initial && matches!(status, 400 | 401 | 403 | 429 | 503))
                || (status == 422 && value["code"].is_string())
            {
                NotExecuted(why).into()
            } else {
                anyhow!("Snowflake: {why}")
            }
        }

        fn execute(
            &self,
            body: &Value,
            request: Option<(&str, bool)>,
            read: bool,
        ) -> Result<String> {
            let mut url = format!("{}/api/v2/statements", self.base);
            if let Some((id, resume)) = request {
                url.push_str(&format!("?requestId={id}"));
                if resume {
                    url.push_str("&retry=true")
                }
            }
            let mut retries = 0;
            loop {
                let resp = self
                    .request(reqwest::Method::POST, &url)
                    .json(body)
                    .send()
                    .map_err(|e| {
                        if e.is_connect() {
                            anyhow::Error::new(NotExecuted("нет соединения до отправки".into()))
                        } else {
                            anyhow!("Snowflake: исход SQL-запроса неизвестен")
                        }
                    })?;
                let status = resp.status().as_u16();
                if read && matches!(status, 429 | 503) && retries < 2 {
                    std::thread::sleep(Duration::from_millis(100 << retries));
                    retries += 1;
                    continue;
                }
                let text = resp
                    .text()
                    .map_err(|_| anyhow!("Snowflake: ответ на SQL-запрос не дочитан"))?;
                return match status {
                    200 => Ok(text),
                    202 => {
                        let v: Value =
                            serde_json::from_str(&text).context("Snowflake: ответ 202")?;
                        self.poll(
                            v["statementHandle"]
                                .as_str()
                                .context("Snowflake принял запрос без statementHandle")?,
                        )
                    }
                    _ => Err(self.failure(status, &text, true)),
                };
            }
        }

        fn poll(&self, handle: &str) -> Result<String> {
            if handle.is_empty()
                || !handle
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                bail!("Snowflake вернул недопустимый statementHandle")
            }
            let url = format!("{}/api/v2/statements/{handle}", self.base);
            let start = Instant::now();
            let mut retries = 0;
            let result = (|| -> Result<String> {
                loop {
                    let left = self.wait.saturating_sub(start.elapsed());
                    if left.is_zero() {
                        bail!(
                            "Snowflake не подтвердил SQL-запрос за {} с",
                            self.wait.as_secs()
                        )
                    }
                    let resp = self
                        .request(reqwest::Method::GET, &url)
                        .timeout(left)
                        .send()
                        .map_err(|_| anyhow!("Snowflake: запрос статуса не выполнен"))?;
                    let status = resp.status().as_u16();
                    let text = resp
                        .text()
                        .map_err(|_| anyhow!("Snowflake: ответ о состоянии не дочитан"))?;
                    match status {
                        200 => return Ok(text),
                        202 => {}
                        429 | 503 if retries < 2 => retries += 1,
                        _ => return Err(self.failure(status, &text, false)),
                    }
                    std::thread::sleep(
                        Duration::from_millis(200).min(self.wait.saturating_sub(start.elapsed())),
                    );
                }
            })();
            if let Err(e) = &result
                && !e.is::<NotExecuted>()
            {
                let cancel = self
                    .request(reqwest::Method::POST, &format!("{url}/cancel"))
                    .send();
                if !cancel.is_ok_and(|r| r.status().as_u16() == 200) {
                    return result.context("отмена Snowflake не подтверждена, исход неизвестен");
                }
            }
            result
        }

        /// Успех SQL API — код 090001. Если возвращено число записанных
        /// строк, оно должно совпасть с числом отправленных.
        fn check_body(&self, text: &str, rows: usize) -> Result<()> {
            let v: Value = serde_json::from_str(text)
                .map_err(|_| anyhow!("Snowflake вернул ответ не в формате JSON"))?;
            match v["code"].as_str() {
                Some("090001") => {}
                Some(_) => {
                    bail!(
                        "Snowflake отклонил вставку {rows} строк, {}",
                        self.detail(&v)
                    );
                }
                None => bail!("Snowflake вернул ответ без кода выполнения"),
            }
            if let Some(cell) = v["data"][0][0]
                .as_str()
                .map(str::to_string)
                .or_else(|| v["data"][0][0].as_u64().map(|n| n.to_string()))
            {
                let written: usize = cell
                    .parse()
                    .map_err(|_| anyhow!("Snowflake вернул нечисловое число записанных строк"))?;
                if written != rows {
                    bail!("Snowflake записал {written} строк из {rows}");
                }
            }
            Ok(())
        }
    }

    impl Destination for Snowflake {
        fn write(
            &self,
            entry: &str,
            generation: u64,
            attempt_id: &str,
            schema: &BranchSchema,
            block: &PartBlock,
        ) -> Result<()> {
            let overhead = self.overhead();
            let budget = self.limit.saturating_sub(overhead);
            let mut arg = String::new();
            let mut size = 0usize; // экранированная длина содержимого binding
            let mut rows = 0usize;
            for line in lines(entry, generation, attempt_id, schema, block) {
                let line = line?;
                let cost = escaped_len(&line) + 1; // запятая или открывающая скобка
                if budget == 0 || cost + 1 > budget {
                    bail!(
                        "строка staging занимает {cost} байт при доступном пределе тела запроса {budget}: уменьшите размер записи источника"
                    );
                }
                if size + cost + 1 > budget {
                    self.send(std::mem::take(&mut arg), rows)?;
                    size = 0;
                    rows = 0;
                }
                arg.push(if rows == 0 { '[' } else { ',' });
                arg.push_str(&line);
                size += cost;
                rows += 1;
            }
            if rows > 0 {
                self.send(arg, rows)?;
            }
            Ok(())
        }
    }
}

/// Назначение задания. `Local` — записи во внешнее хранилище нет.
pub fn open(target: &Target) -> Result<Option<Box<dyn Destination>>> {
    match target {
        Target::Local => Ok(None),
        #[cfg(feature = "http")]
        Target::ClickHouse { conn, table } => {
            Ok(Some(Box::new(ClickHouse::from_env(conn, table)?)))
        }
        #[cfg(feature = "http")]
        Target::Snowflake { conn, table } => Ok(Some(Box::new(Snowflake::from_env(conn, table)?))),
        #[cfg(not(feature = "http"))]
        _ => bail!(
            "назначение требует сборки с возможностью `http`: пересоберите с `--features http`"
        ),
    }
}

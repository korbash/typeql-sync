//! Произвольный внешний API: страницы тянет Lua-callback из конфигурации.
//!
//! Конфиг хранит только имя подключения и текст скрипта. Базовый адрес берётся
//! из `TYPEQL_SYNC_<ИМЯ>` (допускается префикс пути), необязательный токен —
//! из `TYPEQL_SYNC_<ИМЯ>_TOKEN` и уходит заголовком `Authorization: Bearer`.
//! В Lua токена нет, произвольные адреса и перенаправления запрещены: запрос
//! уходит только на тот же scheme/host/port и только внутрь префикса базы.
//!
//! Режим один — `Mode::Full`: один опрос есть один вызов callback до успешного
//! возврата. Каждая строка `api:emit` уходит обработчику сразу, H считается на
//! лету, нагрузка целиком нигде не копится. Любая ошибка сети, разбора или
//! записи делает опрос неполным: замолчать её нельзя даже через `pcall` —
//! первая причина хранится вне Lua и проверяется после возврата callback.

use super::{Bounds, Flow, PageSink, Plan, Source, revision_plan};
use crate::model::*;
use anyhow::{Context, Result, anyhow, bail};
use mlua::{Function, Lua, LuaSerdeExt, Table, UserData, UserDataMethods, Value as LV};
use serde_json::{Map, Number, Value};
use std::cell::RefCell;
use std::io::Read;
use std::time::Duration;

/// Предел тела одного ответа.
const MAX_BODY: usize = 64 << 20;
const TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Предел вложенности при переносе значений между Lua и JSON.
const MAX_DEPTH: u32 = 64;
/// Остановка обработчика — обычное отклонение, а не ошибка опроса.
const STOP: &str = "обработчик остановил чтение";

pub struct ConnectorSource {
    entry: String,
    script: String,
    conn: String,
    base: reqwest::Url,
    token: Option<String>,
    client: reqwest::blocking::Client,
    read: usize,
}

pub fn open(job: &Job) -> Result<Box<dyn Source>> {
    let SourceSpec::Connector { conn, script } = &job.source else {
        bail!("ожидался источник произвольного API");
    };
    if !matches!(job.mode, Mode::Full) {
        bail!("произвольный API: поддержан только полный режим :full()");
    }
    let token = std::env::var(format!("{}_TOKEN", conn_env_name(conn)))
        .ok()
        .filter(|t| !t.is_empty());
    let base = check_base(conn, &conn_value(conn)?, token.as_deref())?;
    let client = reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT)
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|e| anyhow!("подключение `{conn}`: клиент HTTP: {}", e.without_url()))?;
    Ok(Box::new(ConnectorSource {
        entry: job.entry.clone(),
        script: script.clone(),
        conn: conn.clone(),
        base,
        token,
        client,
        read: job.batch.read.max(1),
    }))
}

/// Петлевой адрес: открытый HTTP допустим только к себе (тесты, локальные API).
fn loopback(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost"
        || host.ends_with(".localhost")
        || host
            .parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false)
}

/// Разбор и проверка базового адреса подключения. Сам адрес в сообщения
/// об ошибках не попадает: в нём может быть служебный префикс.
fn check_base(conn: &str, raw: &str, token: Option<&str>) -> Result<reqwest::Url> {
    let base = reqwest::Url::parse(raw.trim().trim_end_matches('/'))
        .map_err(|e| anyhow!("подключение `{conn}`: базовый адрес не разбирается: {e}"))?;
    if !matches!(base.scheme(), "http" | "https") {
        bail!("подключение `{conn}`: допустимы только http и https");
    }
    if base.host_str().is_none() {
        bail!("подключение `{conn}`: в базовом адресе нет хоста");
    }
    if !base.username().is_empty() || base.password().is_some() {
        bail!("подключение `{conn}`: логин и пароль в адресе не поддержаны, используйте токен");
    }
    if base.query().is_some() || base.fragment().is_some() {
        bail!("подключение `{conn}`: базовый адрес не может содержать параметров запроса и якоря");
    }
    if token.is_some() && base.scheme() == "http" && !loopback(&base) {
        bail!("подключение `{conn}`: токен не отправляется по открытому http, нужен https");
    }
    Ok(base)
}

/// Полный адрес запроса. Путь только относительный и только внутри префикса
/// базы: ни хост, ни префикс сменить нельзя.
fn join(base: &reqwest::Url, path: &str) -> Result<reqwest::Url> {
    // Сам путь в диагностику не выносим: в нём могут быть данные запроса.
    if !path.starts_with('/') || path.starts_with("//") || path.contains("://") {
        bail!("путь запроса: допустим только относительный путь вида \"/orders\"");
    }
    if path.contains(['?', '#']) {
        bail!("путь запроса: параметры запроса передаются таблицей, не строкой");
    }
    let prefix = base.path().trim_end_matches('/').to_string();
    let url = reqwest::Url::parse(&format!("{}{prefix}{path}", base_origin(base)))
        .map_err(|e| anyhow!("путь запроса не разбирается: {e}"))?;
    // Разбор уже свернул `..` и `.`: проверяем результат, а не исходный текст.
    if url.scheme() != base.scheme()
        || url.host_str() != base.host_str()
        || url.port_or_known_default() != base.port_or_known_default()
        || !(url.path() == prefix || url.path().starts_with(&format!("{prefix}/")))
    {
        bail!("путь запроса: выход за пределы подключения");
    }
    Ok(url)
}

fn base_origin(base: &reqwest::Url) -> String {
    let mut origin = base.clone();
    origin.set_path("");
    origin.as_str().trim_end_matches('/').to_string()
}

impl ConnectorSource {
    fn request(&self, method: &str, path: &str, arg: Option<Value>) -> Result<Value> {
        let url = join(&self.base, path)?;
        let mut req = match method {
            "POST" => self.client.post(url),
            _ => self.client.get(url),
        };
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        req = match (method, arg) {
            ("POST", Some(body)) => req.json(&body),
            (_, Some(Value::Object(params))) => {
                let pairs: Vec<(String, String)> = params
                    .into_iter()
                    .map(|(k, v)| {
                        let s = match v {
                            Value::String(s) => s,
                            other => other.to_string(),
                        };
                        (k, s)
                    })
                    .collect();
                req.query(&pairs)
            }
            // Значения параметров в сообщение не выносим: это данные запроса.
            (_, Some(_)) => bail!("{method} {path}: параметры должны быть таблицей"),
            (_, None) => req,
        };
        // Ни тело ответа, ни полный адрес с параметрами в диагностику не идут.
        let resp = req
            .send()
            .map_err(|e| anyhow!("{method} {path}: запрос не выполнен: {}", e.without_url()))?;
        let status = resp.status();
        let body = read_limited(resp).with_context(|| format!("{method} {path}"))?;
        if !status.is_success() {
            bail!("{method} {path}: ответ {status}");
        }
        // Отдельный проход без дерева данных: повтор `id`/`revision` в объекте
        // `serde_json::Value` затёр бы молча.
        serde_json::from_slice::<Scan>(&body)
            .map_err(|e| anyhow!("{method} {path}: ответ отклонён: {e}"))?;
        serde_json::from_slice(&body)
            .map_err(|e| anyhow!("{method} {path}: ответ не разбирается как JSON: {e}"))
    }
}

/// Проверка тела ответа без построения дерева: в одном объекте ключ `id` и
/// ключ `revision` встречаются не больше одного раза. Значения пропускаются
/// как есть — форматы чисел и разбор в `Value` это не затрагивает.
struct Scan;

impl<'de> serde::Deserialize<'de> for Scan {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Scan, D::Error> {
        d.deserialize_any(ScanVisitor).map(|()| Scan)
    }
}

struct ScanVisitor;

impl<'de> serde::de::Visitor<'de> for ScanVisitor {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("любое значение JSON")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<(), A::Error> {
        let (mut id, mut revision) = (false, false);
        while let Some(key) = map.next_key::<std::borrow::Cow<str>>()? {
            let seen = match key.as_ref() {
                F_ID => std::mem::replace(&mut id, true),
                F_REVISION => std::mem::replace(&mut revision, true),
                _ => false,
            };
            if seen {
                return Err(serde::de::Error::custom(format!(
                    "поле `{key}` встречается в объекте больше одного раза"
                )));
            }
            map.next_value::<Scan>()?;
        }
        Ok(())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<(), A::Error> {
        while seq.next_element::<Scan>()?.is_some() {}
        Ok(())
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        d.deserialize_any(ScanVisitor)
    }

    fn visit_newtype_struct<D: serde::Deserializer<'de>>(
        self,
        d: D,
    ) -> std::result::Result<(), D::Error> {
        d.deserialize_any(ScanVisitor)
    }

    fn visit_bool<E>(self, _: bool) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_i128<E>(self, _: i128) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_u128<E>(self, _: u128) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_str<E>(self, _: &str) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_bytes<E>(self, _: &[u8]) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_none<E>(self) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_unit<E>(self) -> std::result::Result<(), E> {
        Ok(())
    }
}

/// Тело ответа с жёстким пределом: неограниченный ответ не должен съесть память.
fn read_limited(resp: reqwest::blocking::Response) -> Result<Vec<u8>> {
    if let Some(len) = resp.content_length()
        && len > MAX_BODY as u64
    {
        bail!("ответ {len} байт превышает предел {MAX_BODY}");
    }
    let mut buf = Vec::new();
    resp.take(MAX_BODY as u64 + 1)
        .read_to_end(&mut buf)
        .map_err(|e| anyhow!("чтение ответа: {e}"))?;
    if buf.len() > MAX_BODY {
        bail!("ответ превышает предел {MAX_BODY} байт");
    }
    Ok(buf)
}

// ---------------------------------------------------------------------------
// Перенос значений Lua <-> JSON без молчаливой потери точности
// ---------------------------------------------------------------------------

/// `mlua::Error` не `Send + Sync`: переносим его в `anyhow` текстом.
trait LuaCtx<T> {
    fn lua(self) -> Result<T>;
}

impl<T> LuaCtx<T> for mlua::Result<T> {
    fn lua(self) -> Result<T> {
        self.map_err(|e| anyhow!("{e}"))
    }
}

/// Носитель числа, которое не представимо точно ни целым Lua, ни `f64`
/// (большое целое, длинное десятичное). Значение хранится как исходный
/// литерал JSON: в Lua его видно через `tostring`, а `api:emit` возвращает
/// его в нагрузку без округления.
#[derive(Clone, Debug, PartialEq)]
struct Exact(Number);

impl UserData for Exact {
    fn add_methods<M: UserDataMethods<Self>>(m: &mut M) {
        m.add_meta_method(mlua::MetaMethod::ToString, |_, this, ()| {
            Ok(this.0.to_string())
        });
        m.add_meta_method(mlua::MetaMethod::Eq, |_, this, other: mlua::AnyUserData| {
            Ok(other
                .borrow::<Exact>()
                .map(|o| *this == *o)
                .unwrap_or(false))
        });
    }
}

/// Точное ли представление числа даёт `f64`. Сравниваем литерал с тем, что
/// вернётся обратно через `Number::from_f64`: иначе `1e+19` подменило бы
/// исходное целое. Целое вне диапазона `i64` всегда идёт носителем.
fn exact_f64(lit: &str) -> Option<f64> {
    if !lit.contains(['.', 'e', 'E']) {
        return None;
    }
    let f = lit.parse::<f64>().ok()?;
    (Number::from_f64(f)?.to_string() == lit).then_some(f)
}

/// JSON -> Lua. Целое остаётся целым Lua 5.4 (64 бита), точное десятичное —
/// числом `f64` только если литерал воспроизводится без потерь, иначе числовым
/// носителем [`Exact`]. Молча округлять или подменять число строкой нельзя.
fn to_lua(lua: &Lua, v: &Value, depth: u32) -> Result<LV> {
    if depth > MAX_DEPTH {
        bail!("ответ вложен глубже {MAX_DEPTH} уровней");
    }
    Ok(match v {
        Value::Null => lua.null(),
        Value::Bool(b) => LV::Boolean(*b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => LV::Integer(i),
            None => match exact_f64(&n.to_string()) {
                Some(f) => LV::Number(f),
                None => LV::UserData(lua.create_userdata(Exact(n.clone())).lua()?),
            },
        },
        Value::String(s) => LV::String(lua.create_string(s).lua()?),
        Value::Array(a) => {
            let t = lua.create_table().lua()?;
            for (i, x) in a.iter().enumerate() {
                t.raw_set(i + 1, to_lua(lua, x, depth + 1)?).lua()?;
            }
            t.set_metatable(Some(lua.array_metatable()));
            LV::Table(t)
        }
        Value::Object(o) => {
            let t = lua.create_table().lua()?;
            for (k, x) in o {
                t.raw_set(k.as_str(), to_lua(lua, x, depth + 1)?).lua()?;
            }
            LV::Table(t)
        }
    })
}

/// Lua -> JSON. `api.null` даёт явный `null`, пустая таблица с меткой массива
/// остаётся пустым массивом, прочая пустая таблица — объектом. Смешанная или
/// разреженная таблица и негодный ключ отклоняются: молча терять поля нельзя.
fn to_json(lua: &Lua, v: &LV, depth: u32) -> Result<Value> {
    if depth > MAX_DEPTH {
        bail!("значение вложено глубже {MAX_DEPTH} уровней");
    }
    if *v == lua.null() {
        return Ok(Value::Null);
    }
    Ok(match v {
        LV::Nil => Value::Null,
        LV::Boolean(b) => Value::Bool(*b),
        LV::Integer(i) => Value::from(*i),
        LV::Number(f) => Number::from_f64(*f)
            .map(Value::Number)
            .ok_or_else(|| anyhow!("число {f} не представимо в JSON"))?,
        LV::String(s) => Value::String(s.to_str().lua()?.to_string()),
        LV::UserData(ud) => match ud.borrow::<Exact>() {
            Ok(e) => Value::Number(e.0.clone()),
            Err(_) => bail!("значение userdata не переносится в JSON"),
        },
        LV::Table(t) => table_to_json(lua, t, depth)?,
        other => bail!("значение типа {} не переносится в JSON", other.type_name()),
    })
}

fn table_to_json(lua: &Lua, t: &Table, depth: u32) -> Result<Value> {
    let marked = t
        .metatable()
        .map(|mt| mt == lua.array_metatable())
        .unwrap_or(false);
    let mut items: Vec<(i64, LV)> = Vec::new();
    let mut fields: Map<String, Value> = Map::new();
    for pair in t.clone().pairs::<LV, LV>() {
        let (k, x) = pair.lua()?;
        match k {
            LV::Integer(i) => items.push((i, x)),
            // Целое, записанное как 1.0, Lua отдаёт числом: принимаем только точное.
            LV::Number(f) if f.fract() == 0.0 && f.abs() < 9e15 => items.push((f as i64, x)),
            LV::String(s) => {
                fields.insert(s.to_str().lua()?.to_string(), to_json(lua, &x, depth + 1)?);
            }
            other => bail!(
                "ключ таблицы должен быть строкой или целым, получено {}",
                other.type_name()
            ),
        }
    }
    // Строковые поля рядом с массивом (в том числе пустым, но помеченным)
    // при переносе в JSON потерялись бы молча.
    if (marked || !items.is_empty()) && !fields.is_empty() {
        bail!("смешанная таблица: числовые и строковые ключи вместе теряют поля");
    }
    if marked || !items.is_empty() {
        items.sort_by_key(|(i, _)| *i);
        if items
            .iter()
            .enumerate()
            .any(|(n, (i, _))| *i != n as i64 + 1)
        {
            bail!("разреженная таблица: ключи должны идти подряд с 1");
        }
        let mut out = Vec::with_capacity(items.len());
        for (_, x) in &items {
            out.push(to_json(lua, x, depth + 1)?);
        }
        return Ok(Value::Array(out));
    }
    Ok(Value::Object(fields))
}

// ---------------------------------------------------------------------------
// Приём строк
// ---------------------------------------------------------------------------

/// Состояние одного опроса. Строка уходит обработчику сразу, все строки
/// целиком нигде не хранятся.
struct Emitter<'a> {
    sink: &'a mut dyn PageSink,
    h: Option<Revision>,
    /// Обработчик попросил остановиться: окно не дочитано, но это не ошибка.
    stopped: bool,
    /// Первая ошибка опроса. Её не отменяет ни `pcall`, ни успешный возврат.
    fatal: Option<anyhow::Error>,
}

impl Emitter<'_> {
    fn accept(&mut self, rec: Record) -> Result<Flow> {
        self.h = Some(Revision::max_of(self.h.take(), rec.revision.clone())?);
        self.sink.page(vec![rec])
    }
}

/// Ключ состояния из таблицы Lua без разбора остальной нагрузки.
fn pair_from_table(lua: &Lua, t: &Table) -> Result<Pair> {
    let field = |name: &str| -> Result<Value> {
        let v: LV = t.raw_get(name).lua()?;
        if matches!(v, LV::Nil) {
            bail!("запись без обязательного поля `{name}`");
        }
        to_json(lua, &v, 0)
    };
    let id = Id::parse(&field(F_ID)?)?;
    let revision = Revision::parse(&field(F_REVISION)?)?;
    Ok(Pair::new(id, revision))
}

/// Повтор известной пары: нагрузку не переносим, движок считает его в `repeated`.
fn repeat(pair: Pair) -> Record {
    Record {
        id: pair.id,
        revision: pair.revision,
        fields: Map::new(),
        version_hint: None,
        deleted: false,
        duplicate_field: None,
    }
}

/// Запомнить первую причину и прервать callback. Даже если Lua поймает ошибку,
/// опрос останется неполным: признак хранится вне Lua.
fn fail(st: &RefCell<Emitter<'_>>, e: anyhow::Error) -> mlua::Error {
    let text = format!("{e:#}");
    let mut s = st.borrow_mut();
    if s.fatal.is_none() {
        s.fatal = Some(e);
    }
    mlua::Error::runtime(text)
}

/// После остановки или ошибки ни запросов, ни выдачи строк больше нет —
/// даже если callback проглотил причину через `pcall`.
fn guard(st: &RefCell<Emitter<'_>>) -> mlua::Result<()> {
    let s = st.borrow();
    if let Some(e) = &s.fatal {
        return Err(mlua::Error::runtime(format!("опрос прерван: {e:#}")));
    }
    if s.stopped {
        return Err(mlua::Error::runtime(STOP));
    }
    Ok(())
}

impl Source for ConnectorSource {
    fn label(&self) -> String {
        format!("connector {} -> {}", self.conn, self.entry)
    }

    fn window_scope(&self) -> WindowScope {
        WindowScope::All
    }

    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan> {
        // H произвольного API заранее неизвестна: окно не ограничивается,
        // фактическая граница считается по ходу чтения.
        revision_plan(&Mode::Full, prev, None, None)
    }

    fn read(&mut self, _plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        let this: &ConnectorSource = self;
        let lua = crate::config::sandbox()?;
        let jobs: Table = lua
            .load(&self.script)
            .set_name(format!("connector {}", self.entry))
            .eval()
            .map_err(|e| anyhow!("конфигурация входа `{}`: {e}", self.entry))?;
        let spec: Table = jobs
            .get(self.entry.as_str())
            .map_err(|e| anyhow!("вход `{}` не найден в конфигурации: {e}", self.entry))?;
        let callback: Function = spec
            .raw_get("_callback")
            .map_err(|e| anyhow!("вход `{}`: нет функции коннектора: {e}", self.entry))?;

        let st = &RefCell::new(Emitter {
            sink,
            h: None,
            stopped: false,
            fatal: None,
        });
        let read = self.read;

        let run = lua.scope(|scope| {
            let api = lua.create_table()?;
            api.raw_set("null", lua.null())?;
            // Подсказка размера страницы: сколько строк просить у API за раз.
            api.raw_set("read", read as i64)?;

            for (name, method) in [("get", "GET"), ("post", "POST")] {
                let f = scope.create_function(
                    move |lua, (_api, path, arg): (LV, LV, Option<LV>)| {
                        // Проверку прерывания делаем раньше разбора аргументов:
                        // иначе ошибка преобразования ушла бы мимо `fail`.
                        guard(st)?;
                        let path = match &path {
                            LV::String(s) => s
                                .to_str()
                                .map(|s| s.to_string())
                                .map_err(|_| anyhow!("путь запроса не является строкой UTF-8")),
                            other => Err(anyhow!(
                                "первый аргумент api:{name} — путь строкой, получено {}",
                                other.type_name()
                            )),
                        };
                        let path = path.map_err(|e| fail(st, e))?;
                        let arg = match arg {
                            None | Some(LV::Nil) => None,
                            // Негодный аргумент — такая же причина отказа, как сбой сети.
                            Some(v) => Some(
                                to_json(lua, &v, 0)
                                    .map_err(|e| fail(st, e.context(format!("api:{name}"))))?,
                            ),
                        };
                        let body = this.request(method, &path, arg).map_err(|e| fail(st, e))?;
                        to_lua(lua, &body, 0).map_err(|e| fail(st, e))
                    },
                )?;
                api.raw_set(name, f)?;
            }

            let emit = scope.create_function(move |lua, (_api, row): (LV, LV)| {
                guard(st)?;
                let rec = match &row {
                    LV::String(s) => Record::from_bytes(s.as_bytes().as_ref()),
                    LV::Table(t) => pair_from_table(lua, t).and_then(|pair| {
                        // Известную пару отдаём без нагрузки: её разбор мог бы
                        // упасть на значении, которое движку уже не нужно.
                        if st.borrow().sink.known(&pair) {
                            Ok(repeat(pair))
                        } else {
                            to_json(lua, &row, 0).and_then(Record::from_json)
                        }
                    }),
                    other => Err(anyhow!(
                        "строка должна быть таблицей или текстом JSON, получено {}",
                        other.type_name()
                    )),
                };
                let rec = rec.map_err(|e| fail(st, e.context("api:emit")))?;
                // Строка уходит обработчику сразу: ждать конца callback нельзя.
                let out = st.borrow_mut().accept(rec);
                match out {
                    Ok(Flow::Continue) => Ok(()),
                    Ok(Flow::Stop) => {
                        st.borrow_mut().stopped = true;
                        Err(mlua::Error::runtime(STOP))
                    }
                    Err(e) => Err(fail(st, e)),
                }
            })?;
            api.raw_set("emit", emit)?;
            callback.call::<()>(api)
        });

        // Ошибка Lua — только причина: окончательный исход хранится вне Lua.
        let lua_err = run.err().map(|e| anyhow!("{e}"));
        let mut s = st.borrow_mut();
        if let Some(e) = s.fatal.take() {
            return Err(e).context(format!("вход `{}`: опрос не завершён", self.entry));
        }
        if !s.stopped
            && let Some(e) = lua_err
        {
            return Err(e).context(format!("вход `{}`: callback прерван", self.entry));
        }
        Ok(Bounds {
            b: s.h.clone(),
            h: s.h.clone(),
            offsets: Default::default(),
            // Остановка обработчика означает: окно не дочитано.
            complete: !s.stopped,
        })
    }
}

// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn lua() -> Lua {
        crate::config::sandbox().expect("песочница Lua")
    }

    /// JSON -> Lua -> JSON без изменения литералов.
    fn round(src: &str) -> String {
        let lua = lua();
        let v: Value = serde_json::from_str(src).expect("исходный JSON");
        let lv = to_lua(&lua, &v, 0).expect("перенос в Lua");
        to_json(&lua, &lv, 0).expect("перенос из Lua").to_string()
    }

    #[test]
    fn числа_переносятся_без_потери_точности() {
        // 2^53+1 и предел i64 остаются целыми
        assert_eq!(
            round(r#"{"a":9007199254740993}"#),
            r#"{"a":9007199254740993}"#
        );
        assert_eq!(
            round(r#"{"a":-9223372036854775808}"#),
            r#"{"a":-9223372036854775808}"#
        );
        // Большое беззнаковое и длинное десятичное идут носителем Exact
        assert_eq!(
            round(r#"{"a":18446744073709551615}"#),
            r#"{"a":18446744073709551615}"#
        );
        assert_eq!(round(r#"{"a":150.00}"#), r#"{"a":150.00}"#);
        assert_eq!(
            round(r#"{"a":0.1000000000000000055511151231257827}"#),
            r#"{"a":0.1000000000000000055511151231257827}"#
        );
        // Обычный f64 остаётся числом Lua
        assert_eq!(round(r#"{"a":1.5}"#), r#"{"a":1.5}"#);
        // Целое вне i64 не превращается в 1e+19
        assert_eq!(round("10000000000000000000"), "10000000000000000000");
        assert_eq!(round("1e+19"), "1e+19");
    }

    /// Ключ состояния снимается до разбора нагрузки: негодное поле повтора
    /// не мешает узнать пару.
    #[test]
    fn повтор_ключа_состояния_в_ответе_отклоняется() {
        let scan = |src: &str| serde_json::from_str::<Scan>(src).map(|_| ());
        // Повтор в объекте любого уровня вложенности
        assert!(scan(r#"[{"id":1,"revision":2,"id":3}]"#).is_err());
        assert!(scan(r#"{"a":{"b":[{"revision":1,"revision":2}]}}"#).is_err());
        // Одноимённые ключи в разных объектах — норма
        assert!(scan(r#"[{"id":1,"revision":2},{"id":2,"revision":3}]"#).is_ok());
        assert!(scan(r#"{"id":1,"nested":{"id":2,"revision":3},"revision":4}"#).is_ok());
        // Прочие повторы и числа без потери точности проходят
        assert!(scan(r#"{"a":1,"a":2}"#).is_ok());
        assert!(scan("10000000000000000000").is_ok());
        assert!(scan(r#"{"id":1,"amount":10000000000000000000,"tags":[],"x":null}"#).is_ok());
    }

    #[test]
    fn ключ_состояния_снимается_без_разбора_нагрузки() {
        let lua = lua();
        let t: Table = lua
            .load("return {id = 1, revision = 10, bad = function() end}")
            .eval()
            .unwrap();
        let pair = pair_from_table(&lua, &t).expect("пара читается");
        assert_eq!(pair, Pair::new(Id::Int(1), Revision::Int(10)));
        // Нагрузка той же таблицы не переносится в JSON.
        assert!(to_json(&lua, &LV::Table(t), 0).is_err());

        let t: Table = lua.load("return {revision = 10}").eval().unwrap();
        let e = pair_from_table(&lua, &t).unwrap_err().to_string();
        assert!(e.contains("`id`"), "{e}");
    }

    #[test]
    fn большое_число_видно_в_lua_как_точный_литерал() {
        let lua = lua();
        let v: Value = serde_json::from_str("18446744073709551615").unwrap();
        let lv = to_lua(&lua, &v, 0).unwrap();
        assert!(matches!(lv, LV::UserData(_)), "ожидался носитель Exact");
        lua.globals().set("x", lv).unwrap();
        let s: String = lua.load("return tostring(x)").eval().unwrap();
        assert_eq!(s, "18446744073709551615");
    }

    #[test]
    fn null_пустой_массив_и_пустой_объект_различимы() {
        // Порядок ключей объекта в Lua не определён: сверяем значения.
        let back: Value = serde_json::from_str(&round(r#"{"a":null,"b":[],"c":{}}"#)).unwrap();
        assert_eq!(back["a"], Value::Null);
        assert_eq!(back["b"].to_string(), "[]");
        assert_eq!(back["c"].to_string(), "{}");
        assert_eq!(round(r#"[[ "a",1],["b",2]]"#), r#"[["a",1],["b",2]]"#);
    }

    #[test]
    fn смешанные_разреженные_и_негодные_таблицы_отклоняются() {
        let lua = lua();
        let bad = |src: &str, needle: &str| {
            let v: LV = lua.load(src).eval().expect("значение Lua");
            let e = to_json(&lua, &v, 0)
                .expect_err("ожидалась ошибка")
                .to_string();
            assert!(e.contains(needle), "в сообщении нет {needle:?}: {e}");
        };
        bad("return {1, 2, a = 3}", "смешанная");
        // пустой массив ответа с дописанным полем тоже теряет данные
        let marked: LV = to_lua(&lua, &serde_json::json!([]), 0).unwrap();
        if let LV::Table(t) = &marked {
            t.raw_set("note", "x").unwrap();
        }
        let e = to_json(&lua, &marked, 0).unwrap_err().to_string();
        assert!(e.contains("смешанная"), "{e}");
        bad("return {[1] = 'a', [3] = 'c'}", "разреженная");
        bad("return {[true] = 1}", "ключ таблицы");
        bad("return {[1.5] = 1}", "ключ таблицы");
        // обычный объект и обычный массив принимаются
        let v: LV = lua.load("return {a = 1, b = 'x'}").eval().unwrap();
        let obj = to_json(&lua, &v, 0).unwrap();
        assert_eq!(obj["a"], Value::from(1));
        assert_eq!(obj["b"], Value::from("x"));
        let v: LV = lua.load("return {1, 2}").eval().unwrap();
        assert_eq!(to_json(&lua, &v, 0).unwrap().to_string(), "[1,2]");
    }

    #[test]
    fn путь_остаётся_внутри_префикса_подключения() {
        let base = reqwest::Url::parse("http://127.0.0.1:8080/api").unwrap();
        assert_eq!(
            join(&base, "/orders").unwrap().as_str(),
            "http://127.0.0.1:8080/api/orders"
        );
        for bad in [
            "orders",
            "//evil.example",
            "http://evil.example/orders",
            "/../secret",
            "/orders?page=1",
            "/orders#x",
        ] {
            assert!(join(&base, bad).is_err(), "путь {bad} должен быть отклонён");
        }
    }

    #[test]
    fn базовый_адрес_проверяется() {
        assert!(check_base("shop", "http://127.0.0.1:9/api", None).is_ok());
        // токен по открытому http — только на петлевой адрес
        assert!(check_base("shop", "http://127.0.0.1:9/api", Some("t")).is_ok());
        assert!(check_base("shop", "http://localhost:9", Some("t")).is_ok());
        assert!(check_base("shop", "https://api.example", Some("t")).is_ok());
        for bad in [
            "http://api.example",     // токен по открытому http
            "http://u:p@127.0.0.1:9", // логин и пароль
            "http://127.0.0.1:9/?a=1",
            "http://127.0.0.1:9/#x",
            "ftp://127.0.0.1:9",
            "не адрес",
        ] {
            assert!(
                check_base("shop", bad, Some("t")).is_err(),
                "адрес {bad} должен быть отклонён"
            );
        }
    }
}

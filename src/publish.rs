//! Публикация готового черновика батча через TypeQL Server.
//!
//! Отдельная операция: загрузчик передаёт уже завершённый неизменяемый манифест,
//! проверяется готовность сервера, затем выполняется ровно один
//! `POST /api/v1/batches/publish`. Повтор допустим только после сверенного
//! первого `200 published` и только байт в байт тем же телом.
//!
//! По умолчанию ответ синхронный: годится и старый сервер. С `respond_async`
//! к тому же POST добавляется `Prefer: respond-async`, и сервер вправе
//! ответить `202` с идентификатором операции — тогда её исход дочитывается
//! опросом по фиксированному адресу. Новых POST при этом не возникает.
//!
//! Локальное состояние, планировщик и прочие команды не затрагиваются.
//!
//! Разделение вывода: при успехе наружу идёт только проверенная квитанция
//! сервера, она по контракту содержит `batch_id`, номера версий и `content_hash`
//! — это и есть результат для дальнейшей обработки. В диагностику ошибок
//! не попадает ничего из данных: ни токен, ни путь к манифесту, ни тело ответа,
//! ни сообщения сервера, ни значения полей.

pub mod transport;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::io::Read as _;
use std::path::Path;
use std::time::{Duration, Instant};
use transport::MAX_BYTES;

/// Имя переменной окружения с токеном загрузчика. Значение не печатается.
pub const TOKEN_ENV: &str = "TYPEQL_SYNC_LOADER_TOKEN";
/// Границы таймаута в секундах.
pub const MIN_TIMEOUT: u64 = 1;
pub const MAX_TIMEOUT: u64 = 600;
pub const DEFAULT_TIMEOUT: u64 = 600;

/// Вид поставки по контракту входа.
#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Snapshot,
    Delta,
}

/// Часть манифеста: номер версии, формат и ожидаемое число строк.
#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Part {
    pub version: i64,
    pub schema_version: i64,
    pub expected_rows: i64,
}

/// Готовый неизменяемый манифест поставки.
#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub source: String,
    pub generation: String,
    pub batch_id: i64,
    pub kind: Kind,
    /// По умолчанию ложно: обычная поставка не ломает потребителей.
    #[serde(default)]
    pub breaking: bool,
    pub parts: Vec<Part>,
}

/// Часть серверной квитанции: фактические строки и хэш считает сервер.
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
pub struct ReceiptPart {
    pub version: i64,
    pub schema_version: i64,
    pub rows: i64,
    pub content_hash: String,
}

/// Полная квитанция успешной публикации.
#[derive(Deserialize, Serialize, Clone, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub status: String,
    pub source: String,
    pub generation: String,
    pub batch_id: i64,
    pub kind: Kind,
    pub breaking: bool,
    /// Время фиксации сервером. По контракту это строка, не число.
    pub published_at: String,
    /// Сумма физических строк всех частей: может превысить i64.
    pub rows: u64,
    pub parts: Vec<ReceiptPart>,
}

/// Промежуточный ответ `202`: операция принята, исход ещё не определён.
///
/// Обязательны только `status` и `operation_id`; прочие поля сервера
/// игнорируются. Повтор самих `status` и `operation_id` отвергает serde.
#[derive(Deserialize, Debug)]
struct Accepted {
    status: String,
    operation_id: String,
}

/// Параметры одной публикации.
pub struct Options<'a> {
    pub port: u16,
    pub manifest: &'a Path,
    /// Общий срок команды в асинхронном режиме, иначе предел одного запроса.
    pub timeout: Duration,
    /// Точный повтор того же запроса после сверенного первого успеха.
    pub check_replay: bool,
    /// Разрешить серверу ответить `202` и дочитать исход опросом.
    pub respond_async: bool,
}

/// Строка хода работы в stderr: только счётчики и постоянные слова.
///
/// Вывод не влияет на публикацию: ошибка записи молча игнорируется,
/// иначе отказ терминала мог бы оборвать уже начатую поставку.
fn note(progress: bool, line: &str) {
    if progress {
        use std::io::Write as _;
        let mut err = std::io::stderr().lock();
        let _ = writeln!(err, "{line}");
        let _ = err.flush();
    }
}

/// Непустая строка без краевых пробелов и управляющих символов.
fn check_text(value: &str, name: &str) -> Result<()> {
    if value.is_empty() || value.trim() != value {
        bail!("поле {name}: ожидается непустая строка без краевых пробелов");
    }
    if value
        .chars()
        .any(|c| (c as u32) < 0x20 || ((c as u32) >= 0x7F && (c as u32) <= 0x9F))
    {
        bail!("поле {name}: недопустимый управляющий символ");
    }
    Ok(())
}

/// Строчный hex ровно из 64 символов.
fn is_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Проверяет исходную форму JSON до типизированного разбора.
///
/// Serde принимает структуру из позиционного массива, а unit-вариант
/// перечисления — из объекта вида `{"delta": null}`. Сервер требует иного:
/// корень — объект, `kind` — строка, `parts` — массив объектов. Без этой
/// проверки неверный файл мог бы незаметно стать валидной публикацией после
/// повторной сериализации.
fn check_object(raw: &[u8], what: &str) -> Result<serde_json::Map<String, serde_json::Value>> {
    let value: serde_json::Value = match serde_json::from_slice(raw) {
        Ok(value) => value,
        Err(_) => bail!("{what}: не является корректным JSON"),
    };
    match value {
        serde_json::Value::Object(object) => Ok(object),
        _ => bail!("{what}: ожидается объект JSON"),
    }
}

/// Форма манифеста и квитанции: объект, строковый `kind`, массив объектов.
fn check_shape(raw: &[u8], what: &str) -> Result<()> {
    let object = check_object(raw, what)?;
    match object.get("kind") {
        Some(kind) if kind.is_string() => {}
        _ => bail!("{what}: поле kind должно быть строкой"),
    }
    match object.get("parts") {
        Some(serde_json::Value::Array(parts)) => {
            if !parts.iter().all(serde_json::Value::is_object) {
                bail!("{what}: каждая часть должна быть объектом JSON");
            }
        }
        _ => bail!("{what}: поле parts должно быть массивом"),
    }
    Ok(())
}

/// Наименьшая длина токена по требованию сервера.
const MIN_TOKEN: usize = 32;

/// Токен пригоден для заголовка: печатаемый ASCII без пробелов и CR/LF.
///
/// Сервер требует не меньше 32 видимых ASCII, поэтому короткий токен
/// отклоняется до отправки. Само значение никуда не выводится.
fn token_from_env() -> Result<String> {
    let token = std::env::var(TOKEN_ENV).unwrap_or_default();
    if token.is_empty() {
        bail!("не задан {TOKEN_ENV} в окружении");
    }
    if !token.bytes().all(|b| (0x21..=0x7E).contains(&b)) {
        bail!("{TOKEN_ENV} содержит недопустимые символы");
    }
    if token.len() < MIN_TOKEN {
        bail!("{TOKEN_ENV} короче {MIN_TOKEN} символов");
    }
    Ok(token)
}

/// Проверяет таймаут в секундах по допустимым границам.
pub fn check_timeout(seconds: u64) -> Result<Duration> {
    if !(MIN_TIMEOUT..=MAX_TIMEOUT).contains(&seconds) {
        bail!("таймаут: ожидается целое от {MIN_TIMEOUT} до {MAX_TIMEOUT} секунд");
    }
    Ok(Duration::from_secs(seconds))
}

/// Проверяет параметры вызова независимо от способа их получения.
fn check_options(options: &Options<'_>) -> Result<()> {
    if options.port < 1 {
        bail!("порт: ожидается значение от 1 до 65535");
    }
    if options.timeout < Duration::from_secs(MIN_TIMEOUT)
        || options.timeout > Duration::from_secs(MAX_TIMEOUT)
    {
        bail!("таймаут: ожидается от {MIN_TIMEOUT} до {MAX_TIMEOUT} секунд");
    }
    Ok(())
}

/// Читает и строго проверяет манифест. Путь в диагностику не попадает.
pub fn load_manifest(path: &Path) -> Result<Manifest> {
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(_) => bail!("манифест: файл недоступен для чтения"),
    };
    let mut raw = Vec::new();
    if (&mut file)
        .take(MAX_BYTES + 1)
        .read_to_end(&mut raw)
        .is_err()
    {
        bail!("манифест: файл недоступен для чтения");
    }
    if raw.len() as u64 > MAX_BYTES {
        bail!("манифест: превышен допустимый размер");
    }
    check_shape(&raw, "манифест")?;
    // Сообщение serde не показываем: в нём могут быть значения полей.
    let manifest: Manifest = match serde_json::from_slice(&raw) {
        Ok(manifest) => manifest,
        Err(_) => bail!("манифест: набор полей или типы не соответствуют контракту"),
    };
    check_manifest(&manifest)?;
    Ok(manifest)
}

/// Проверяет значения манифеста по контракту публикации.
pub fn check_manifest(manifest: &Manifest) -> Result<()> {
    check_text(&manifest.source, "source")?;
    check_text(&manifest.generation, "generation")?;
    if manifest.batch_id < 1 {
        bail!("поле batch_id: ожидается положительное целое");
    }
    if manifest.parts.is_empty() {
        bail!("поле parts: ожидается непустой список частей");
    }
    let mut previous: Option<i64> = None;
    let mut total: u64 = 0;
    for part in &manifest.parts {
        if part.version < 0 {
            bail!("поле version: ожидается неотрицательное целое");
        }
        if previous.is_some_and(|p| part.version <= p) {
            bail!("поле parts: версии должны строго возрастать без повторов");
        }
        previous = Some(part.version);
        if part.schema_version < 1 {
            bail!("поле schema_version: ожидается положительное целое");
        }
        if part.expected_rows < 0 {
            bail!("поле expected_rows: ожидается неотрицательное целое");
        }
        total = match total.checked_add(part.expected_rows as u64) {
            Some(sum) => sum,
            None => bail!("поле parts: сумма ожидаемых строк вне допустимых границ"),
        };
    }
    Ok(())
}

/// Полная сверка квитанции с манифестом. Возвращает сумму строк.
pub fn check_receipt(receipt: &Receipt, manifest: &Manifest) -> Result<u64> {
    if receipt.status != "published" {
        bail!("квитанция: статус не published");
    }
    if receipt.source != manifest.source
        || receipt.generation != manifest.generation
        || receipt.kind != manifest.kind
    {
        bail!("квитанция: поля поставки не совпадают с манифестом");
    }
    if receipt.batch_id != manifest.batch_id {
        bail!("квитанция: поле batch_id не совпадает с манифестом");
    }
    if receipt.breaking != manifest.breaking {
        bail!("квитанция: поле breaking не совпадает с манифестом");
    }
    check_text(&receipt.published_at, "published_at")?;
    if receipt.parts.len() != manifest.parts.len() {
        bail!("квитанция: число частей не совпадает с манифестом");
    }
    let mut total: u64 = 0;
    for (expected, part) in manifest.parts.iter().zip(&receipt.parts) {
        if part.version != expected.version {
            bail!("квитанция: номер версии части не совпадает");
        }
        if part.schema_version != expected.schema_version {
            bail!("квитанция: номер формата части не совпадает");
        }
        if part.rows < 0 || part.rows != expected.expected_rows {
            bail!("квитанция: число строк части не совпадает с ожидаемым");
        }
        if !is_hex64(&part.content_hash) {
            bail!("квитанция: content_hash части не является 64 hex в нижнем регистре");
        }
        total = match total.checked_add(part.rows as u64) {
            Some(sum) => sum,
            None => bail!("квитанция: сумма строк вне допустимых границ"),
        };
    }
    if receipt.rows != total {
        bail!("квитанция: сумма строк не совпадает с суммой частей");
    }
    Ok(total)
}

/// Разбирает тело ответа: сначала исходная форма, затем строгие типы.
fn parse_receipt(raw: &[u8], what: &str) -> Result<Receipt> {
    if raw.len() as u64 > MAX_BYTES {
        bail!("{what}: превышен допустимый размер");
    }
    check_shape(raw, what)?;
    // Повторы ключей и лишние поля отвергает строгий разбор в структуру.
    match serde_json::from_slice(raw) {
        Ok(receipt) => Ok(receipt),
        Err(_) => bail!("{what}: набор полей или типы не соответствуют контракту"),
    }
}

/// Разбирает тело `202`: строго объект с известными полями.
fn parse_accepted(raw: &[u8]) -> Result<Accepted> {
    check_object(raw, "ответ 202")?;
    let accepted: Accepted = match serde_json::from_slice(raw) {
        Ok(accepted) => accepted,
        Err(_) => bail!("ответ 202: набор полей или типы не соответствуют контракту"),
    };
    if !matches!(accepted.status.as_str(), "queued" | "checking") {
        bail!("ответ 202: неизвестный статус операции");
    }
    transport::check_id(&accepted.operation_id)?;
    Ok(accepted)
}

/// Одна операция публикации: её идентификатор не меняется.
///
/// Поскольку Location строго выводится из идентификатора, отдельно хранить
/// адрес незачем: совпадение идентификатора задаёт и совпадение адреса.
#[derive(Default)]
struct Session {
    id: Option<String>,
    /// Краткий ход работы в stderr.
    progress: bool,
}

impl Session {
    /// Принимает `202`: прежний идентификатор, допустимый статус и Location.
    ///
    /// Location обязателен на каждом `202`, включая ответы на GET.
    fn accept(&mut self, reply: &transport::Reply) -> Result<String> {
        let accepted = parse_accepted(&reply.body)?;
        if self
            .id
            .as_deref()
            .is_some_and(|id| id != accepted.operation_id.as_str())
        {
            bail!("операция: идентификатор изменился");
        }
        let Some(location) = &reply.location else {
            bail!("операция: ответ 202 без заголовка Location");
        };
        transport::check_location(location, &accepted.operation_id)?;
        self.id = Some(accepted.operation_id.clone());
        Ok(accepted.operation_id)
    }
}

/// Публикует готовый манифест и возвращает проверенную квитанцию.
///
/// Переиспользуется из библиотеки: собственного состояния не ведёт,
/// локальные файлы кроме манифеста не трогает.
pub fn publish(options: &Options<'_>) -> Result<Receipt> {
    publish_with_progress(options, false)
}

/// То же самое с кратким ходом работы в stderr.
///
/// Ход работы — параметр вызова, а не поле `Options`: прежние struct literal
/// у пользователей библиотеки остаются рабочими.
pub fn publish_with_progress(options: &Options<'_>, progress: bool) -> Result<Receipt> {
    check_options(options)?;
    let token = token_from_env()?;
    let manifest = load_manifest(options.manifest)?;
    // Тело готовится один раз и повторяется без изменений.
    let body = serde_json::to_vec(&manifest)?;
    if body.len() as u64 > MAX_BYTES {
        bail!("манифест: превышен допустимый размер");
    }
    // Общий срок асинхронного режима включает готовность, опрос и повтор.
    let http = transport::Http::new(options.port, token, options.timeout, options.respond_async)?;
    let outcome = network(&http, options, &manifest, &body, progress);
    // Итог сетевого этапа сообщается и при успехе, и при ошибке.
    note(
        progress,
        &format!(
            "typeql-sync poll_get={} replay_post={}",
            http.polls(),
            // Первый POST не является проверочным повтором.
            http.posts().saturating_sub(1)
        ),
    );
    outcome
}

/// Сетевой этап: готовность, публикация и необязательный сверочный повтор.
fn network(
    http: &transport::Http,
    options: &Options<'_>,
    manifest: &Manifest,
    body: &[u8],
    progress: bool,
) -> Result<Receipt> {
    http.ready()?;
    // Ход работы живёт вместе с операцией, а не в параметрах публикации.
    let mut session = Session {
        progress,
        ..Session::default()
    };
    let first = attempt(http, options, manifest, body, &mut session, false)?;
    if options.check_replay {
        let repeat = attempt(http, options, manifest, body, &mut session, true)?;
        // Обе квитанции прошли строгий разбор, поэтому равенство типов
        // достаточно: дробное или булево значение сюда не доходит.
        if repeat != first {
            bail!(
                "повтор: квитанция отличается от первоначальной публикации; \
                 первый POST подтверждён как published"
            );
        }
    }
    Ok(first)
}

/// Общий разбор неуспешного кода для POST и для опроса операции.
///
/// `on_poll` важен: после принятого `202` отказ по `400`, `401` или `403`
/// на GET уже не доказывает, что публикации не было, — это неизвестный исход.
/// Окончательными на обоих путях остаются только `409` и `422`.
fn reject(status: u16, on_poll: bool, stage: &str, tail: &str) -> anyhow::Error {
    match status {
        409 => anyhow::anyhow!(
            "{stage}: 409 conflict, требуется разбор поколения, предшественника \
             и манифеста, автоповтор не выполняется{tail}"
        ),
        422 => anyhow::anyhow!(
            "{stage} отклонён, код 422, публикации этой попытки нет, \
             автоповтор не выполняется{tail}"
        ),
        400 | 401 | 403 if !on_poll => anyhow::anyhow!(
            "{stage} отклонён, код {status}, публикации этой попытки нет, \
             автоповтор не выполняется{tail}"
        ),
        _ => anyhow::anyhow!(
            "{stage}: исход неизвестен, код {status}, требуется сверка вручную{tail}"
        ),
    }
}

/// Одна отправка манифеста и, при `202`, дочитывание исхода опросом.
///
/// `after` отмечает повтор: его ошибки отделены от первой публикации.
fn attempt(
    http: &transport::Http,
    options: &Options<'_>,
    manifest: &Manifest,
    body: &[u8],
    session: &mut Session,
    after: bool,
) -> Result<Receipt> {
    let stage = if after {
        "повтор"
    } else {
        "публикация"
    };
    let tail = if after {
        "; первый POST подтверждён как published"
    } else {
        ", строки не менять"
    };
    let reply = match http.post(body, options.respond_async) {
        Ok(reply) => reply,
        Err(_) => bail!("{stage}: исход неизвестен, связь потеряна или истёк срок{tail}"),
    };
    match reply.status {
        200 => verify(&reply.body, manifest, stage, tail),
        202 if !options.respond_async => bail!(
            "{stage}: сервер ответил 202, требуется флаг --respond-async; \
             дальнейшие запросы не выполняются{tail}"
        ),
        202 => {
            let id = session
                .accept(&reply)
                .map_err(|problem| anyhow::anyhow!("{stage}: исход неизвестен, {problem}{tail}"))?;
            // Только первичный POST и только после полной проверки 202:
            // до первого GET, не для опроса и не для повтора.
            if !after {
                note(session.progress, "typeql-sync accepted=202");
            }
            poll(http, manifest, session, &id, stage, tail)
        }
        status => Err(reject(status, false, stage, tail)),
    }
}

/// Опрос операции до окончательного исхода. Новых POST не выполняет.
fn poll(
    http: &transport::Http,
    manifest: &Manifest,
    session: &mut Session,
    id: &str,
    stage: &str,
    tail: &str,
) -> Result<Receipt> {
    loop {
        let started = Instant::now();
        let reply = match http.operation(id) {
            Ok(reply) => reply,
            Err(_) => bail!("{stage}: исход неизвестен, связь потеряна или истёк срок{tail}"),
        };
        match reply.status {
            200 => return verify(&reply.body, manifest, stage, tail),
            // Негодный промежуточный 202 тоже не доказывает отсутствия
            // публикации: операция уже принята сервером.
            202 => {
                session.accept(&reply).map_err(|problem| {
                    anyhow::anyhow!("{stage}: исход неизвестен, {problem}{tail}")
                })?;
            }
            status => return Err(reject(status, true, stage, tail)),
        }
        // Сервер ответил сразу — выдержать паузу, чтобы не частить опросом.
        if http.pause(started.elapsed()).is_err() {
            bail!("{stage}: исход неизвестен, истёк общий срок{tail}");
        }
    }
}

/// Сверяет окончательный ответ `200` с манифестом.
fn verify(raw: &[u8], manifest: &Manifest, stage: &str, tail: &str) -> Result<Receipt> {
    match parse_receipt(raw, "квитанция").and_then(|receipt| {
        check_receipt(&receipt, manifest)?;
        Ok(receipt)
    }) {
        Ok(receipt) => Ok(receipt),
        Err(problem) => bail!(
            "{stage}: ответ 200 не прошёл сверку ({problem}); исход неизвестен, \
             дальнейшие запросы не выполняются{tail}"
        ),
    }
}

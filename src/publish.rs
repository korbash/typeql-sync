//! Публикация готового черновика батча через TypeQL Server.
//!
//! После проверки готовности отправляем неизменяемый манифест. Сверочный
//! повтор и восстановление потерянной операции передают те же байты.
//!
//! По умолчанию ответ синхронный. С `respond_async`
//! к тому же POST добавляется `Prefer: respond-async`, и сервер вправе
//! ответить `202` с идентификатором операции — тогда её исход дочитывается
//! опросом по фиксированному адресу.
//!
//! Локальное состояние, планировщик и прочие команды не затрагиваются.
//!
//! Разделение вывода: при успехе наружу идёт только проверенная квитанция
//! сервера, она по контракту содержит `batch_id`, число строк и общий `content_hash`
//! — это и есть результат для дальнейшей обработки. В диагностику ошибок
//! не попадает ничего из данных: ни токен, ни путь к манифесту, ни тело ответа,
//! ни сообщения сервера, ни значения полей.

pub mod transport;

pub use crate::protocol::*;
use anyhow::{Result, bail};
use serde::Deserialize;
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

/// Проверяет исходную форму JSON до типизированного разбора.
///
/// Serde допускает позиционные массивы. На проводе нужны объекты.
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

/// Форма манифеста и квитанции: объект, массив объектов.
fn check_shape(raw: &[u8], what: &str) -> Result<()> {
    let object = check_object(raw, what)?;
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
    if options.port < 1 && std::env::var_os("TYPEQL_SYNC_SERVER_URL").is_none() {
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

/// Разбирает тело ответа: сначала исходная форма, затем строгие типы.
fn parse_receipt(raw: &[u8], what: &str) -> Result<Receipt> {
    if raw.len() as u64 > MAX_BYTES {
        bail!("{what}: превышен допустимый размер");
    }
    check_object(raw, what)?;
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
    publish_checked(options, progress, None)
}

pub fn publish_checked(
    options: &Options<'_>,
    progress: bool,
    expected_hash: Option<&str>,
) -> Result<Receipt> {
    if expected_hash.is_some_and(|h| !crate::physical::is_content_hash(h)) {
        bail!("неверный --expected-hash")
    }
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
    let outcome = network(&http, options, &manifest, &body, progress, expected_hash);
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
    expected_hash: Option<&str>,
) -> Result<Receipt> {
    http.ready()?;
    // Ход работы живёт вместе с операцией, а не в параметрах публикации.
    let mut session = Session {
        progress,
        ..Session::default()
    };
    let first = attempt(http, options, manifest, body, &mut session, false)?;
    if expected_hash.is_some_and(|h| h != first.content_hash) {
        bail!("квитанция: content_hash не совпадает с ожидаемым, строки не менять")
    }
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
    let mut announced = false;
    loop {
        let reply = match http.post(body, options.respond_async) {
            Ok(reply) => reply,
            Err(_) => bail!("{stage}: исход неизвестен, связь потеряна или истёк срок{tail}"),
        };
        match reply.status {
            200 => return verify(&reply.body, manifest, stage, tail),
            202 if !options.respond_async => bail!(
                "{stage}: сервер ответил 202, требуется флаг --respond-async; \
             дальнейшие запросы не выполняются{tail}"
            ),
            202 => {
                let id = session.accept(&reply).map_err(|problem| {
                    anyhow::anyhow!("{stage}: исход неизвестен, {problem}{tail}")
                })?;
                // Только первичный POST и только после полной проверки 202:
                // до первого GET, не для опроса и не для повтора.
                if !after && !announced {
                    announced = true;
                    note(session.progress, "typeql-sync accepted=202");
                }
                if let Some(delay) = reply.retry_after {
                    http.wait(delay).map_err(|_| {
                        anyhow::anyhow!("{stage}: исход неизвестен, истёк общий срок{tail}")
                    })?;
                }
                if let Some(receipt) = poll(http, manifest, session, &id, stage, tail)? {
                    return Ok(receipt);
                }
                session.id = None;
                http.wait(Duration::from_secs(1))?;
            }
            422 if rejected(&reply.body, manifest).is_err() => {
                bail!("{stage}: исход неизвестен, повреждённый или чужой ответ 422{tail}")
            }
            status => return Err(reject(status, false, stage, tail)),
        }
    }
}

/// None — операция недоступна по сверённому адресу, повторяем прежний POST.
fn poll(
    http: &transport::Http,
    manifest: &Manifest,
    session: &mut Session,
    id: &str,
    stage: &str,
    tail: &str,
) -> Result<Option<Receipt>> {
    loop {
        let started = Instant::now();
        let reply = match http.operation(id) {
            Ok(reply) => reply,
            Err(_) => bail!("{stage}: исход неизвестен, связь потеряна или истёк срок{tail}"),
        };
        match reply.status {
            200 => return verify(&reply.body, manifest, stage, tail).map(Some),
            400 | 404 => return Ok(None),
            // Негодный промежуточный 202 тоже не доказывает отсутствия
            // публикации: операция уже принята сервером.
            202 => {
                session.accept(&reply).map_err(|problem| {
                    anyhow::anyhow!("{stage}: исход неизвестен, {problem}{tail}")
                })?;
            }
            422 if rejected(&reply.body, manifest).is_err() => {
                bail!("{stage}: исход неизвестен, повреждённый или чужой ответ 422{tail}")
            }
            status => return Err(reject(status, true, stage, tail)),
        }
        // Сервер ответил сразу — выдержать паузу, чтобы не частить опросом.
        if reply
            .retry_after
            .map_or_else(|| http.pause(started.elapsed()), |d| http.wait(d))
            .is_err()
        {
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

/// В примере 422 для поля (в том числе Unexpected NULL) тоже есть id
/// и revision. Без доказательства из истории это только кандидаты.
fn rejected(body: &[u8], m: &Manifest) -> Result<crate::model::Refusal> {
    use crate::model::{Pair, Refusal};
    #[derive(Deserialize)]
    struct Rejection {
        status: String,
        source: String,
        generation: String,
        batch_id: i64,
        #[serde(default)]
        violations: serde_json::Value,
    }
    if let Ok(r) = serde_json::from_slice::<Rejection>(body)
        && r.status == "rejected"
        && r.source == m.source
        && r.generation == m.generation
        && r.batch_id == m.batch_id
    {
        // Идентичность отказа задаёт конверт. violations лишь подсказывает
        // пары, которые можно независимо проверить по опубликованной истории.
        let pairs = r
            .violations
            .as_array()
            .into_iter()
            .flatten()
            .cloned()
            .filter_map(|v| serde_json::from_value::<Pair>(v).ok())
            .collect::<Vec<_>>();
        if !pairs.is_empty() {
            return Ok(Refusal::Violations(pairs));
        }
        return Ok(Refusal::Rejected("сервер отклонил поставку".into()));
    }
    bail!("исход неизвестен: повреждённый или чужой ответ 422")
}

/// Публикатор обычного опроса. Pending и повторы принадлежат движку.
pub struct HttpPublisher {
    http: transport::Http,
    retry_after: std::sync::Mutex<Option<Duration>>,
    respond_async: bool,
}
impl HttpPublisher {
    pub fn from_env() -> Result<Self> {
        let port = if std::env::var_os("TYPEQL_SYNC_SERVER_URL").is_some() {
            0
        } else {
            std::env::var("TYPEQL_SYNC_SERVER_PORT")
                .ok()
                .and_then(|v| v.parse::<u16>().ok())
                .filter(|p| *p > 0)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "нужен TYPEQL_SYNC_SERVER_URL или локальный TYPEQL_SYNC_SERVER_PORT"
                    )
                })?
        };
        let respond_async = match std::env::var("TYPEQL_SYNC_RESPOND_ASYNC").as_deref() {
            Ok("1") => true,
            Err(std::env::VarError::NotPresent) | Ok("0") => false,
            _ => bail!("TYPEQL_SYNC_RESPOND_ASYNC должен быть 0 или 1"),
        };
        Ok(Self {
            retry_after: Default::default(),
            http: transport::Http::new(
                port,
                token_from_env()?,
                Duration::from_secs(DEFAULT_TIMEOUT),
                false,
            )?,
            respond_async,
        })
    }

    fn result(
        &self,
        reply: transport::Reply,
        id: Option<&str>,
        respond_async: bool,
        manifest: &Manifest,
    ) -> Result<crate::model::Publication> {
        use crate::model::{Publication, Refusal};
        Ok(match reply.status {
            200 => Publication::Published(parse_receipt(&reply.body, "публикация")?),
            400 | 404 if id.is_some() => Publication::OperationMissing,
            202 if respond_async || id.is_some() => {
                *self.retry_after.lock().unwrap() = reply.retry_after;
                let mut session = Session {
                    id: id.map(str::to_string),
                    progress: false,
                };
                Publication::Checking {
                    operation_id: session.accept(&reply)?,
                }
            }
            409 => Publication::Refused(Refusal::Conflict("409: конфликт публикации".into())),
            422 => Publication::Refused(rejected(&reply.body, manifest)?),
            status => bail!("исход публикации неизвестен, HTTP {status}"),
        })
    }
}
impl crate::model::Publisher for HttpPublisher {
    fn post(&self, r: &crate::model::PublishRequest) -> Result<crate::model::Publication> {
        self.post_with_mode(r, self.respond_async)
    }
    fn respond_async(&self) -> bool {
        self.respond_async
    }
    fn post_with_mode(
        &self,
        r: &crate::model::PublishRequest,
        respond_async: bool,
    ) -> Result<crate::model::Publication> {
        check_manifest(&r.manifest)?;
        self.http.ready()?;
        self.result(
            self.http
                .post(&serde_json::to_vec(&r.manifest)?, respond_async)?,
            None,
            respond_async,
            &r.manifest,
        )
    }
    fn poll(
        &self,
        r: &crate::model::PublishRequest,
        id: &str,
    ) -> Result<crate::model::Publication> {
        transport::check_id(id)?;
        let delay = self.retry_after.lock().unwrap().take();
        if let Some(d) = delay {
            self.http.wait(d)?
        } else {
            self.http.pause(Duration::ZERO)?
        }
        self.result(self.http.operation(id)?, Some(id), true, &r.manifest)
    }
}

//! Транспорт публикации: один клиент, общий срок и адреса операции.
//!
//! HTTPS-шлюз или локальная петля и фиксированные пути. Редиректы, прокси и
//! молчаливые повторы запрещены. Ни токен, ни тела, ни идентификаторы
//! операций в диагностику не попадают.

use anyhow::{Result, anyhow, bail};
use std::io::Read as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub const HOST: &str = "127.0.0.1";
pub const READYZ: &str = "/readyz";
pub const PUBLISH: &str = "/api/v1/batches/publish";
/// Единственный допустимый префикс адреса операции, всегда относительный.
pub const OPERATIONS: &str = "/api/v1/operations/";
/// Единственный допустимый параметр ожидания, только в наших GET.
pub const WAIT: &str = "?wait=20";
/// Предел размера манифеста и любого тела ответа.
pub const MAX_BYTES: u64 = 1 << 20;
/// Длина идентификатора операции по контракту.
const ID_LEN: usize = 32;
/// Быстрый ответ: сервер не держал запрос, нужна пауза перед следующим.
const FAST: Duration = Duration::from_millis(150);
const PAUSE: Duration = Duration::from_millis(200);

/// Разобранный ответ: код, ограниченное тело и единственный Location.
pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
    pub location: Option<String>,
    pub retry_after: Option<Duration>,
}

/// Идентификатор операции: ровно 32 строчных hex по контракту сервера.
pub fn check_id(id: &str) -> Result<()> {
    if id.len() != ID_LEN
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        bail!("операция: недопустимый идентификатор");
    }
    Ok(())
}

/// Location строго относителен и указывает ровно на эту операцию.
///
/// Допустим единственный вид `/api/v1/operations/{id}`: без query, без хоста
/// и без иных форм. Подмена идентификатора отсекается сравнением с уже
/// проверенным `id`.
pub fn check_location(location: &str, id: &str) -> Result<()> {
    if location.strip_prefix(OPERATIONS) != Some(id) {
        bail!("операция: недопустимый адрес в заголовке Location");
    }
    Ok(())
}

/// Клиент с общим сроком на всю команду.
pub struct Http {
    client: reqwest::blocking::Client,
    base: String,
    token: String,
    timeout: Duration,
    /// Общий срок для асинхронного режима. В синхронном его нет.
    deadline: Option<Instant>,
    /// Счётчики начатых запросов: только числа, без данных.
    /// Атомарные, чтобы `Http` оставался `Sync`.
    posts: AtomicU64,
    polls: AtomicU64,
}

impl Http {
    /// Срок асинхронного режима отсчитывается от старта, включая готовность.
    pub fn new(port: u16, token: String, timeout: Duration, shared_deadline: bool) -> Result<Self> {
        let base = if port == 0 {
            let url = std::env::var("TYPEQL_SYNC_SERVER_URL")
                .map_err(|_| anyhow!("нужен TYPEQL_SYNC_SERVER_URL или локальный порт"))?;
            crate::destination::check_url(&url)?
        } else {
            format!("http://{HOST}:{port}")
        };
        let client = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .connect_timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            // Соединения не переиспользуются: повтор — отдельная отправка.
            .pool_max_idle_per_host(0)
            // Молчаливый повтор недопустим: исход решает загрузчик.
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| anyhow!("не удалось подготовить HTTP-клиент"))?;
        Ok(Self {
            client,
            base,
            token,
            timeout,
            deadline: shared_deadline.then(|| Instant::now() + timeout),
            posts: AtomicU64::new(0),
            polls: AtomicU64::new(0),
        })
    }

    /// Остаток общего срока. Каждый запрос ограничен им же.
    fn budget(&self) -> Result<Duration> {
        let Some(deadline) = self.deadline else {
            return Ok(self.timeout);
        };
        match deadline.checked_duration_since(Instant::now()) {
            Some(left) if !left.is_zero() => Ok(left),
            _ => bail!("истёк общий срок команды"),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// Готовность сервера. Авторизация здесь не передаётся.
    pub fn ready(&self) -> Result<()> {
        let response = self
            .client
            .get(self.url(READYZ))
            .header(reqwest::header::ACCEPT, "application/json")
            .timeout(self.budget()?)
            .send()
            .map_err(|_| anyhow!("{READYZ}: сервер недоступен, отправка не выполнялась"))?;
        let status = response.status().as_u16();
        drop(response);
        if status != 200 {
            bail!("{READYZ}: сервер не готов, код {status}, отправка не выполнялась");
        }
        Ok(())
    }

    /// Один POST с телом байт в байт.
    pub fn post(&self, body: &[u8], respond_async: bool) -> Result<Reply> {
        // Срок проверяется до счётчика: неотправленные попытки не считаются.
        let budget = self.budget()?;
        let mut request = self
            .client
            .post(self.url(PUBLISH))
            .header(reqwest::header::ACCEPT, "application/json")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .bearer_auth(&self.token)
            .timeout(budget)
            .body(body.to_vec());
        if respond_async {
            request = request.header("Prefer", "respond-async");
        }
        self.posts.fetch_add(1, Ordering::Relaxed);
        reply(request)
    }

    /// Один опрос операции по фиксированному пути и тем же токеном.
    pub fn operation(&self, id: &str) -> Result<Reply> {
        check_id(id)?;
        let mut retried = false;
        loop {
            let request = self
                .client
                .get(self.url(&format!("{OPERATIONS}{id}{WAIT}")))
                .header(reqwest::header::ACCEPT, "application/json")
                .bearer_auth(&self.token)
                .timeout(self.budget()?);
            self.polls.fetch_add(1, Ordering::Relaxed);
            let result = reply(request);
            let delay = match &result {
                Ok(r) if (500..600).contains(&r.status) => r.retry_after,
                Err(e) if e.is::<ConnectionLost>() => None,
                _ => return result,
            };
            // У отдельной команды один общий deadline. Обычный опрос
            // после второй ошибки оставляет operation_id для рестарта.
            if retried && self.deadline.is_none() {
                return result;
            }
            self.wait(delay.unwrap_or(Duration::from_secs(1)))?;
            retried = true;
        }
    }

    pub fn wait(&self, delay: Duration) -> Result<()> {
        let left = self.budget()?;
        if delay >= left {
            bail!("истёк общий срок команды")
        }
        std::thread::sleep(delay);
        Ok(())
    }

    /// Число начатых POST публикации. Готовность сюда не входит.
    pub fn posts(&self) -> u64 {
        self.posts.load(Ordering::Relaxed)
    }

    /// Число начатых опросов операции по первому POST и по повтору.
    pub fn polls(&self) -> u64 {
        self.polls.load(Ordering::Relaxed)
    }

    /// Пауза после быстрого ответа, чтобы не частить запросами.
    pub fn pause(&self, elapsed: Duration) -> Result<()> {
        if elapsed < FAST {
            std::thread::sleep(PAUSE.min(self.budget()?));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ConnectionLost;
impl std::fmt::Display for ConnectionLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("связь прервана или истёк срок")
    }
}
impl std::error::Error for ConnectionLost {}

/// Выполняет запрос и забирает код, единственный Location и тело с пределом.
///
/// Срок запроса у блокирующего клиента покрывает и чтение тела, поэтому
/// долгий `?wait=20` не может пережить остаток общего срока.
fn reply(request: reqwest::blocking::RequestBuilder) -> Result<Reply> {
    let response = request.send().map_err(|_| ConnectionLost)?;
    let status = response.status().as_u16();
    let retry_after = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .map(Duration::from_secs);
    let location = location(&response)?;
    let mut body = Vec::new();
    response
        .take(MAX_BYTES + 1)
        .read_to_end(&mut body)
        .map_err(|_| ConnectionLost)?;
    if body.len() as u64 > MAX_BYTES {
        bail!("ответ: превышен допустимый размер");
    }
    Ok(Reply {
        status,
        body,
        location,
        retry_after,
    })
}

/// Заголовок Location допустим только в единственном экземпляре.
fn location(response: &reqwest::blocking::Response) -> Result<Option<String>> {
    let mut found = response
        .headers()
        .get_all(reqwest::header::LOCATION)
        .into_iter();
    let Some(value) = found.next() else {
        return Ok(None);
    };
    if found.next().is_some() {
        bail!("ответ: повторяющийся заголовок Location");
    }
    match value.to_str() {
        Ok(text) => Ok(Some(text.to_string())),
        Err(_) => bail!("ответ: недопустимый заголовок Location"),
    }
}

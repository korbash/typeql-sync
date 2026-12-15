//! Коннектор Kafka: синхронное чтение JSON-сообщений фиксированными диапазонами.
//!
//! У журнала две независимые координаты (README §3, «Kafka»). Смещение — место
//! чтения внутри партиции, `revision` — порядок состояний ключа. Смещение никогда
//! не подставляется вместо `revision`: ревизия берётся только из тела сообщения
//! через [`Record::from_json`].
//!
//! Правила этого коннектора:
//! * граница каждой партиции фиксируется один раз: читаем `[принятое смещение, H)`;
//! * назначение партиций только вручную (`assign`), группа не используется,
//!   автоподтверждение и автосохранение смещений выключены;
//! * первое подключение требует явного подтверждения начального снимка в конфиге;
//! * удалённый ретеншеном диапазон, исчезнувшая партиция и смещение за концом
//!   журнала останавливают вход с диагностикой; на конец журнала не прыгаем;
//! * смещения продвигаются только возвратом [`Bounds::offsets`], которые движок
//!   отдаёт TypeQL и сохраняет лишь при подтверждённом приёме входа.

use crate::model::*;
use crate::source::{Bounds, Flow, PageSink, Plan, Source};
use anyhow::{Context, Result, anyhow, bail};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::Timeout;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// Водяные знаки партиции: `партиция -> (low, high)`.
pub type Watermarks = BTreeMap<i32, (i64, i64)>;

/// Сколько ждём метаданные и водяные знаки.
pub const META_TIMEOUT: Duration = Duration::from_secs(10);
/// Сколько ждём следующее сообщение незакрытого диапазона, прежде чем признать отказ.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Шаг опроса. Определяет точность проверки простоя, не общий срок.
const POLL_STEP: Duration = Duration::from_millis(200);

// ---------------------------------------------------------------------------
// Планирование диапазонов: чистая функция, проверяется без брокера
// ---------------------------------------------------------------------------

/// Диапазоны чтения по водяным знакам и принятой позиции.
///
/// `marks` — фактические `(low, high)` каждой партиции темы, `prev` — принятая
/// позиция входа, `initial_snapshot` — подтверждение из конфига, что начальный
/// диапазон журнала является полным согласованным снимком.
pub fn plan_offsets(
    marks: &Watermarks,
    prev: Option<&Position>,
    initial_snapshot: bool,
) -> Result<Plan> {
    if marks.is_empty() {
        bail!("тема недоступна: метаданные не вернули ни одной партиции");
    }
    let first = prev.map(|p| !p.snapshot_done).unwrap_or(true);
    let stored = prev.map(|p| &p.offsets).filter(|m| !m.is_empty());

    if first && !initial_snapshot {
        bail!(
            "первое подключение к Kafka требует явного подтверждения начального снимка: \
             начало доступного журнала само по себе не является полным снимком. \
             Добавьте `:initial_snapshot()` в конфиг, если начальный диапазон \
             действительно содержит по одному состоянию на каждый известный ключ, \
             либо выполните отдельную начальную поставку и подключите поток после неё"
        );
    }

    if let Some(stored) = stored {
        // Исчезновение партиции — смена идентичности потока, а не повод читать дальше.
        for p in stored.keys() {
            if !marks.contains_key(p) {
                bail!(
                    "партиция {p} исчезла из темы (принятая позиция {}): \
                     сменилась идентичность потока, вход остановлен",
                    stored[p]
                );
            }
        }
    }

    let mut offsets: BTreeMap<i32, (i64, i64)> = BTreeMap::new();
    for (&p, &(low, high)) in marks {
        let from = match stored.and_then(|m| m.get(&p)).copied() {
            Some(next) => {
                if next < low {
                    bail!(
                        "партиция {p}: принятое смещение {next} уже удалено ретеншеном \
                         (начало журнала {low}). Часть диапазона потеряна, вход остановлен; \
                         на конец журнала не переходим"
                    );
                }
                if next > high {
                    bail!(
                        "партиция {p}: принятое смещение {next} за концом журнала \
                         (конец {high}). Журнал усечён или тема пересоздана, вход остановлен"
                    );
                }
                next
            }
            None if stored.is_some() => {
                // Партиция добавлена после прошлого опроса. Полнота доказуема, только
                // если её журнал не терял начало.
                if low != 0 {
                    bail!(
                        "новая партиция {p} уже потеряла начало журнала (low = {low}): \
                         полнота не доказуема, вход остановлен"
                    );
                }
                0
            }
            None => {
                // Принятая позиция есть, но смещений в ней нет: где остановилось
                // прошлое чтение, неизвестно. Молча начинать дельту с начала журнала
                // нельзя — это либо потеря, либо повтор неизвестного объёма.
                // Подтверждение снимка в конфиге доказывает полноту только для
                // первого подключения и позицию принятого снимка не заменяет.
                if !first {
                    bail!(
                        "партиция {p}: снимок уже принят, но в принятой позиции нет \
                         смещения — начало чтения не доказано. Начать с начала журнала \
                         ({low}) нельзя: восстановите позицию или объявите новое \
                         поколение входа"
                    );
                }
                low
            }
        };
        offsets.insert(p, (from, high));
    }

    Ok(Plan {
        kind: if first {
            BatchKind::Snapshot
        } else {
            BatchKind::Delta
        },
        lower: None,
        fresh: None,
        upper: None,
        offsets,
    })
}

/// Диагностика незакрытых партиций: `партиция: прочитано из границы`.
/// Одинакова для отказа по сроку и для ошибки чтения — по ней видно, где именно
/// остановился опрос и насколько он продвинулся.
pub fn unread_report(plan: &Plan, next: &BTreeMap<i32, i64>, done: &BTreeSet<i32>) -> String {
    let left: Vec<String> = plan
        .offsets
        .iter()
        .filter(|(p, (from, until))| from < until && !done.contains(p))
        .map(|(p, (from, until))| format!("{p}: {} из {until}", next.get(p).unwrap_or(from)))
        .collect();
    left.join(", ")
}

/// Наблюдение по активной партиции во время чтения.
#[derive(Clone, Copy, Debug)]
pub enum Observed {
    /// Получено сообщение с этим смещением.
    Message(i64),
    /// Конец журнала с текущими водяными знаками партиции.
    LogEnd { low: i64, high: i64 },
}

/// Достигнута ли зафиксированная граница `until` партиции, прочитанной до `at`.
///
/// `Ok(Some(until))` — граница достигнута доказуемо, партиция закрыта;
/// `Ok(None)` — продолжаем читать; `Err` — доказательства нет, вход останавливается.
///
/// Конец журнала сам по себе достижения границы не доказывает: между `plan` и
/// `read` журнал могли усечь или срезать ретеншеном.
pub fn close_partition(partition: i32, at: i64, until: i64, obs: Observed) -> Result<Option<i64>> {
    match obs {
        // Сообщения партиции идут по возрастанию смещения. Сообщение на границе
        // или выше доказывает, что смещений [at, until) в журнале уже нет:
        // дыру от компактизации закрываем целиком, а не одним шагом.
        Observed::Message(off) if off >= until => Ok(Some(until)),
        Observed::Message(_) => Ok(None),
        Observed::LogEnd { .. } if at >= until => Ok(Some(until)),
        Observed::LogEnd { low, high } => {
            if low > at {
                bail!(
                    "партиция {partition}: непрочитанный остаток диапазона [{at}, {until}) \
                     удалён ретеншеном во время чтения (начало журнала {low}). \
                     Вход остановлен, позиция не продвинута"
                );
            }
            if high < until {
                bail!(
                    "партиция {partition}: журнал усечён во время чтения (конец {high} ниже \
                     зафиксированной границы {until}, прочитано до {at}). Вход остановлен"
                );
            }
            // Конец журнала не ниже границы, а сообщений нет: смещений [at, until)
            // в журнале не существует (компактизация, служебные маркеры).
            Ok(Some(until))
        }
    }
}

// ---------------------------------------------------------------------------
// Коннектор
// ---------------------------------------------------------------------------

pub struct KafkaSource {
    conn: String,
    topic: String,
    initial_snapshot: bool,
    read_size: usize,
    meta_timeout: Duration,
    idle_timeout: Duration,
    consumer: BaseConsumer,
}

impl KafkaSource {
    /// Коннектор по описанию задания и адресам брокеров.
    pub fn connect(job: &Job, brokers: &str) -> Result<KafkaSource> {
        let SourceSpec::Kafka {
            conn,
            topic,
            initial_snapshot,
        } = &job.source
        else {
            bail!("источник `{}` не Kafka", job.entry);
        };
        if let Mode::Incremental { overlap, .. } = &job.mode
            && *overlap != Overlap::Zero
        {
            bail!(
                "`overlap` неприменим к Kafka: диапазон задаётся смещениями партиций, \
                 повторное чтение обеспечивает принятая позиция"
            );
        }
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            // Группа не используется: партиции назначаются вручную, смещения
            // подтверждаются только приёмом входа на стороне TypeQL.
            .set("group.id", format!("typeql-sync-{}", job.entry))
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // Никаких прыжков на конец журнала: выход за границы — ошибка.
            .set("auto.offset.reset", "error")
            // Конец партиции нужен как событие: диапазон может содержать дыры.
            .set("enable.partition.eof", "true")
            .set("allow.auto.create.topics", "false")
            .set("client.id", format!("typeql-sync-{}", job.entry))
            .create()
            .with_context(|| format!("Kafka `{conn}`: не удалось создать клиента"))?;
        Ok(KafkaSource {
            conn: conn.clone(),
            topic: topic.clone(),
            initial_snapshot: *initial_snapshot,
            read_size: job.batch.read.max(1),
            meta_timeout: META_TIMEOUT,
            idle_timeout: IDLE_TIMEOUT,
            consumer,
        })
    }

    /// Сроки ожидания. Нужны тестам и медленным брокерам.
    pub fn with_timeouts(mut self, meta: Duration, idle: Duration) -> KafkaSource {
        self.meta_timeout = meta;
        self.idle_timeout = idle;
        self
    }

    /// Водяные знаки одной партиции на момент вызова.
    pub fn partition_watermarks(&self, partition: i32) -> Result<(i64, i64)> {
        self.consumer
            .fetch_watermarks(&self.topic, partition, Timeout::After(self.meta_timeout))
            .with_context(|| {
                format!(
                    "Kafka `{}`: не получены границы партиции {partition}",
                    self.conn
                )
            })
    }

    /// Водяные знаки всех партиций темы на момент вызова.
    pub fn watermarks(&self) -> Result<Watermarks> {
        let md = self
            .consumer
            .fetch_metadata(Some(&self.topic), Timeout::After(self.meta_timeout))
            .with_context(|| {
                format!(
                    "Kafka `{}`: не получены метаданные темы `{}`",
                    self.conn, self.topic
                )
            })?;
        let topic = md
            .topics()
            .iter()
            .find(|t| t.name() == self.topic)
            .ok_or_else(|| anyhow!("тема `{}` не найдена в метаданных", self.topic))?;
        if topic.partitions().is_empty() {
            bail!(
                "тема `{}` не существует или не имеет партиций: вход остановлен",
                self.topic
            );
        }
        let mut marks = Watermarks::new();
        for part in topic.partitions() {
            marks.insert(part.id(), self.partition_watermarks(part.id())?);
        }
        Ok(marks)
    }
}

impl Source for KafkaSource {
    fn label(&self) -> String {
        format!("kafka {}:{}", self.conn, self.topic)
    }

    /// Пары сверяются со всей принятой историей: порядок ревизий в журнале
    /// не связан с порядком смещений, поздняя ревизия может быть любой.
    fn window_scope(&self) -> WindowScope {
        WindowScope::All
    }

    fn plan(&mut self, prev: Option<&Position>) -> Result<Plan> {
        let marks = self.watermarks()?;
        plan_offsets(&marks, prev, self.initial_snapshot)
            .with_context(|| format!("Kafka `{}`, тема `{}`", self.conn, self.topic))
    }

    fn read(&mut self, plan: &Plan, sink: &mut dyn PageSink) -> Result<Bounds> {
        // Исходные смещения всех партиций: при неполном чтении позиция не двигается.
        let start: BTreeMap<i32, i64> = plan.offsets.iter().map(|(p, (f, _))| (*p, *f)).collect();
        let pending: BTreeSet<i32> = plan
            .offsets
            .iter()
            .filter(|(_, (f, u))| f < u)
            .map(|(p, _)| *p)
            .collect();
        if pending.is_empty() {
            // Пустой опрос сохраняет позицию: нового батча не будет.
            return Ok(Bounds {
                b: None,
                h: None,
                offsets: start,
                complete: true,
            });
        }

        let mut tpl = TopicPartitionList::new();
        for p in &pending {
            let (from, _) = plan.offsets[p];
            tpl.add_partition_offset(&self.topic, *p, Offset::Offset(from))
                .with_context(|| format!("партиция {p}: смещение {from} не принято клиентом"))?;
        }
        self.consumer
            .assign(&tpl)
            .with_context(|| format!("Kafka `{}`: не удалось назначить партиции", self.conn))?;

        let mut next = start.clone();
        let mut done: BTreeSet<i32> = BTreeSet::new();
        let mut buf: Vec<Record> = Vec::with_capacity(self.read_size);
        let mut stopped = false;
        let mut deadline = Instant::now() + self.idle_timeout;

        'read: while done.len() < pending.len() {
            // Прогресс засчитываем только по активным партициям плана: поток
            // сообщений чужой или уже закрытой партиции не продлевает ожидание.
            let mut progress = false;
            match self.consumer.poll(POLL_STEP) {
                None => {}
                // Конец журнала. Сам по себе он не доказывает, что граница достигнута:
                // между `plan` и `read` журнал могли усечь. Доказательство проверяем
                // по текущим водяным знакам.
                Some(Err(KafkaError::PartitionEOF(p))) => {
                    if pending.contains(&p) && !done.contains(&p) {
                        let until = plan.offsets[&p].1;
                        let at = next[&p];
                        let (low, high) = self.partition_watermarks(p).with_context(|| {
                            format!(
                                "партиция {p}: конец журнала на {at} при границе {until}, \
                                 границы партиции не проверены"
                            )
                        })?;
                        if let Some(reached) =
                            close_partition(p, at, until, Observed::LogEnd { low, high })
                                .with_context(|| {
                                    format!("Kafka `{}`, тема `{}`", self.conn, self.topic)
                                })?
                        {
                            next.insert(p, reached);
                            done.insert(p);
                            progress = true;
                        }
                    }
                }
                Some(Err(e)) => {
                    let hint = if e.to_string().contains("OffsetOutOfRange") {
                        " (исходная позиция недоступна: диапазон удалён ретеншеном \
                          или журнал усечён)"
                    } else {
                        ""
                    };
                    bail!(
                        "Kafka `{}`, тема `{}`: ошибка чтения{hint}: {e}. \
                         Партиции [{}]. Вход остановлен, позиция не продвинута",
                        self.conn,
                        self.topic,
                        unread_report(plan, &next, &done)
                    );
                }
                Some(Ok(msg)) => 'msg: {
                    let p = msg.partition();
                    let off = msg.offset();
                    if !pending.contains(&p) || done.contains(&p) {
                        // Вне зафиксированного плана или партиция уже закрыта.
                        // Такие сообщения не считаются прогрессом и не продлевают срок.
                        break 'msg;
                    }
                    let until = plan.offsets[&p].1;
                    if off < next[&p] {
                        // Повторная доставка ниже прочитанного: позицию назад не двигаем.
                        break 'msg;
                    }
                    // Верхняя граница зафиксирована один раз: за неё не читаем.
                    if let Some(reached) =
                        close_partition(p, next[&p], until, Observed::Message(off))?
                    {
                        next.insert(p, reached);
                        done.insert(p);
                        progress = true;
                        break 'msg;
                    }
                    let payload = msg.payload().ok_or_else(|| {
                        anyhow!(
                            "Kafka `{}`, тема `{}`, партиция {p}, смещение {off}: \
                             пустое значение без `id` и `revision` не задаёт состояние Deleted. \
                             Удаление должно приходить явной записью",
                            self.conn,
                            self.topic
                        )
                    })?;
                    // Тот же разбор, что и у JSONL: повтор `id`/`revision` и хвост
                    // после записи — ошибка, повтор прочих полей — на новой паре.
                    let rec = Record::from_bytes(payload).with_context(|| {
                        format!(
                            "Kafka `{}`, тема `{}`, партиция {p}, смещение {off}",
                            self.conn, self.topic
                        )
                    })?;
                    next.insert(p, off + 1);
                    progress = true;
                    if off + 1 >= until {
                        done.insert(p);
                    }
                    buf.push(rec);
                    if buf.len() >= self.read_size {
                        let page = std::mem::replace(&mut buf, Vec::with_capacity(self.read_size));
                        if sink.page(page)? == Flow::Stop {
                            stopped = true;
                            break 'read;
                        }
                    }
                }
            }
            // Срок ожидания проверяем на каждой итерации, а продлеваем только при
            // продвижении активных партиций: зависшая партиция не маскируется
            // потоком сообщений соседней.
            if progress {
                deadline = Instant::now() + self.idle_timeout;
            } else if Instant::now() >= deadline {
                bail!(
                    "Kafka `{}`, тема `{}`: диапазон не прочитан за {:?}. \
                     Партиции [{}]. Вход остановлен, позиция не продвинута",
                    self.conn,
                    self.topic,
                    self.idle_timeout,
                    unread_report(plan, &next, &done)
                );
            }
        }

        if !stopped && !buf.is_empty() && sink.page(std::mem::take(&mut buf))? == Flow::Stop {
            // Остановка на хвостовой странице тоже не даёт продвинуть позицию.
            stopped = true;
        }
        let complete = !stopped && done.len() == pending.len();
        Ok(Bounds {
            b: None,
            h: None,
            // Неполное чтение не продвигает смещения: повтор диапазона безопасен,
            // уже отданные пары отсеются как известные.
            offsets: if complete { next } else { start },
            complete,
        })
    }
}

/// Открыть коннектор. `bootstrap.servers` берём из `TYPEQL_SYNC_<ИМЯ>`.
pub fn open(job: &Job) -> Result<Box<dyn Source>> {
    let conn = job
        .source
        .conn()
        .ok_or_else(|| anyhow!("источник `{}` без имени подключения", job.entry))?;
    let brokers = conn_value(conn)?;
    Ok(Box::new(KafkaSource::connect(job, &brokers)?))
}

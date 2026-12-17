//! Одна локальная команда. Расписание и уведомления остаются внешнему
//! планировщику. Отказ одного входа не останавливает остальные и виден
//! в коде возврата.

use anyhow::{Result, bail};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use typeql_sync::model::*;
use typeql_sync::{config, engine, local};

struct Args {
    config: PathBuf,
    entry: Option<String>,
    all: bool,
    state: PathBuf,
    accepted: bool,
    recovery: Option<engine::Recovery>,
}

/// Каталог позиции загрузчика и локальных имитаций по умолчанию.
const DEFAULT_STATE: &str = ".typeql-sync";

fn usage() -> String {
    format!(
        "typeql-sync — загрузчик входов истории TypeQL

использование:
  typeql-sync <config.lua> <вход> [--state <каталог>]
  typeql-sync recover cold <config.lua> <вход> --confirm-same-source [--state <каталог>]
  typeql-sync recover retry <config.lua> <вход> [--state <каталог>]
  typeql-sync recover discard <config.lua> <вход> --confirm-cleared N [--state <каталог>]
  --confirm-cleared N   оператор проверил отсутствие публикации и незавершённых
                        операций, строки N убраны разрешённой процедурой
  typeql-sync <config.lua> --all  [--state <каталог>]
  typeql-sync <config.lua> <вход|--all> --accepted [--state <каталог>]
  typeql-sync publish [--port <порт>] --manifest <файл.json> [--timeout <сек>] [--check-replay]

  <config.lua>  описание заданий; контракты ветвей берутся из <config>.contracts.json
  <вход>        адрес входа из конфигурации, например raw.ORDERS
  --all         опросить все входы конфигурации, каждый независимо
  --state       каталог позиции и локальных имитаций (по умолчанию {DEFAULT_STATE})
  --accepted    только чтение: строка JSON на каждую публикацию имитации в
                поколении его контракта (entry, generation, attempt_id,
                batch_id, rows, blocks). Источник не опрашивается, состояние
                не меняется, данные и секреты не выводятся
  publish       публикация одного готового манифеста на TypeQL Server;
                состояние и планировщик не затрагиваются, см. publish --help
  -h, --help    эта справка

коды возврата: 0 — все входы приняты, 1 — отказ или ошибка входа, 2 — ошибка запуска"
    )
}

#[cfg(feature = "http")]
fn publish_usage() -> String {
    "typeql-sync publish — публикация одного готового черновика батча

использование:
  typeql-sync publish [--port <порт>] --manifest <файл.json>
                      [--timeout <секунды>] [--expected-hash <hex>] [--check-replay]
                      [--respond-async] [--progress]

  --port           порт на 127.0.0.1, без флага используется TYPEQL_SYNC_SERVER_URL
  --manifest       готовый неизменяемый манифест поставки
  --timeout        срок в секундах, 1..600 (по умолчанию 600): в синхронном режиме
                   на каждый запрос, в асинхронном — общий на готовность, опрос и повтор
  --expected-hash  ожидаемый общий content_hash (64 строчных hex)
  --check-replay   после сверенного успеха повторить тот же запрос и сверить квитанцию
  --respond-async  разрешить серверу ответить 202 и дочитать исход опросом операции;
                   по умолчанию ответ синхронный
  --progress       ход работы в stderr: строка accepted=202 после принятой операции
                   и итоговые счётчики запросов; stdout не меняется

  токен загрузчика берётся из окружения TYPEQL_SYNC_LOADER_TOKEN

коды возврата: 0 — опубликовано, квитанция сервера в stdout одной строкой JSON;
1 — отказ, неизвестный исход или ошибка аргументов"
        .to_string()
}

/// Отдельная команда. Локальное состояние и планировщик не затрагиваются.
#[cfg(feature = "http")]
fn publish_main(argv: Vec<String>) -> Result<()> {
    use typeql_sync::publish;

    let mut port: Option<u16> = None;
    let mut manifest: Option<PathBuf> = None;
    let mut timeout = publish::DEFAULT_TIMEOUT;
    let mut expected_hash = None;
    let mut check_replay = false;
    let mut respond_async = false;
    let mut progress = false;
    let mut it = argv.into_iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--expected-hash" => {
                expected_hash = Some(
                    it.next()
                        .ok_or_else(|| anyhow::anyhow!("--expected-hash без значения"))?,
                )
            }
            "--check-replay" => check_replay = true,
            "--respond-async" => respond_async = true,
            "--progress" => progress = true,
            "--port" => {
                let value = it
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--port без значения"))?;
                port = Some(
                    value
                        .parse::<u16>()
                        .ok()
                        .filter(|p| *p >= 1)
                        .ok_or_else(|| anyhow::anyhow!("--port: недопустимый номер порта"))?,
                );
            }
            "--manifest" => {
                manifest = Some(PathBuf::from(
                    it.next()
                        .ok_or_else(|| anyhow::anyhow!("--manifest без значения"))?,
                ))
            }
            "--timeout" => {
                let value = it
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--timeout без значения"))?;
                timeout = value
                    .parse::<u64>()
                    .map_err(|_| anyhow::anyhow!("--timeout: ожидается целое число секунд"))?;
            }
            "-h" | "--help" => {
                println!("{}", publish_usage());
                std::process::exit(0);
            }
            _ => bail!(
                "некорректные аргументы команды publish\n{}",
                publish_usage()
            ),
        }
    }
    let port = port.or_else(|| std::env::var_os("TYPEQL_SYNC_SERVER_URL").map(|_| 0));
    let port = port.ok_or_else(|| anyhow::anyhow!("не задан --port\n{}", publish_usage()))?;
    let manifest =
        manifest.ok_or_else(|| anyhow::anyhow!("не задан --manifest\n{}", publish_usage()))?;
    let options = publish::Options {
        port,
        manifest: &manifest,
        timeout: publish::check_timeout(timeout)?,
        check_replay,
        respond_async,
    };
    let receipt = publish::publish_checked(&options, progress, expected_hash.as_deref())?;
    // Только квитанция сервера: пригодна для автоматической обработки.
    println!("{}", serde_json::to_string(&receipt)?);
    Ok(())
}

#[cfg(not(feature = "http"))]
fn publish_main(_argv: Vec<String>) -> Result<()> {
    bail!("команда publish недоступна: сборка без возможности http");
}

fn parse_args() -> Result<Args> {
    let mut config: Option<PathBuf> = None;
    let mut entry: Option<String> = None;
    let mut all = false;
    let mut accepted = false;
    let mut state: Option<PathBuf> = None;
    let mut it = std::env::args().skip(1).peekable();
    let mut same_source = false;
    let mut confirmed = None;
    let action = if it.peek().is_some_and(|v| v == "recover") {
        it.next();
        Some(
            it.next()
                .ok_or_else(|| anyhow::anyhow!("укажите retry или discard"))?,
        )
    } else {
        None
    };
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--confirm-same-source" if !same_source => same_source = true,
            "--confirm-cleared" if confirmed.is_none() => {
                confirmed = Some(
                    it.next()
                        .ok_or_else(|| anyhow::anyhow!("требуется номер поставки"))?
                        .parse::<u64>()?,
                );
            }
            "--all" => all = true,
            "--accepted" => accepted = true,
            "--state" => {
                state = Some(PathBuf::from(
                    it.next()
                        .ok_or_else(|| anyhow::anyhow!("--state без значения"))?,
                ))
            }
            "-h" | "--help" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            other if other.starts_with('-') => bail!("неизвестный параметр {other}\n{}", usage()),
            other if config.is_none() => config = Some(PathBuf::from(other)),
            other if entry.is_none() => entry = Some(other.to_string()),
            other => bail!("лишний аргумент {other}\n{}", usage()),
        }
    }
    let config = config.ok_or_else(|| anyhow::anyhow!("не задан config.lua\n{}", usage()))?;
    let state = state.unwrap_or_else(|| PathBuf::from(DEFAULT_STATE));
    if all == entry.is_some() {
        bail!("укажите либо один вход, либо --all\n{}", usage());
    }
    if same_source && action.as_deref() != Some("cold") {
        bail!("--confirm-same-source только для recover cold")
    }
    let recovery = match (action.as_deref(), confirmed) {
        (Some("cold"), None) if same_source && !all && !accepted => Some(engine::Recovery::Cold),
        (None, None) => None,
        (Some("retry"), None) if !all && !accepted => Some(engine::Recovery::Retry),
        (Some("discard"), Some(n)) if n > 0 && !all && !accepted => {
            Some(engine::Recovery::DiscardCleared(n))
        }
        _ => bail!(
            "нужен один вход и retry, cold --confirm-same-source или discard --confirm-cleared N после проверки оператором\n{}",
            usage()
        ),
    };
    Ok(Args {
        recovery,
        config,
        entry,
        all,
        state,
        accepted,
    })
}

/// Только зафиксированные поставки: ни опроса источника, ни записи, ни захвата
/// писателя. Потеря или повреждение записи — ошибка, а не пропуск строки.
fn report_accepted(state: &Path, contracts: &Contracts, jobs: &[Job]) -> Result<()> {
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    for job in jobs {
        let generation = contracts.entry(&job.entry)?.generation;
        for d in local::deliveries(state, &job.entry, generation)? {
            writeln!(out, "{}", serde_json::to_string(&d)?)?;
        }
    }
    Ok(())
}

fn main() {
    // Публикация — самостоятельная команда: ни конфигурации, ни состояния.
    let mut argv = std::env::args().skip(1).peekable();
    if argv.peek().map(String::as_str) == Some("publish") {
        let rest: Vec<String> = argv.skip(1).collect();
        if let Err(e) = publish_main(rest) {
            eprintln!("ошибка публикации: {e:#}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(e) = real_main() {
        eprintln!("ошибка: {e:#}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<()> {
    let args = parse_args()?;
    let cfg = config::load(&args.config)?;
    let contracts = Contracts::load(&Contracts::path_for(&args.config))?;
    let jobs: Vec<Job> = if args.all {
        cfg.jobs.clone()
    } else {
        vec![cfg.job(args.entry.as_deref().unwrap_or_default())?.clone()]
    };

    if args.accepted {
        if jobs
            .iter()
            .any(|j| matches!(j.target, Target::Snowflake { .. }))
        {
            bail!("--accepted доступен только для локальной имитации")
        }
        return report_accepted(&args.state, &contracts, &jobs);
    }

    let mut failed = false;
    for (entry, result) in
        engine::run_configured_action(&args.state, &contracts, &jobs, args.recovery)
    {
        match result {
            Ok(rep) => {
                let state = match &rep.outcome {
                    Outcome::Accepted(p) if rep.skipped => {
                        format!(
                            "без поставки, позиция сохранена, всего принято поставок {}",
                            p.batches
                        )
                    }
                    Outcome::Accepted(p) => {
                        format!("принято, всего принято поставок {}", p.batches)
                    }
                    Outcome::Checking { attempt_id } => {
                        failed = true;
                        format!("проверка не завершена, попытка {attempt_id}")
                    }
                    Outcome::Rejected { attempt_id, reason } => {
                        failed = true;
                        format!("отказ попытки {attempt_id}: {reason}")
                    }
                };
                let label = match &cfg.job(&entry)?.target {
                    Target::Snowflake { .. } => "TypeQL",
                    Target::ClickHouse { .. } => "ClickHouse staging, локальная имитация",
                    Target::Local => "локальная имитация",
                };
                println!("{entry}: {} | {label}: {state}", rep.stats.line());
            }
            Err(e) => {
                failed = true;
                eprintln!("{entry}: ошибка: {e:#}");
            }
        }
    }
    if failed {
        std::process::exit(1);
    }
    Ok(())
}

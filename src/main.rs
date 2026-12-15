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
}

/// Каталог локального состояния TypeQL по умолчанию.
const DEFAULT_STATE: &str = ".typeql-sync";

fn usage() -> String {
    format!(
        "typeql-sync — загрузчик входов истории TypeQL

использование:
  typeql-sync <config.lua> <вход> [--state <каталог>]
  typeql-sync <config.lua> --all  [--state <каталог>]
  typeql-sync <config.lua> <вход|--all> --accepted [--state <каталог>]

  <config.lua>  описание заданий; контракты ветвей берутся из <config>.contracts.json
  <вход>        адрес входа из конфигурации, например raw.ORDERS
  --all         опросить все входы конфигурации, каждый независимо
  --state       каталог локального сервиса TypeQL (по умолчанию {DEFAULT_STATE})
  --accepted    только чтение: строка JSON на каждую принятую поставку входа в
                поколении его контракта (entry, generation, attempt_id,
                batch_id, rows, blocks). Источник не опрашивается, состояние
                не меняется, данные и секреты не выводятся
  -h, --help    эта справка

коды возврата: 0 — все входы приняты, 1 — отказ или ошибка входа, 2 — ошибка запуска"
    )
}

fn parse_args() -> Result<Args> {
    let mut config: Option<PathBuf> = None;
    let mut entry: Option<String> = None;
    let mut all = false;
    let mut accepted = false;
    let mut state: Option<PathBuf> = None;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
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
    Ok(Args {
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
        return report_accepted(&args.state, &contracts, &jobs);
    }

    let tq = local::Local::open(&args.state, contracts)?;

    let mut failed = false;
    for (entry, result) in engine::run_all(&tq, &jobs) {
        match result {
            Ok(rep) => {
                let state = match &rep.outcome {
                    // `batches` — счётчик принятых поставок, а не физический номер
                    // батча: отклонённая публикация его не увеличивает.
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
                println!("{entry}: {} | {state}", rep.stats.line());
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

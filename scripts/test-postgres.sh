#!/bin/sh
# Изолированная проверка коннектора PostgreSQL.
#
# Тест сам поднимает кластер во временном каталоге, слушает только Unix-сокет
# внутри него (TCP закрыт) и сам останавливает кластер. Рабочие подключения,
# переменные PG* и внешние серверы не используются.
#
# Нужны локальные initdb и pg_ctl. Если они лежат вне PATH, укажите каталог:
#   PATH=/usr/lib/postgresql/16/bin:$PATH scripts/test-postgres.sh
set -eu

cd "$(dirname "$0")/.."

if ! command -v initdb >/dev/null 2>&1 || ! command -v pg_ctl >/dev/null 2>&1; then
    echo "нет initdb или pg_ctl в PATH: тест будет пропущен" >&2
fi

exec cargo test --features pg --test postgres -- --nocapture "$@"

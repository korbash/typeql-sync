#!/usr/bin/env bash
# Локальная сборка артефактов выпуска typeql-sync.
#
# Делает ровно это:
#   release/dist/typeql-sync-linux-x86_64  — обычный исполняемый файл
#   release/dist/SHA256SUMS                — контрольная сумма
#   release/dist/MANIFEST.txt              — версия, features, требуемая glibc
#
# Ничего не публикует: ни gh, ни git, ни docker push. Готовые файлы
# выкладываются в GitHub Releases отдельным шагом.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

# Явный каталог сборки: иначе чужой CARGO_TARGET_DIR из окружения подсунет
# старый бинарь из другого дерева.
export CARGO_TARGET_DIR="$root/target"

dist="$root/release/dist"
art="typeql-sync-linux-x86_64"
features="pg,http"

version="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
[ -n "$version" ] || { echo "не удалось определить версию" >&2; exit 2; }
echo "выпуск typeql-sync $version"

CARGO_PROFILE_RELEASE_STRIP=symbols \
    cargo build --locked --release --no-default-features --features "$features" -j 3

bin="target/release/typeql-sync"
[ -x "$bin" ] || { echo "нет $bin" >&2; exit 1; }

mkdir -p "$dist"
install -m 0755 "$bin" "$dist/$art"

# Бинарь динамически слинкован с glibc хоста сборки; обратной совместимости
# у glibc нет, поэтому требуемую версию фиксируем в манифесте.
need="$(objdump -T "$dist/$art" 2>/dev/null \
        | sed -n 's/.*GLIBC_\([0-9][0-9.]*\).*/\1/p' | sort -V | tail -1 || true)"

{
    echo "typeql-sync $version"
    echo "файл:     $art (linux x86_64)"
    echo "features: $features (kafka и mongo выключены)"
    echo "glibc:    требуется не ниже ${need:-неизвестно}"
} > "$dist/MANIFEST.txt"

( cd "$dist" && sha256sum "$art" > SHA256SUMS )

# Дымовая проверка: бинарь запускается. Провал останавливает выпуск (set -e).
"$dist/$art" --help > /dev/null
echo "--help: ок"

echo
cat "$dist/MANIFEST.txt"
cat "$dist/SHA256SUMS"
echo
echo "артефакты: release/dist (в GitHub Releases тегом v$version)"

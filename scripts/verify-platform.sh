#!/usr/bin/env bash
# Полный прогон без кластера. Проверка зависимостей исключает пропуск тестов Go и age.
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
for tool in python3 go openssl age age-keygen terraform helm istioctl kubeconform promtool; do
    if ! command -v "$tool" >/dev/null; then
        printf 'Не найден %s. Требования к запуску указаны в docs/4-operations.md.\n' "$tool" >&2
        exit 1
    fi
done

MP_RELEASE_CHECK_GO=1 python3 -m unittest discover -s deploy/bootstrap
python3 -m unittest discover -s tools/platform
bash scripts/check-platform.sh

printf 'Проверка платформы завершена успешно.\n'

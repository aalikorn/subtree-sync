#!/usr/bin/env bash
# Запускает Gradle в Docker, чтобы ничего не ставить на машину глобально.
# Кэш зависимостей лежит в code/.gradle-home (в .gitignore).
set -euo pipefail
cd "$(dirname "$0")"
docker run --rm --network host -u "$(id -u):$(id -g)" \
  -e HOME=/tmp -e GRADLE_USER_HOME=/work/.gradle-home \
  -v "$PWD":/work -w /work \
  gradle:8.10-jdk21 gradle --no-daemon -q "$@"

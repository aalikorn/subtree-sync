# Прототип протокола, чекер и модель стенда

Код к главе 3 (`docs/glava3-chernovik.md`). Kotlin, JDK 21, Gradle; всё запускается в Docker,
на машину ничего не ставится.

## Состав

| Пакет | Что внутри |
|---|---|
| `subtree.model` | Модель экрана и сущностей, диффы, формат трассы (JSON Lines) |
| `subtree.protocol` | Ядро протокола: сообщения, клиентские автоматы S1/S3/S4/S5, серверная доставка, обработка потока. Не зависит от транспорта, используется и моделью, и стендом с Kafka |
| `subtree.checker` | Чекер по журналу источника и отчётам рендера, метрики M1–M6 |
| `subtree.sim` | Дискретно-событийная модель цепочки «источник — Kafka — сервер — клиенты» и сбоев F1–F5 |
| `subtree.analysis` | Bootstrap-интервалы для медиан и парных разностей |

## Запуск

```bash
./gradle.sh test          # 17 тестов: инварианты протокола, чекер на подсаженных нарушениях, модель
./gradle.sh installDist   # сборка запускаемого дистрибутива
RUN="docker run --rm -u $(id -u):$(id -g) -v $PWD:/work -w /work gradle:8.10-jdk21 build/install/subtree-sync-sim/bin/subtree-sync-sim"
$RUN matrix 30 out/pilot30   # 1 440 прогонов, ~10 с: out/pilot30/summary.md и runs.csv
$RUN sweep 30 out/pilot30    # граница применимости S4: out/pilot30/sweep.md
$RUN trace out/pilot30/trace # трассы в общем формате для всех стратегий (F5, P2)
```

Результаты пилота, на которые ссылается глава 3, скопированы в `docs/pilot/`.

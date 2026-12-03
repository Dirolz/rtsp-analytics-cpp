# RTSP Analytics — C++20

Учебный проект распределённой системы обработки RTSP-видео на C++20. Семь отдельных сервисов реализуют чтение видео через OpenCV, предобработку кадров 1280×720, обмен сообщениями через Kafka, тестовый inference, сохранение предсказаний, HTTP API и оркестрацию с heartbeat и автоматическим перезапуском.

Проект предназначен для изучения микросервисной архитектуры, транзакционного outbox, идемпотентности, многопоточности и восстановления после сбоев. Инструменты сборки — CMake и Docker Compose.

## Быстрый запуск

Нужны Docker Engine / Docker Desktop с Compose v2 и доступный из контейнеров RTSP-источник. В WSL следует включить интеграцию Docker Desktop с используемым дистрибутивом.

```bash
cp .env.example .env
docker compose up --build -d
curl http://localhost:8080/health
```

Система поднимает одну Kafka-ноду KRaft, Redis, шесть отдельных PostgreSQL и семь приложений. `kafka-init` создаёт четыре топика до запуска приложений. Каждый сервис имеет свою consumer group. Базы и Kafka сохраняются в именованных volumes. SQL из `sql/` применяется PostgreSQL при создании пустого volume; при изменении схемы существующие БД требуют отдельной миграции.

API по умолчанию слушает порт 8080. RTSP `localhost` внутри контейнера означает сам контейнер: для камеры указывайте доступный сетевой IP / DNS. На Docker Desktop для сервиса на хосте обычно используется `host.docker.internal`.

```bash
docker compose logs -f api orchestrator sender
docker compose down
```

`docker compose down` сохраняет данные. Удаление volumes через `down -v` полностью очищает локальную систему.

## HTTP API

Все ответы JSON имеют вид `{"status":200,"details":{"message":"..."}}`. UUID можно передавать в любом регистре. `startup` и `shutdown` асинхронно создают событие: успешный ответ означает принятие команды, а состояние нужно читать отдельным GET.

```bash
STREAM_ID=31e3d8b2-5361-4c66-a99d-0bad07f3e0c0

curl -X POST "http://localhost:8080/v1/stream/startup/$STREAM_ID" \
  -H 'Content-Type: application/json' \
  -d '{"rtsp_url":"rtsp://camera:554/live","request_id":"43beb13b-a16c-4fe0-a83a-830240310d87","name":"Камера 1"}'

curl "http://localhost:8080/v1/stream/status/$STREAM_ID"
curl "http://localhost:8080/v1/stream/prediction/$STREAM_ID"

curl -X POST "http://localhost:8080/v1/stream/shutdown/$STREAM_ID" \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"97eab56b-d1d7-4e16-89d9-84bb137121f8"}'
```

| Метод | Путь | Поведение |
| --- | --- | --- |
| POST | `/v1/stream/startup/{streamId}` | Проверяет UUID, RTSP URL и непустое `name`; создаёт `init_startup` |
| POST | `/v1/stream/shutdown/{streamId}` | Проверяет UUID; создаёт `init_shutdown` |
| GET | `/v1/stream/status/{streamId}` | Возвращает `details.status`; неизвестный поток — 404 |
| GET | `/v1/stream/prediction/{streamId}` | Возвращает `details.timestamps` только для кадров с `is_human_in_frame=true` |
| GET | `/health` | Проверяет соединение с тремя используемыми API базами; 200 / 503 |

Некорректные данные дают 400, внутренние ошибки — 500. Временные метки UTC, ISO 8601 с микросекундами. Для потока без положительных предсказаний возвращается пустой массив.

Ключ идемпотентности: **операция без streamId + request_id**. Повтор возвращает исходный код и JSON, даже если изменены тело или streamId. Один request_id можно использовать отдельно для startup и shutdown. Валидационные ошибки также сохраняются, если передан непустой строковый request_id допустимой длины. Отсутствующий ID / некорректный JSON не кэшируются. При недоступной БД сохранить ответ невозможно.

## Конвейер

```mermaid
flowchart LR
    API[api] --> AO[(api-db outbox)]
    AO --> S[sender]
    O[orchestrator] --> OO[(orchestrator-db outbox)]
    OO --> S
    S --> E[Kafka event]
    E --> O
    E --> R[frame-reader]
    E --> P[frame-preprocessor]
    E --> PR[prediction-reader]
    RTSP[RTSP] --> R
    R --> D[(data-db)]
    D --> P
    P --> D
    D --> S
    S --> F[Kafka frame-inference]
    F --> I[inference]
    I --> K[Kafka prediction-inference]
    K --> PR
    PR --> D
    S --> H[Kafka heartbeat]
    H --> O
```

- **api**: параллельные HTTP-запросы; создание outbox и сохранение ответа в одной транзакции. Конкурентные повторы сериализуются по составному первичному ключу.
- **frame-reader**: батчи по 10 кадров, JPEG, SHA-256, дедупликация внутри батча и среди сохранённых кадров своего потока. Номер кадра растёт в пределах потока. Кадры и heartbeat сохраняются атомарно.
- **frame-preprocessor**: выбирает до 10 `new` кадров с блокировкой, приводит к 1280×720, записывает `preprocessed`, frame-outbox и heartbeat в одной транзакции.
- **sender**: отдельные задачи для API events, orchestrator events, frames и heartbeats. Каждая выбирает до 50 записей за цикл; по умолчанию циклы запускаются с паузой 10 секунд. Подтверждает outbox только после delivery report Kafka. Ошибка — до трёх повторов через 10 секунд; неотправленная запись остаётся на следующий цикл. События startup/shutdown идут в порядке outbox.
- **inference**: тестовый обработчик для проверки конвейера без подключения ML-модели. Формирует текущее время ответа; чётная секунда даёт `true`, нечётная — `false`. Содержимое изображения на результат не влияет.
- **prediction-reader**: сохраняет входящий ответ в durable inbox, затем обрабатывает активные потоки. Уникальность по frame_id защищает от дубликатов; предсказание, `processed` и heartbeat записываются атомарно.
- **orchestrator**: хранит состояние, историю и три heartbeat. Метка старше 60 секунд или NULL неактуальна. Раз в минуту проверяет потоки, инициирует остановку при сбое и повторный запуск после полной остановки, если `can_restart=true`. Ручная остановка выключает автоматический перезапуск.

Рабочие сервисы восстанавливают активные задачи из своих БД после перезапуска процесса. Redis хранит `status:generation` до 30 секунд; обработчик события удаляет соответствующий ключ. При ошибке Redis читается PostgreSQL. Advisory locks защищают поток от одновременного чтения несколькими экземплярами; предобработка также блокирует выбранные строки. Все обращения приложения к PostgreSQL выполняются через `PQprepare` / `PQexecPrepared`, без ORM; кадры вставляются и обновляются батчами через JSON recordset.

Kafka-доставка — **at least once**. Outbox, inbox и уникальный frame_id делают повторную доставку безопасной. Consumer offset подтверждается после сохранения результата. При инфраструктурной ошибке процесс завершается, Compose перезапускает его, сообщение читается повторно. Невалидные сообщения фиксируются в логе без содержимого и пропускаются. INFO-логи на русском показывают количества записей/сообщений; DEBUG короткие, на английском. RTSP URL, кадры, параметры SQL и payload Kafka в логах приложения не выводятся.

## Сборка без Docker

Linux, GCC 11+ / Clang с C++20, CMake 3.20+, OpenCV 4.5.4+, libpq, librdkafka, hiredis, OpenSSL, nlohmann-json и cpp-httplib.

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build pkg-config \
  libpq-dev librdkafka-dev libhiredis-dev nlohmann-json3-dev \
  libcpp-httplib-dev libssl-dev libopencv-core-dev libopencv-imgproc-dev \
  libopencv-imgcodecs-dev libopencv-videoio-dev
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
ctest --test-dir build --output-on-failure
```

В `build/` создаются семь исполняемых файлов с именами сервисов. Для запуска вне Compose укажите DSN нужных БД и адреса Kafka / Redis. Схемы предварительно применяются вручную из `sql/`. Каждый worker использует собственную БД с `worker.sql`.

| Переменная | Значение по умолчанию / назначение |
| --- | --- |
| `API_DB_DSN` | Обязательна для api / sender |
| `ORCHESTRATOR_DB_DSN` | Обязательна для api / orchestrator / sender |
| `DATA_DB_DSN` | Обязательна для api / sender / трёх рабочих сервисов |
| `SERVICE_DB_DSN` | Собственная БД frame-reader / frame-preprocessor / prediction-reader |
| `KAFKA_BROKERS` | `kafka:9092` |
| `REDIS_HOST`, `REDIS_PORT` | `redis`, `6379` |
| `API_PORT` | `8080` |
| `LOG_LEVEL` | `INFO`; можно `DEBUG` |
| `STATUS_CACHE_TTL_SECONDS` | `30` |
| `HEARTBEAT_TTL_SECONDS` | `60` |
| `SCAN_INTERVAL_SECONDS` | `60` |
| `SEND_INTERVAL_SECONDS`, `SEND_RETRY_SECONDS` | `10`, `10` |
| `WORKER_HEARTBEAT_SECONDS` | `10` |
| `VIDEO_TIMEOUT_MS` | `5000`, диапазон 100–30000 |

Для `POSTGRES_PASSWORD` в `.env` используйте URL-safe символы: Compose подставляет пароль в URI соединения. Остальные параметры меняются в environment соответствующего сервиса.

## Проверки

```bash
# Модульные проверки UUID, base64, SHA-256, времени, контрактов и автомата состояний
ctest --test-dir build -R '^unit$' --output-on-failure

# Нужны PostgreSQL server binaries, Redis и Python 3; создаются временные БД
sudo apt-get install -y postgresql redis-server
python3 tests/local_integration.py --build-dir build

# Проверка развёрнутой системы с настоящей камерой
python3 scripts/smoke.py rtsp://camera:554/live
```

`local_integration.py` создаёт собственные PostgreSQL и Redis на свободных локальных портах, применяет схемы, проверяет конкурентную идемпотентность, outbox, историю, heartbeat, остановку / перезапуск, дедупликацию кадров и реальный OpenCV resize. Затем запускает процессы api / orchestrator / sender / frame-preprocessor / inference / prediction-reader с librdkafka mock cluster и проводит кадр до сохранённого предсказания. frame-reader отдельно проверяется на записанном видео. Временные серверы останавливаются, логи остаются в напечатанной папке `/tmp/rtsp-integration-*`. Обычный `ctest` пропускает DB-тест без явно подготовленного окружения.

Mock cluster проверяет сетевой протокол клиента Kafka, но не заменяет настоящий брокер. Полная проверка контейнеров и живого RTSP выполняется `scripts/smoke.py`.

## Архитектурные решения и ограничения

Текущая реализация рассчитана на один экземпляр каждого сервиса и одну partition каждого топика. Для масштабирования потребуются маршрутизация задач, нагрузочные проверки и настройка партиций.

Исходные и обработанные кадры хранятся в PostgreSQL. Автоматическое удаление старых кадров и записей inbox / outbox не реализовано, поэтому объём данных необходимо контролировать. При стандартной настройке отправщик передаёт до 50 кадров за цикл с паузой 10 секунд; если камера поставляет кадры быстрее, очередь растёт. Интервал отправки настраивается через `SEND_INTERVAL_SECONDS` в окружении сервиса.

Максимальное Kafka-сообщение — 12 МБ; более крупный JPEG останется в outbox с ошибкой отправки.

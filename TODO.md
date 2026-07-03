# TODO

## Сеть и кластеризация

### Транспортный слой

- [ ] Абстракция транспорта: `Transport(ABC)` — `send(bytes)`, `recv()`, `close()`
- [ ] `LocalTransport` — прямая доставка в mailbox (сейчас)
- [ ] `UnixSocketTransport` — unix-сокеты для процессов на одной ноде
- [ ] `TcpTransport` — persistent TCP между узлами, один сокет на пару узлов
- [ ] Message framing: длина (4 байта) + msgpack-тело
- [ ] Heartbeat/ping-pong для детекта мёртвых соединений
- [ ] Переподключение с exponential backoff при обрыве

### Протокол слухов (gossip) (Я мало понимаю в gossip-протоколе, секция навайбкожена)

- [ ] Gossip-сообщения: `Join`, `Leave`, `Heartbeat`, `ActorUp`, `ActorDown`, `LoadReport`
- [ ] Membership list: каждый узел знает обо всех остальных
- [ ] Lamport-часы или векторные часы для частичного порядка событий
- [ ] Анти-энтропия: периодическая синхронизация membership list между случайными узлами
- [ ] Failure detection: φ-accrual (Akka-style) вместо жёсткого таймаута
- [ ] Рантайм мониторит нагрузку на узел (CPU, memory, mailbox sizes, actor count)
- [ ] `LoadReport` рассылается через gossip для автоматической балансировки

### Управление узлом

- [ ] `ActorRuntime` — один на процесс (сейчас). `node_id` общий для процессов одной ноды
- [ ] `NodeAgent` — процесс-демон на каждом узле:
  - [ ] Владеет TCP-соединениями с другими узлами
  - [ ] Принимает входящие сообщения и маршрутизирует локальным процессам
  - [ ] Собирает метрики со всех локальных процессов
  - [ ] Участвует в gossip-протоколе
- [ ] `ProcessAgent` — менеджер внутри `ActorRuntime`, общается с `NodeAgent` через unix-сокет

### Маршрутизация сообщений

- [ ] `_route` — выбор транспорта: локальный или удалённый (msgpack → сокет)
- [ ] `Out-of-band reply-перехват` в `_route` для `Reply` — резолвить Future без mailbox
- [ ] `ref` → `ActorRef` (адрес отправителя) для кросс-нодового `send_sync`
- [ ] Dead letter queue для сообщений, адресованных несуществующим акторам
- [ ] Неизвестный `msg_type_id` → dead letter / fallback
- [ ] Backpressure: если mailbox переполнен — throttle или reject с `MailboxFullError`
- [ ] Flow control между узлами: не заливать медленный узел быстрее, чем он обрабатывает

### Singleton и scheduling (интерфейс не как приведено ниже, а придумать)

- [ ] Cluster singleton: ровно один экземпляр актора на кластер
- [ ] `Actor.schedule(interval_sec, message)` — периодическая отправка самому себе
- [ ] `Actor.schedule_once(delay_sec, message)` — отложенное сообщение

### Безопасность

- [ ] TLS для межнодовых TCP-соединений
- [ ] Mutual TLS — узлы аутентифицируют друг друга сертификатами
- [ ] Actor-level auth: `send` проверяет права отправителя (опционально)

### Observability (опционально)

- [ ] OpenTelemetry-интеграция: distributed tracing для сообщений между узлами
- [ ] Метрики: throughput, latency, mailbox sizes, crash rate — экспорт в Prometheus
- [ ] Structured logging: каждый запрос с trace_id

### Распределённая супервизия

- [ ] Супервизор и ребёнок на разных узлах — `ActorCrashed` идёт по сети
- [ ] `restart_actor` удалённо: команда на перезапуск через gossip
- [ ] Супервизор может принять решение поднять актора на другом узле
- [ ] `watch`/`unwatch` для удалённых акторов — регистрация через gossip
- [ ] `trap_exit` в распределённом контексте

### Балансировка и размещение

- [ ] `spawn` с явным указанием `node_id` и `process_id`
- [ ] `spawn` без указания — автоматический выбор по load/heuristics
- [ ] Система тегов/групп:
  - [ ] `Actor.groups: set[str]` — актор принадлежит группам
  - [ ] `spawn(..., groups={"compute", "gpu"})` — размещать на нодах группы
  - [ ] `send(target_group="compute", message)` — случайному актору группы
  - [ ] `send(target_group="compute", message, strategy="round-robin")`
- [ ] Rebalance: перемещение акторов между узлами при дисбалансе

### Event sourcing (опционально)

- [ ] `EventSourcedActor` — наследник `Actor` с журналом событий
- [ ] `persist(event)` — записать событие в журнал, применить к состоянию
- [ ] `snapshot` — периодический снимок состояния для быстрого восстановления
- [ ] Replay при рестарте: восстановить состояние из журнала
- [ ] Журнал может быть на другой ноде (удалённое хранение)

### SAGA, FSM, Retry

- [ ] `kurokoio/saga.py` — оркестратор-актор для распределённых транзакций:
  - [ ] Цепочка шагов `Step(action, compensate)`
  - [ ] Машина состояний: `PENDING → RUNNING → COMPENSATING → COMPLETED / FAILED`
  - [ ] Компенсации при откате
  - [ ] Retry для каждого шага с настраиваемой политикой
  - [ ] Таймауты на шаг
  - [ ] Persistence состояния SAGA (через event sourcing)
  - [ ] Идемпотентность шагов
- [ ] `kurokoio/fsm.py` — `FiniteStateMachine` (миксин/актор):
  - [ ] Состояния и переходы между ними
  - [ ] `on_entry(state, message)` / `on_exit(state, message)` хуки
  - [ ] Валидация: запрет перехода в недопустимое состояние
- [ ] `kurokoio/retry.py` — `RetryPolicy(ABC)`:
  - [ ] `ExponentialBackoff(max_attempts, base_delay, max_delay)`
  - [ ] `FixedDelay(delay, max_attempts)`
  - [ ] `NoRetry`
  - [ ] `CustomRetry` — пользовательский колбэк
  - [ ] Интеграция с `saga.py` и `send_sync`

## Инструменты

- [ ] REPL для подключения к кластеру — REPL как актор с возможностью отправки сообщений
- [ ] Визуальный дашборд для отладки:
  - [ ] Граф кластера: узлы, процессы, акторы, связи
  - [ ] Клик по актору → его mailbox, состояние, `_sync_queue`, watchers
  - [ ] Тепловая карта нагрузки по узлам
  - [ ] Web-интерфейс (FastAPI + WebSocket для live-обновлений)

## Примеры

- [x] `examples/` — папка с примерами использования
- [ ] `hello_world.py` — минимальный актор
- [ ] `supervision_tree.py` — дерево супервизии с разными стратегиями
- [ ] `request_reply.py` — `send_sync` / `reply` паттерн
- [ ] `linking.py` — `link` / `trap_exit`
- [ ] `pubsub.py` — группы + round-robin

### Адресация

- [ ] `ActorRef` с явным `node_id` — cross-node разрешение
- [ ] `ActorRuntime.resolve()` — локальный или удалённый lookup через gossip-cluster
- [ ] `ActorRuntime.actor_ref()` — заново ввести как lookup по gossip, если актор на другом узле
- [ ] Schema evolution: обратная совместимость `msg_type_id` при разных версиях кода на узлах
- [ ] Actor versioning: rolling upgrade без даунтайма

## Документирование

- [x] Docstrings для всех публичных классов и методов (kurokoio/ — D правила включены)
- [ ] `doctest` examples в docstrings — проверяемые примеры кода
- [x] README.md — переписать с учётом текущего API
- [ ] `docs/` — Sphinx/MkDocs с туториалом, API reference, архитектурным обзором
- [ ] SKILL для AI-агентов — инструкции по использованию kurokoio в других проектах

## Тестирование

- [ ] `testcontainers` — поднятие нескольких изолированных рантаймов в Docker
- [ ] Интеграционные тесты с 2–5 узлами: gossip, доставка сообщений, супервизия
- [ ] Chaos-тесты: kill случайного узла, проверка восстановления
- [ ] Network partition тесты: split-brain, восстановление после слияния
  - [ ] Property-based тесты для gossip-протокола (convergence, monotonicity)
  - [ ] Нагрузочные тесты: throughput сообщений/сек на разном количестве узлов
  - [ ] Мутационные тесты: mutmut/cosmic-ray для проверки качества тестов
  - [ ] Бенчмарки: сравнение latency local vs cross-node vs cross-process
  - [ ] Архитектурные тесты (arc-unit / pytest-arch):
    - [ ] Слои: `actor.py` не импортирует `supervisor.py`, `message.py` не знает про `runtime.py`
    - [ ] Package boundaries: нет циклических импортов
    - [ ] Visibility: `_`-префиксные методы не вызываются извне модуля (кроме `runtime.py`)
    - [ ] Запрет на `import` внутри функций (кроме `TYPE_CHECKING`)
    - [ ] `ActorMessage`-подклассы — только `frozen=True` dataclasses
    - [ ] `send` / `send_sync` / `reply` — только через публичные API, не через `_route` напрямую

### Fuzzing — следующие шаги

- [ ] Добавить правило краша актора — `BoomMessage` → актор падает, супервизор реагирует
- [ ] Добавить правило escalation — супервизор с `max_restarts=0` эскалирует
- [ ] Добавить правило restart — RestartStrategy перезапускает упавшего актора
- [ ] Добавить правило `kill` (сейчас только `stop_actor`)
- [ ] Рандомизировать выбор `watcher_id`/`target_id` в link/unlink — сейчас всегда middle/first
- [ ] Инвариант: после эскалации супервизор удалён из `_actors`
- [ ] Инвариант: после restart упавший актор заменён новым

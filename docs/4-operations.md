# Управление трафиком, выпуск приложения и контроль SLO

В Memory Planet можно открыть список воспоминаний или прочитать одну запись. В [требованиях](1-requirements.md) оба действия входят в сценарий С2. В [архитектуре](2-architecture.md) у них разные бюджеты задержки. Для списка (S2L) допустимы 1,5 с на p99, для карточки (S2C) — 700 мс.

На шлюзе отслеживается открытие карточки. Это действие можно выделить по одному запросу `GET /api/v1/memories/{id}`. За каждый час доля успешных запросов должна составлять не менее 99,9%. Из них не менее 99% должны уложиться в 700 мс.

[Локальная проверка для Linux, macOS и Windows](#как-повторить-проверку)

## Как проходит запрос

Пользователь выбирает воспоминание в списке. Прежде чем вернуть текст и сведения о вложениях, нужно проверить сеанс и право на чтение именно этой записи.

```mermaid
flowchart TD
    user["Браузер"] -->|"GET /api/v1/memories/{id}"| gw["Входной шлюз Istio"]
    gw -->|"1c · до 700 мс"| bff["Web BFF"]
    bff -->|"2b · до 70 мс"| idp["Identity · проверка сеанса"]
    bff -->|"3c · до 400 мс"| mem["Memories · проверка прав и чтение"]
    prom["Prometheus"] -.->|"Метрики шлюза · 15090"| gw
    prom -.->|"Приложение · 9090 и прокси · 15090"| bff
    prom -->|"Оповещения о расходе бюджета"| am["Alertmanager"]
```

Пунктир показывает, откуда Prometheus забирает метрики. На схеме для примера показан опрос Web BFF. Остальные сервисы и обработчики опрашиваются так же. [Схема размещения в prod](diagrams/deployment.svg) и [отдельный вид в LikeC4](../LikeC4/README.md) показывают также, как в кластер попадают настройки из Git.

В dev и prod балансировщик передаёт запрос в `istio-ingress`. [Gateway](../deploy/memoryplanet/templates/gateway.yaml) выбирает поды с меткой `istio=ingressgateway`, перенаправляет HTTP на HTTPS и принимает TLS 1.3 на порту 443. В [VirtualService](../deploy/memoryplanet/templates/routes.yaml) маршрут `memoryplanet-public / op-1c` направляет запрос в Web BFF на порт 8080. На весь ответ у шлюза есть 700 мс.

Web BFF получает у Identity токен для запроса от имени пользователя (2b) и обращается за карточкой к Memories (3c). На проверку сеанса и выдачу токена отведено 70 мс, на чтение — 400 мс. На сеть и обработку запроса в самом Web BFF заложено ещё 140 мс. В сумме получается 610 мс из 700 мс. Оставшихся 90 мс на повторное чтение недостаточно. В [бюджете S2C](2-architecture.md#budget-s2c) на каждый вызов предусмотрена одна попытка.

### Два уровня шифрования

И при чтении карточки, и при публикации Web BFF обращается к Memories. Время на ответ у этих операций разное. Чтобы выбрать таймаут, прокси должен различать метод и путь запроса. Но [клиент внутри Web BFF](../pkg/platform/identitytls/tls.go) устанавливает защищённое соединение, и в зашифрованном потоке этих данных не видно.

Поэтому первое TLS-соединение заканчивается внутри пода Web BFF. Прокси выбирает маршрут и устанавливает новое защищённое соединение с Memories. Путь запроса на примере чтения карточки состоит из трёх шагов.

1. В [шаблоне пода](../deploy/charts/service/templates/deployment.yaml) адреса нужных API ведут на локальный вход Envoy. Например, Web BFF обращается к `https://memories.rpc.internal:18443`. Имя разрешается в `127.0.0.1` только внутри пода.
2. [Локальный вход](../deploy/memoryplanet/templates/rpc-listeners.yaml) выбирает сертификат по имени сервера в TLS, проверяет идентификатор клиента в сертификате и сверяет HTTP-заголовок `:authority` с именем сервера. Для выбора маршрута Envoy запрашивает у Istiod таблицу HTTP-маршрутов порта `18080`. Именно здесь действуют таймаут и повторы из VirtualService.
3. [ServiceEntry и DestinationRule](../deploy/memoryplanet/templates/rpc.yaml) направляют запрос через локальный туннель. Прокси устанавливает прикладное TLS-соединение от имени вызывающего сервиса. Внутри сети Istio этот поток дополнительно защищён mTLS до прокси получателя. На порту 8443 Memories по-прежнему проверяет клиентский сертификат Web BFF.

Web BFF не получает закрытый ключ Memories. Для локального входа [выпускается отдельный сертификат](../deploy/bootstrap/rpc.py), пригодный только для роли сервера и имени `memories.rpc.internal`.

Перед первым выпуском нужны шаги `prepare-rpc` и `apply-rpc` из [инструкции по подготовке](adr/0010-staged-deployment.md). Сертификаты хранятся вне Git. При смене ключей нужно обновить секреты и перезапустить поды с новой ревизией конфигурации.

Ресурс EnvoyFilter зависит от версии Envoy. При смене версии Istio в dev нужно проверить, что прокси принял конфигурацию, видит таблицу `18080` и кластер `outbound|8443||memories.memoryplanet-app.svc.cluster.local`. Затем нужно открыть карточку и проверить в журнале прокси, что запрос прошёл по `op-3c`. Локальная проверка манифестов не подтверждает установку TLS-соединения в кластере.

### MAPPING. От контракта до маршрута

В таблице указаны номера из [CONTRACTS](2-architecture.md#5-contracts-операции-идемпотентность-и-ошибки). Идемпотентность означает, что повтор с теми же параметрами сохраняет результат операции в хранилище. Подписанная ссылка или токен при этом могут измениться. Для записи с ключом нужно передать тот же ключ и то же содержимое.

В третьем столбце по порядку указаны бюджет связи, время одной попытки, число попыток и пауза. Все значения времени даны в миллисекундах. В [исходных данных маршрутов](../deploy/memoryplanet/routes.yaml) `timeout` ограничивает весь запрос. Поле `attempts` считает только повторы после первой попытки. Например, `700 / 700 / 1 / 0` в строке 1c означает, что весь бюджет отдан одной попытке. У Istio для неё стоит `attempts: 0`. Если шлюз получит ошибку, он передаст её клиенту без второго обращения к Web BFF.

| Связь | Операция и идемпотентность | Бюджет / попытка / число / пауза | VirtualService / маршрут | timeout | retries |
| --- | --- | --- | --- | --- | --- |
| 1a | `getMapMemories`, да (чтение) | 1500 / 1500 / 1 / 0 | `memoryplanet-public` / `op-1a` | `1500ms` | `attempts: 0` |
| 1b | `getMemories`, да (чтение) | 1500 / 1500 / 1 / 0 | `memoryplanet-public` / `op-1b` | `1500ms` | `attempts: 0` |
| 1c | `getMemoriesId`, да (чтение) | 700 / 700 / 1 / 0 | `memoryplanet-public` / `op-1c` | `700ms` | `attempts: 0` |
| 1d | `postMemories`, да (ключ запроса) | 700 / 700 / 1 / 0 | `memoryplanet-public` / `op-1d` | `700ms` | `attempts: 0` |
| 1e | `postMemoriesIdPublish`, да (ключ запроса) | 700 / 700 / 1 / 0 | `memoryplanet-public` / `op-1e` | `700ms` | `attempts: 0` |
| 1f | `postMemoriesIdUploads`, да (ключ запроса) | 1800 / 1800 / 1 / 0 | `memoryplanet-public` / `op-1f` | `1800ms` | `attempts: 0` |
| 1g | `postUploadsIdPartUrls`, да (та же часть файла) | 800 / 800 / 1 / 0 | `memoryplanet-public` / `op-1g` | `800ms` | `attempts: 0` |
| 1h | `postUploadsIdComplete`, да (ключ запроса) | 800 / 800 / 1 / 0 | `memoryplanet-public` / `op-1h` | `800ms` | `attempts: 0` |
| 1i | `getUploadsId`, да (чтение) | 800 / 800 / 1 / 0 | `memoryplanet-public` / `op-1i` | `800ms` | `attempts: 0` |
| 1j | `putAccessCategoriesIdGrants`, да (ключ запроса) | 800 / 800 / 1 / 0 | `memoryplanet-public` / `op-1j` | `800ms` | `attempts: 0` |
| 1k | `getOperationsId`, да (чтение) | 600 / 600 / 1 / 0 | `memoryplanet-public` / `op-1k` | `600ms` | `attempts: 0` |
| 1l | `postMapClustersExpand`, да (чтение) | 1500 / 1500 / 1 / 0 | `memoryplanet-public` / `op-1l` | `1500ms` | `attempts: 0` |
| 2a | `checkSession`, да (чтение) | 70 / 70 / 1 / 0 | `rpc-identity` / `op-2a` | `70ms` | `attempts: 0` |
| 2b | `issueDelegation`, да (те же полномочия) | 70 / 70 / 1 / 0 | `rpc-identity` / `op-2b` | `70ms` | `attempts: 0` |
| 3a | `getMapMemories`, да (чтение) | 1100 / 1100 / 1 / 0 | `rpc-memories` / `op-3a` | `1100ms` | `attempts: 0` |
| 3b | `getMemories`, да (чтение) | 1100 / 1100 / 1 / 0 | `rpc-memories` / `op-3b` | `1100ms` | `attempts: 0` |
| 3c | `getMemoriesId`, да (чтение) | 400 / 400 / 1 / 0 | `rpc-memories` / `op-3c` | `400ms` | `attempts: 0` |
| 3d | `postMemories`, да (ключ запроса) | 350 / 350 / 1 / 0 | `rpc-memories` / `op-3d` | `350ms` | `attempts: 0` |
| 3e | `postMemoriesIdPublish`, да (ключ запроса) | 350 / 350 / 1 / 0 | `rpc-memories` / `op-3e` | `350ms` | `attempts: 0` |
| 3f | `postMemoriesIdUploads`, да (ключ запроса) | 1500 / 1500 / 1 / 0 | `rpc-memories` / `op-3f` | `1500ms` | `attempts: 0` |
| 3g | `putAccessCategoriesIdGrants`, да (ключ запроса) | 500 / 500 / 1 / 0 | `rpc-memories` / `op-3g` | `500ms` | `attempts: 0` |
| 3h | `getOperationsId`, да (чтение) | 330 / 330 / 1 / 0 | `rpc-memories` / `op-3h` | `330ms` | `attempts: 0` |
| 3i | `postMapClustersExpand`, да (чтение) | 1100 / 1100 / 1 / 0 | `rpc-memories` / `op-3i` | `1100ms` | `attempts: 0` |
| 4a | `postUploadsIdPartUrls`, да (та же часть файла) | 450 / 450 / 1 / 0 | `rpc-media` / `op-4a` | `450ms` | `attempts: 0` |
| 4b | `postUploadsIdComplete`, да (ключ запроса) | 450 / 450 / 1 / 0 | `rpc-media` / `op-4b` | `450ms` | `attempts: 0` |
| 4c | `getUploadsId`, да (чтение) | 450 / 450 / 1 / 0 | `rpc-media` / `op-4c` | `450ms` | `attempts: 0` |
| 4d | `readAdminQuotas`, да (чтение) | 450 / 450 / 1 / 0 | `rpc-media` / `op-4d` | `450ms` | `attempts: 0` |
| 4e | `readQuotaAudit`, да (чтение) | 450 / 450 / 1 / 0 | `rpc-media` / `op-4e` | `450ms` | `attempts: 0` |
| 5a | `getMapCities`, да (чтение) | 1000 / 1000 / 1 / 0 | `rpc-discovery` / `op-5a` | `1000ms` | `attempts: 0` |
| 6a | `checkSubjects`, да (чтение) | 100 / 100 / 1 / 0 | `rpc-identity` / `op-6a` | `100ms` | `attempts: 0` |
| 7a | `checkMediaAuthority`, да (чтение) | 80 / 80 / 1 / 0 | `rpc-identity` / `op-7a` | `80ms` | `attempts: 0` |
| 8a | `findCandidates`, да (чтение) | 250 / 250 / 1 / 0 | `rpc-discovery` / `op-8a` | `250ms` | `attempts: 0` |
| 9a | `prepareUpload`, да (`upload_id` и хеш) | 650 / 650 / 1 / 0 | `rpc-media` / `op-9a` | `650ms` | `attempts: 0` |
| 9b | `inspectAttachments`, да (чтение) | 250 / 250 / 1 / 0 | `rpc-media` / `op-9b` | `250ms` | `attempts: 0` |
| 9c | `readReadyAsset`, да (чтение) | 250 / 250 / 1 / 0 | `rpc-media` / `op-9c` | `250ms` | `attempts: 0` |
| 10a | `authorizeUpload`, да (чтение) | 150 / 150 / 1 / 0 | `rpc-memories` / `op-10a` | `150ms` | `attempts: 0` |
| 10b | `authorizeContent`, да (чтение) | 300 / 300 / 1 / 0 | `rpc-memories` / `op-10b` | `300ms` | `attempts: 0` |
| 23a | `appendPrivacy`, да (`event_id` и `digest`) | 500 / 200 / 2 / 50 | `rpc-privacy-journal` / `op-23a` | `500ms` | `attempts: 1`, `perTryTimeout: 200ms`, `retryOn: 503,504,connect-failure,reset,refused-stream`, `backoff: 50ms` |
| 25a | `appendPrivacy`, да (`event_id` и `digest`) | 500 / 500 / 1 / 0 | `rpc-privacy-journal` / `op-25a` | `500ms` | `attempts: 0` |
| 26a | `appendPrivacy`, да (`event_id` и `digest`) | 500 / 500 / 1 / 0 | `rpc-privacy-journal` / `op-26a` | `500ms` | `attempts: 0` |
| 32a | `readProjectionDelta`, да (чтение) | 500 / 500 / 1 / 0 | `rpc-memories` / `op-32a` | `500ms` | `attempts: 0` |

Memories, Identity и Media отправляют одну и ту же команду `PUT /internal/v1/events/{id}`. Istio различает их по метке `app.kubernetes.io/name` вызывающего пода.

Только на связи 23a у Memories есть запас на повтор. Две попытки по 200 мс и базовая пауза 50 мс занимают 450 мс из 500 мс. [Клиент журнала](../pkg/platform/privacysink/client.go) вызывает `Do` один раз. При повторе журнал сверяет идентификатор и контрольную сумму события. Если квитанция потерялась, журнал вернёт её ещё раз без второй записи. У Identity и Media на весь вызов есть одна попытка. Для остальных путей без отдельного бюджета повторы отключены, срок определяет клиент.

У [внутреннего HTTP-клиента](../pkg/platform/servicehttp/rpc.go) по умолчанию есть 2 с на вызов. Это верхняя граница ожидания. Клиент не запускает собственный цикл повторов поверх политики Istio.

В нескольких местах пути в клиенте и спецификации различаются.

- Для 4d [Web BFF](../services/web-bff/internal/transport/administration.go) использует `POST /internal/v1/quotas:batch`. Помимо контрактного пути, для этого адреса есть маршрут `op-quota-batch` с тем же лимитом 450 мс.
- Для 4e задан путь из спецификации Media. Текущая панель управления читает журнал действий через Identity. Метод Media `POST /internal/v1/audit:page` возвращает отдельную страницу аудита. Для него действует маршрут `op-audit-page` с лимитом 450 мс.
- Перед 9a клиент резервирует место через `PUT /internal/v1/uploads/{id}`. Маршрут `op-upload-reserve` ограничивает этот шаг 650 мс. Общий срок операции ограничен запросом на подготовку загрузки.

### Где заданы таймауты вне Istio

- **11–14, PostgreSQL.** Срок операции ограничивает контекст запроса. [Повтор допуска к шарду](../pkg/platform/shards/admission_retry.go) возможен до начала транзакции. Уже выполненные изменения повторно не отправляются.
- **15 и 16, файлы.** [Клиент S3](../services/media/internal/s3store/store.go) разрешает до трёх попыток SDK. На соединение отведено 5 с, на ожидание заголовков ответа — 10 с. [Браузер](../web/src/features/media/upload.ts) делает до трёх попыток загрузить часть файла с паузами 500 и 1 000 мс. Настройки этих клиентов могут отличаться от расчёта одной попытки в BUDGET. Шлюз обрабатывает запросы на подготовку и завершение загрузки, сами части файла проходят мимо него.
- **24a и 33a, сохранность журнала.** На [запись реплики](../services/privacy-journal/internal/journal/remote.go) отведено 150 мс. [Фиксация квитанции](../services/privacy-journal/internal/witness/ledger.go) имеет общий срок 150 мс. [Клиент хранилища](../services/privacy-journal/internal/witness/object_store.go) не повторяет запросы сам.
- **27, Redis.** [Поиск кандидатов](../services/discovery/internal/candidatecache/service.go) ограничен 20 мс. В [клиенте Redis](../services/discovery/internal/candidatecache/redis.go) автоматические повторы выключены.
- **28–30, карта и поиск.** Таймауты источника тайлов задаёт провайдер [CDN](../db/cdn.md). Браузер получает адрес Photon из [настроек Discovery](../services/discovery/internal/config/config.go). Срок ожидания в 10 с для обращения к провайдеру задаёт [клиент поиска](../web/src/map/search.ts).
- **31, почта.** [SMTP-клиент](../services/identity/internal/mail/smtp.go) отводит 5 с на соединение и 10 с на обмен с сервером. Повторную доставку организует фоновый обработчик.

Связи 17–22 асинхронные. За повторную доставку событий отвечают [издатель и потребитель JetStream](../pkg/platform/events/). Эти попытки не входят в политику HTTP-маршрутов.

### POOL. Защита Web BFF от перегрузки

Web BFF одновременно обслуживает короткие запросы карточек и долгие передачи файлов. Пока один под передаёт видео, другой может успеть обработать несколько запросов на чтение карточек. Поэтому [правило `web-bff-mesh`](../deploy/memoryplanet/templates/gateway.yaml) учитывает текущую занятость пода. Лимиты действуют в каждом прокси для выбранного кластера назначения.

| Поле DestinationRule | Значение | Как влияет на запросы |
| --- | --- | --- |
| `trafficPolicy.loadBalancer.simple` | `LEAST_REQUEST` | При равных весах Envoy сравнивает случайно выбранные экземпляры и предпочитает тот, у которого меньше активных запросов. |
| `trafficPolicy.connectionPool.tcp.maxConnections` | 256 | Ограничивает число соединений с Web BFF. Прокси не открывает новые сокеты без ограничений при замедлении сервиса. |
| `trafficPolicy.connectionPool.http.http1MaxPendingRequests` | 128 | Если все соединения заняты и очередь заполнена, следующий запрос получит отказ. |
| `trafficPolicy.connectionPool.http.http2MaxRequests` | 512 | Ограничивает число одновременных запросов к сервису, в том числе при передаче нескольких запросов через одно соединение. |
| `trafficPolicy.outlierDetection.consecutive5xxErrors` | 5 | После пяти ответов 5xx подряд от одного пода прокси может временно перестать направлять ему запросы. |
| `trafficPolicy.outlierDetection.interval` | `5s` | Прокси пересматривает состояние исключённых экземпляров каждые пять секунд. |
| `trafficPolicy.outlierDetection.baseEjectionTime` | `30s` | Первый период исключения длится около 30 секунд. При повторных сбоях срок растёт. |
| `trafficPolicy.outlierDetection.maxEjectionPercent` | 20 | Прокси может исключить до 20% экземпляров. При одной реплике в dev исключить единственный под при таком лимите нельзя. |

## Как Argo CD выпускает изменения

В dev и prod [Terraform устанавливает Argo CD](../infra/platform/argocd.tf) в основной кластер каждого окружения. В резервном кластере контроллера Argo CD нет. Адрес `https://kubernetes.default.svc` одинаков в обоих окружениях, потому что каждый контроллер обращается к API своего кластера.

[Helm-релиз `memoryplanet-gitops`](../infra/platform/application.tf#L73-L104) создаёт в каждом основном кластере два объекта `Application`. Оба читают один репозиторий и одну ревизию, но следят за разными каталогами.

- [`memoryplanet`](../deploy/argocd/templates/application.yaml) собирает [общий чарт](../deploy/memoryplanet/) с [профилем dev](../deploy/memoryplanet/values-dev.yaml) или [профилем prod](../deploy/memoryplanet/values-prod.yaml). Через `valuesObject` Terraform передаёт адреса и параметры окружения. Сервисы, обработчики и их ServiceMonitor попадают в `memoryplanet-app`. В `istio-ingress` попадают Gateway и Telemetry. Сам входной шлюз устанавливает Terraform.
- [`memoryplanet-monitoring`](../deploy/argocd/templates/monitoring.yaml) выбирает в [каталоге мониторинга](../monitoring/) файлы `scrape/*.yaml` и `rules/*.yaml`. Это готовые манифесты PodMonitor и PrometheusRule. Их можно синхронизировать независимо от миграций приложения. [Тестовые данные для promtool](../tools/platform/s2c-prometheus-tests.yaml) лежат вне этого каталога и в кластер не попадают.

### Как выбирается версия для выпуска

Terraform регистрирует приложения, когда `deploy_workloads=true` и задана [`gitops_revision`](../infra/platform/variables.tf#L255-L266). Её значение попадает в `spec.source.targetRevision` обоих приложений. По умолчанию переменная пуста, поэтому при подготовке платформы Terraform устанавливает Argo CD без этих двух приложений.

1. При [первичном размещении данных](adr/0010-staged-deployment.md#первый-запуск-через-argo-cd) в пустой базе (`initialize_placement=true`) нужен полный SHA коммита. Так миграции и сервисы берутся из одной версии, даже если за время установки в ветке появятся новые коммиты.
2. После инициализации нужно установить `initialize_placement=false` и выбрать [ветку выпуска](adr/0010-staged-deployment.md#одна-конфигурация-выпуска), которая указывает на тот же коммит. В [профиле dev](../deploy/argocd/values-dev.yaml) указана `refs/heads/releases/dev`, в [профиле prod](../deploy/argocd/values-prod.yaml) — `refs/heads/releases/prod`. Ветки нужно создать заранее. Если приняты другие имена, в `gitops_revision` указывается полная ссылка на нужную ветку. Terraform передаёт выбранную ревизию вместо значения из профиля.

Отдельные ветки позволяют проверить новый образ и изменения чарта в dev. После проверки в prod переносятся те же изменения и тот же тег образа. Если оставить в `gitops_revision` фиксированный SHA, новые коммиты в ветке не попадут в кластер.

### Что обновляется автоматически

При регистрации Terraform включает [автоматическую синхронизацию](../deploy/argocd/templates/_sync.tpl) в обоих окружениях. При отдельной сборке чарта без параметров Terraform она [отключена](../deploy/argocd/values.yaml). В этой схеме решение о выпуске в prod принимается при слиянии изменений в ветку prod. Дополнительное подтверждение в Argo CD не требуется.

Например, для изменения порога оповещения достаточно исправить [правило](../monitoring/rules/s2c.yaml) и проверить его в dev. Когда изменение попадёт в ветку prod, `memoryplanet-monitoring` обновит PrometheusRule, а Prometheus Operator передаст правила в Prometheus. Пересборка образов и запуск Terraform для этого не нужны.

Если вручную изменить управляемый ресурс в кластере, Argo CD вернёт его к состоянию из Git (`selfHeal`). Ресурсы, удалённые из Git, он удалит в конце синхронизации, когда новые ресурсы будут готовы (`prune`, `PruneLast`). Пустой результат сборки не даёт удалить всё приложение. Если объект уже принадлежит другому приложению, синхронизация останавливается.

### Как обновляются сами Application

Оба объекта `Application`, их проекты `AppProject` и права контроллера находятся в [чарте регистрации](../deploy/argocd/). Им управляет Terraform. Для двух приложений с заранее известными каталогами и параметрами окружения достаточно одного Helm-релиза. Корневое приложение (App of Apps) и `ApplicationSet` здесь не используются.

Например, если изменился [шаблон Application](../deploy/argocd/templates/application.yaml), одного коммита в ветке выпуска недостаточно. Ни одно из приложений не следит за каталогом `deploy/argocd/`. Terraform вычисляет контрольную сумму файлов этого каталога и передаёт её в `chartRevision`. Поэтому при запуске из обновлённой копии проекта `terraform plan` покажет изменение `helm_release.gitops`, а `terraform apply` обновит релиз. Отдельно выполнять `helm upgrade` или `kubectl apply` для Application не требуется.

### Какие права нужны для развёртывания

[Проект мониторинга](../deploy/argocd/templates/monitoring.yaml) разрешает управлять только PodMonitor и PrometheusRule в `monitoring`. Изменение правил через этот проект не даёт права менять Deployment приложения.

[Проект приложения](../deploy/argocd/templates/project.yaml) ограничивает источник Git, кластер, пространства имён и виды ресурсов. [Роли Kubernetes](../deploy/argocd/templates/permissions.yaml) уточняют права на запись в каждом пространстве имён. Например, в `istio-ingress` можно менять только Gateway и Telemetry. При включении отдельного пробера добавляются права на его ресурсы в `monitoring`. Права на запись Secret и создание общекластерных объектов этим проектам не нужны.

### Кто управляет числом реплик

В dev чарт берёт число реплик из поля `replicaCount` в профиле окружения. В этом профиле отключены HorizontalPodAutoscaler (HPA) и PodDisruptionBudget, поэтому проект Argo CD и роль контроллера не дают права изменять эти ресурсы.

В prod у каждой из 14 ролей приложения есть свой HPA. Он подбирает число реплик по загрузке процессора. [Шаблон Deployment](../deploy/charts/service/templates/deployment.yaml) опускает `spec.replicas`, а [Application](../deploy/argocd/templates/application.yaml) исключает это поле из сравнения только у целей HPA. Параметр `RespectIgnoreDifferences=true` сохраняет значение и при записи. Например, если HPA увеличил число реплик Web BFF перед выпуском, обновление образа не вернёт их к минимуму.

Для Memories в prod установлены границы от 378 до 474 подов. [Расчёт по операциям LOAD](3-platform.md#сколько-запросов-выдержит-реплика-memories) даёт 769 запросов/с на под при целевых 70% CPU. Минимум покрывает пик при потере зоны. [Верхняя граница](3-platform.md#какую-нагрузку-покрывает-максимум-hpa) позволяет заранее подготовиться к росту потока на 25% с тем же запасом на отказ. Argo CD применяет обе границы из Git, а текущее число реплик в этих пределах выбирает HPA.

## Как Prometheus находит источники

В [dev](../infra/platform/monitoring-values-dev.yaml) и [prod](../infra/platform/monitoring-values-prod.yaml) чарт kube-prometheus-stack создаёт Prometheus с пустыми селекторами `serviceMonitorSelector`, `podMonitorSelector`, `ruleSelector` и соответствующими селекторами пространств имён. Значение `{}` разрешает выбор независимо от меток, включая `release`. Дальше каждый монитор выбирает свои цели.

[ServiceMonitor](../deploy/charts/service/templates/monitoring.yaml) находит Service по паре меток. В таблице A означает `app.kubernetes.io/instance=memoryplanet`, N — `app.kubernetes.io/name`.

У [диагностического Service](../deploy/charts/service/templates/service.yaml) порт `http-metrics` ведёт на порт `diagnostics` контейнера (9090). У публичного и внутреннего API такого порта в Service нет. Поэтому даже при совпадении меток остаётся одна цель на под.

[PodMonitor шлюза](../monitoring/scrape/gateway.yaml) выбирает поды в `istio-ingress`, [PodMonitor прокси](../monitoring/scrape/sidecars.yaml) — в `memoryplanet-app`. В обоих случаях `http-envoy-prom` указывает на 15090. К рядам добавляется `mp_origin=ingress` или `mp_origin=sidecar`. Так один запрос, замеченный на нескольких участках пути, входит в SLI только на шлюзе.

### SCRAPE. Источники метрик

| Источник | Вид и имя | Селектор | Порт | Путь | Интервал |
| --- | --- | --- | --- | --- | --- |
| Входной шлюз | PodMonitor `memoryplanet-gateway` | `istio=ingressgateway`, `app=istio-ingressgateway` | `http-envoy-prom` | `/stats/prometheus` | 15s |
| API `web-bff` | ServiceMonitor `web-bff` | A, `N=web-bff` | `http-metrics` | `/metrics` | 15s |
| API `identity` | ServiceMonitor `identity` | A, `N=identity` | `http-metrics` | `/metrics` | 15s |
| API `memories` | ServiceMonitor `memories` | A, `N=memories` | `http-metrics` | `/metrics` | 15s |
| API `media` | ServiceMonitor `media` | A, `N=media` | `http-metrics` | `/metrics` | 15s |
| API `discovery` | ServiceMonitor `discovery` | A, `N=discovery` | `http-metrics` | `/metrics` | 15s |
| API `archives` | ServiceMonitor `archives` | A, `N=archives` | `http-metrics` | `/metrics` | 15s |
| API `privacy-journal` | ServiceMonitor `privacy-journal` | A, `N=privacy-journal` | `http-metrics` | `/metrics` | 15s |
| Обработчик `identity-worker` | ServiceMonitor `identity-worker` | A, `N=identity-worker` | `http-metrics` | `/metrics` | 15s |
| Обработчик `memories-worker` | ServiceMonitor `memories-worker` | A, `N=memories-worker` | `http-metrics` | `/metrics` | 15s |
| Обработчик `discovery-projector` | ServiceMonitor `discovery-projector` | A, `N=discovery-projector` | `http-metrics` | `/metrics` | 15s |
| Обработчик `media-control` | ServiceMonitor `media-control` | A, `N=media-control` | `http-metrics` | `/metrics` | 15s |
| Обработчик `media-transfer` | ServiceMonitor `media-transfer` | A, `N=media-transfer` | `http-metrics` | `/metrics` | 15s |
| Обработчик `media-codec` | ServiceMonitor `media-codec` | A, `N=media-codec` | `http-metrics` | `/metrics` | 15s |
| Обработчик `archives-worker` | ServiceMonitor `archives-worker` | A, `N=archives-worker` | `http-metrics` | `/metrics` | 15s |
| Прокси всех 14 ролей выше | PodMonitor `memoryplanet-sidecars` | A, `memoryplanet.io/metrics=application` | `http-envoy-prom` | `/stats/prometheus` | 15s |

В [PeerAuthentication](../deploy/memoryplanet/templates/gateway.yaml) для приложения действует `STRICT`. Единственное исключение — порт 9090. Порт 15090 принадлежит самому прокси и не требует исключения из mTLS приложения.

[NetworkPolicy](../deploy/memoryplanet/templates/network-policy.yaml) разрешает вход на оба порта только подам с меткой `app.kubernetes.io/name=prometheus` из `monitoring`. В этом пространстве имён автоматическая инъекция прокси выключена. Prometheus опрашивает приложение и прокси раздельно. Сбор объединённых метрик на порту 15020 выключен.

Между опросами проходит 15 с, на ответ отведено 5 с. Самое короткое окно `rate` длится 2 мин. За это время обычно набирается восемь измерений. Даже при пропуске одного опроса остаётся семь. За 10 мин получается 40 измерений, за час — 240.

## Какие открытия карточки считаются успешными

В [таблице METRICS](2-architecture.md) клиент в точке M1 проверяет конечный результат действия. Для этих правил точку измерения перенесли на шлюз. [Telemetry](../deploy/memoryplanet/templates/telemetry.yaml) добавляет метку `scenario="S2C"` к счётчику запросов и гистограмме длительности.

Условие проверяет метод GET и путь с одним сегментом после `/api/v1/memories/`. Параметр `owner_id` в строке запроса не влияет на отбор. Идентификаторы записей и пользователей в метки не попадают.

Шлюз измеряет время от получения запроса до конца ответа. Он не видит сбой до входа в кластер, загрузку вложений и отрисовку карточки в браузере. Поэтому эти показатели отвечают на вопрос о качестве HTTP-ответов. Проверка полного пользовательского пути и годовой доступности остаётся за [контрольными пробами](adr/0011-calendar-journey-totals.md).

**Доступность.** Успехом считается HTTP 200 без флагов ошибки Envoy (`response_flags="-"`). Знаменатель включает все ответы 200, коды 408, 429, 5xx и код 0 при обрыве до ответа. Например, 200 с признаком обрыва попадает только в знаменатель. Отказы в доступе, ошибки ввода и другие ожидаемые 4xx исключены. Доля ошибок равна единице минус доля успехов.

**Задержка.** Среди успешных ответов гистограмма показывает, сколько уложилось в 700 мс включительно. Для этого в настройках шлюза для [dev](../infra/platform/gateway-values-dev.yaml) и [prod](../infra/platform/gateway-values-prod.yaml) добавлена [граница бакета](https://istio.io/latest/docs/reference/config/annotations/#SidecarStatsHistogramBuckets) 700. Бакет `le="+Inf"` учитывает все успешные ответы. Если из 100 ответов 98 уложились в 700 мс, доля медленных ответов равна `1 − 98 / 100 = 2%`. Это больше допустимого 1%, поэтому цель по p99 не выполнена.

При сборе гистограмм [Prometheus 3 приводит целые границы к дробной записи](https://prometheus.io/docs/prometheus/latest/migration/). Шлюз может отдать `le="700"`, а в хранилище окажется `le="700.0"`. Поэтому во всех трёх окнах правило принимает оба варианта. Числовой порог остаётся равным 700 мс.

Сначала `rate` учитывает сбросы счётчика каждой реплики, затем `sum` складывает скорости. Благодаря этому под с одним запросом не получает такой же вес, как под с тысячей. Если знаменатель равен нулю, показатель отсутствует. Если все запросы завершились ошибкой, доля ошибок равна 100%, а задержку успешных ответов вычислить нельзя.

### SLI. Часовые показатели и расход бюджета

Оба ряда и оба оповещения определены в [monitoring/rules/s2c.yaml](../monitoring/rules/s2c.yaml). Число допустимых сбоев округлено вниз по [таблице SLO](2-architecture.md#8-slo-и-бюджеты-ошибок). При другой нагрузке меняется допустимое число событий, доля остаётся прежней.

| НФТ | SLO и окно | Бюджет ошибок | Ряд за час и файл | Бакет | Алерт | Окна и порог | severity |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Раздел 7, ERR-S2C | Успешны ≥ 99,9% за час | 0,1%, до 41 666 ошибок на 41 666 667 запросов | `mp:s2c_error_ratio:rate1h`, [s2c.yaml](../monitoring/rules/s2c.yaml) | — | `MemoryPlanetS2CErrorBurn` | 10 и 2 мин, оба > 3× | `page` |
| Раздел 6, LAT-S2C-99 | p99 ≤ 700 мс за час | 1%, до 416 666 медленных ответов на 41 666 667 успешных | `mp:s2c_slow_ratio:rate1h`, [s2c.yaml](../monitoring/rules/s2c.yaml) | 700 мс | `MemoryPlanetS2CLatencyBurn` | 10 и 2 мин, оба > 3× | `page` |

### Когда придёт уведомление

Скорость расходования бюджета показывает, во сколько раз фактическая доля ошибок превышает допустимую. Например, за 10 мин на шлюз пришло 10 000 учитываемых запросов. Из них 40 завершились ошибкой. Доля ошибок составила 0,4%, а допустимая доля равна 0,1%. Значит, бюджет расходуется в четыре раза быстрее.

При равномерном потоке за час придёт 60 000 запросов. Бюджет на час составит 60 ошибок, из которых 40 уже произошли за 10 мин. Чтобы понять, продолжается ли сбой, Prometheus отдельно смотрит на последние 2 мин. Если из 2 000 запросов ошибкой закончились восемь, доля и здесь равна 0,4%. Оповещение сработает. Если ошибок было шесть, доля составит ровно 0,3%. Этого для срабатывания недостаточно.

Алерт срабатывает, только если в обоих окнах коэффициент расхода больше трёх. Для ошибок граница составляет 0,3%, для задержки — 3%. При равномерной нагрузке и трёхкратном расходе за 10 мин уйдёт половина бюджета, за 20 мин — весь бюджет.

Длинное окно сглаживает короткие всплески. Короткое позволяет снять оповещение, как только в нём доля ошибок вернётся к порогу или опустится ниже. Перед сравнением коэффициент округляется до шестого знака, чтобы погрешность вычисления на самой границе не вызвала тревогу.

Prometheus Operator находит PrometheusRule в `monitoring` и передаёт группы правил Prometheus. В одной группе каждые 15 с сначала вычисляются доли за час, 10 и 2 мин, затем проверяются оба условия оповещения.

Prometheus направляет сигнал в доступный в кластере Alertmanager. В профилях указан Service `alertmanager`, пространство имён `monitoring`, порт `web`, API v2. Если у существующего сервиса другое имя, нужно изменить `alertingEndpoints`.

Часовое окно укладывается в срок хранения prod, равный семи суткам. Для каждой из двух реплик Prometheus предусмотрен свой том на 4 ТиБ. В настройках задано `retentionSize: 3TB`. [Расчёт памяти и диска](3-platform.md#сбор-метрик-и-ресурсы-prometheus) учитывает метрики шлюза и прокси. После запуска часовой показатель отражает только уже накопленные измерения.

### Как найти причину срабатывания

При `MemoryPlanetS2CErrorBurn` сначала нужно разделить ответы шлюза по коду и флагам Envoy. В интерфейсе Prometheus это можно проверить таким запросом.

```promql
sum by (response_code, response_flags) (
  rate(istio_requests_total{mp_origin="ingress", scenario="S2C"}[2m])
)
```

Результат показывает число ответов в секунду для каждой пары значений. Например, при росте числа ответов 503 нужно проверить, были ли у шлюза доступные поды Web BFF. Затем можно сопоставить ошибки на шлюзе с метриками самих сервисов. Фильтр `mp_origin="ingress"` важен и здесь. Без него один вызов можно посчитать на нескольких прокси.

Оповещение `MemoryPlanetS2CLatencyBurn` означает, что слишком много успешных чтений заняло больше 700 мс. Сначала нужно сравнить длительность запроса на шлюзе и в Web BFF, затем проверить время выдачи токена в Identity и чтения записи в Memories. Складывать p99 отдельных сервисов нельзя. Самые медленные запросы в них могут относиться к разным открытиям карточки.

Если график пустой, сначала нужно проверить состояние целей в Prometheus и наличие запросов S2C за выбранный период. При отсутствии трафика нельзя сделать вывод, что все запросы прошли успешно.

## Как повторить проверку

Один запуск охватывает оба окружения, `dev` и `prod`. Для этого достаточно Docker с Buildx и доступа в интернет. Кластер Kubernetes, учётная запись Selectel, `kubeconfig`, файлы с секретами и готовые образы Memory Planet не нужны. Команды не создают облачных ресурсов.

### 1. Подготовка

| Система | Что требуется |
| --- | --- |
| Linux | [Docker Engine с плагином Buildx](https://docs.docker.com/engine/install/) или Docker Desktop. У текущего пользователя должен быть доступ к запущенному Docker. Для команд подходит Bash. |
| macOS | [Docker Desktop для процессора Mac](https://docs.docker.com/desktop/setup/install/mac-install/). После запуска Docker Desktop команды можно выполнять в «Терминале». |
| Windows | [Docker Desktop с WSL 2](https://docs.docker.com/desktop/setup/install/windows-install/) в режиме Linux-контейнеров. Команды выполняются в PowerShell. При первой установке WSL может потребоваться перезагрузка. |

На всех трёх системах используется образ `linux/amd64`, поэтому внутри совпадают версии программ и архитектура провайдеров Terraform. На Apple Silicon Docker Desktop запускает образ [через эмуляцию](https://docs.docker.com/build/building/multi-platform/). Сборка там может занять больше времени.

Для начала нужно проверить, что клиент видит сервер Docker, а сборщик поддерживает `linux/amd64`. В выводе первой команды должны быть разделы `Client` и `Server`, в выводе последней — `linux/amd64` в строке `Platforms`.

```text
docker version
docker buildx version
docker buildx inspect --bootstrap
```

Если раздела `Server` нет, нужно запустить Docker Desktop или службу Docker Engine и проверить права доступа. Если в списке нет `linux/amd64`, нужен сборщик с поддержкой этой платформы. На Linux с ARM для этого подходит [эмуляция через QEMU](https://docs.docker.com/build/building/multi-platform/#qemu).

### 2. Копия проекта

На странице ветки [`homework-4`](https://github.com/Zeldrizz/memory-planet/tree/homework-4) архив доступен в меню **Code → Download ZIP**. После распаковки нужно открыть терминал в каталоге, где рядом лежат `go.work`, `deploy`, `infra`, `scripts` и `tools`. В этом случае Git не нужен.

Вместо скачивания архива можно воспользоваться [Git](https://git-scm.com/downloads). Команды выполняются в каталоге, где нужно создать папку проекта. Параметр `core.autocrlf=false` сохраняет окончания строк LF в скриптах и шаблонах, в том числе на Windows.

```text
git clone -c core.autocrlf=false --single-branch --branch homework-4 https://github.com/Zeldrizz/memory-planet.git memory-planet-hw4
cd memory-planet-hw4
```

Профили окружений уже лежат в [`infra/terraform/envs`](../infra/terraform/envs), [`infra/platform/envs`](../infra/platform/envs) и [чартах](../deploy). Создавать `.env`, заполнять локальные `tfvars` и менять адреса сервисов не требуется. Тестовые ключи и сертификаты создаются во временных каталогах.

### 3. Сборка и запуск

Обе команды выполняются из корня проекта, по одной. Точка в конце первой команды обозначает каталог с исходниками. Вторую команду нужно запускать после успешной сборки.

```text
docker buildx build --load --platform linux/amd64 -f tools/platform/Dockerfile -t memoryplanet-platform-check:hw4 .
docker run --rm --platform linux/amd64 memoryplanet-platform-check:hw4
```

Первая команда собирает [образ для проверки](../tools/platform/Dockerfile). Инструменты загружаются из официальных выпусков. Для сборки нужен доступ к Docker Hub, GitHub, PyPI, `get.helm.sh`, `releases.hashicorp.com`, `dl.google.com` и прокси модулей Go. При запуске контейнер загружает чарты, провайдеры с `registry.terraform.io` и схемы с `raw.githubusercontent.com`.

Вторая команда запускает [`scripts/verify-platform.sh`](../scripts/verify-platform.sh). При ошибке скрипт останавливается на проблемном шаге. Признаки успеха — сообщение «Проверка платформы завершена успешно» и код возврата `0`. Сразу после завершения команды код возврата можно посмотреть через `echo $?` в Bash и zsh или `$LASTEXITCODE` в PowerShell.

В образ входит копия файлов на момент сборки. После правок нужно повторить обе команды. Если загрузка прервалась на этапе `docker run`, после восстановления связи достаточно повторить вторую команду. Контейнер удаляется автоматически вместе с промежуточными файлами. Вывод команд сохранять не требуется.

Если Docker не находит `tools/platform/Dockerfile`, стоит проверить ветку и текущий каталог. Если в ошибке встречается `bash\r` или `$'\r'`, в файлах остались окончания строк Windows. В таком случае подойдёт свежая копия из ZIP без преобразования строк.

### Что именно проверяется

1. **Подготовка выпуска.** Тесты [`deploy/bootstrap`](../deploy/bootstrap) проверяют подготовку конфигурации, сертификаты и шифрование. Скрипт задаёт `MP_RELEASE_CHECK_GO=1`, чтобы проверить, что [пакет Go](../pkg/platform/shards) читает созданные файлы. Затем [тесты платформы](../tools/platform) проверяют, как скрипты читают конфигурацию и находят ошибки в ней.
2. **Релизы Helm.** [Скрипт](../tools/platform/check.py) собирает зависимости командой `helm dependency build deploy/memoryplanet --skip-refresh`. Для каждого релиза в обоих окружениях он проверяет чарт через `helm lint` и собирает манифесты через `helm template`. Перед запуском каждой команды скрипт печатает её вместе с параметрами. Например, для приложения в `dev` это релиз `memoryplanet`, пространство `memoryplanet-app` и файл [`values-dev.yaml`](../deploy/memoryplanet/values-dev.yaml). В проверку входят также хранилища, операторы, Istio, Argo CD и мониторинг.
3. **Маршруты и выпуск.** [Проверка маршрутов](../tools/platform/operations.py) сопоставляет метод и путь из OpenAPI с правилами Istio, а таймауты — с бюджетами задержки. Конфигурацию каждого окружения проверяет `istioctl validate`. [Проверка Argo CD](../tools/platform/gitops.py) сверяет права AppProject и контроллера, порядок миграций и управление числом реплик через HPA.
4. **Terraform.** В [`infra/terraform`](../infra/terraform) и [`infra/platform`](../infra/platform) последовательно выполняются `terraform fmt -check -recursive`, `terraform init -backend=false -input=false -lockfile=readonly`, `terraform validate -json` и `terraform test`. [Тесты](../tools/platform/terraform.py) подменяют провайдеры. Параметры Helm из полученных планов проходят ту же проверку, что и профили из репозитория. Подключения к удалённому состоянию и `terraform apply` нет.
5. **Правила Prometheus.** Из каждого `PrometheusRule` [скрипт](../tools/platform/prometheus_rules.py) извлекает `spec`. Одинаковые наборы проверяются один раз командой `promtool check rules --lint-fatal`. Команда `promtool test rules` проверяет срабатывание оповещений в обоих окнах, точное равенство порогу, перезапуск реплики, отсутствие трафика и отказ всех запросов.
6. **Манифесты.** Итоговые ресурсы Helm, манифесты Argo CD и файлы из [`monitoring`](../monitoring) проходят `kubeconform -strict -summary -kubernetes-version 1.36.2`. Отсутствие схемы, пропуск ресурса или несовпадение схем одного типа останавливают проверку.

### Версии инструментов и источники схем

В контрольном запуске использовались Docker 29.1.3 и Buildx 0.39.1. Подходит и другая версия с поддержкой команд выше. Остальные программы находятся внутри образа. Устанавливать их на компьютер по отдельности не требуется.

| Назначение | Версии внутри образа |
| --- | --- |
| Запуск скриптов и тестов | Bash 5.2.15, Python 3.12.16, pip 25.0.1, Go 1.27.1 |
| [Зависимости Python](../tools/platform/requirements.txt) | PyYAML 6.0.3, python-hcl2 8.2.0, lark 1.3.1, regex 2026.12.10 |
| Ключи и сертификаты | OpenSSL 3.0.22, age и age-keygen 1.4.0 |
| Инфраструктура | Terraform 1.17.3. [Провайдеры облака](../infra/terraform/.terraform.lock.hcl) — Selectel 8.6.0, OpenStack 3.4.0, AWS 6.8.0. [Провайдер Helm](../infra/platform/.terraform.lock.hcl) — 3.1.2 |
| Манифесты и правила | Helm 4.3.1, istioctl 1.32.1, kubeconform 0.7.0, promtool 3.5.0 |

Для стандартных ресурсов используется [каталог строгих схем Kubernetes 1.36.2](https://github.com/yannh/kubernetes-json-schema/tree/master/v1.36.2-standalone-strict). Для самого объекта `CustomResourceDefinition` берётся [OpenAPI Kubernetes 1.36.2](https://raw.githubusercontent.com/kubernetes/kubernetes/v1.36.2/api/openapi-spec/v3/apis__apiextensions.k8s.io__v1_openapi.json).

Для пользовательских ресурсов [скрипт](../tools/platform/schemas.py) извлекает `openAPIV3Schema` из каждой версии CRD с `served: true`. Источники — те же чарты, которые указаны в Terraform.

| Ресурсы | Источник схем |
| --- | --- |
| Маршруты и политики Istio | [Istio base](https://blob.istio.io/istio-release/charts/index.yaml) 1.32.1 |
| Application и AppProject | [argo-cd](https://argoproj.github.io/argo-helm/index.yaml) 10.20.9 |
| ServiceMonitor, PodMonitor и PrometheusRule | [kube-prometheus-stack](https://prometheus-community.github.io/helm-charts/index.yaml) 94.5.0 |
| Cluster и Pooler PostgreSQL | [cloudnative-pg](https://cloudnative-pg.github.io/charts/index.yaml) 0.29.2 |

### Как читать результат

В двух окружениях с учётом вариантов установки и обновления проверено 4 560 объектов в 187 наборах манифестов и 38 разных наборов правил Prometheus. В сводках kubeconform значения `Invalid`, `Errors` и `Skipped` равны нулю.

В [правиле для API Kubernetes](../infra/platform/apiserver-rules.yaml) четыре выражения для ответов 2xx–5xx объединены в одно. Группировка по `cluster`, `code` и `verb` сохраняет отдельные ряды для каждого кластера, кода ответа и метода. [Тест](../tools/platform/apiserver-prometheus-tests.yaml) проверяет, что запросы двух реплик складываются, а ответы 200 и 204 остаются разными рядами.

Для [расчёта сети S3](3-platform.md#пропускная-способность-s3) используются параметры частного маршрута из [тестового плана](../infra/terraform/tests/regional.tftest.hcl). У общего NAT предел 5 Гбит/с. Даже для передачи копии в одну сторону нужно 9,89 Гбит/с. Поэтому скрипт отдельно сравнивает эти варианты и завершается с ошибкой, если полосы не хватает на проектном маршруте. Фактическую скорость передачи и работу [EnvoyFilter](#два-уровня-шифрования) после обновления прокси можно проверить только на стенде.

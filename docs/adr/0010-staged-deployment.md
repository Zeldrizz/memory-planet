# Порядок развертывания приложения

Прикладной релиз зависит от подготовки баз, справочника, журнала, кэша и правил загрузки файлов. Порядок закреплен в [Terraform](../../infra/platform/application.tf). Подготовка выполняется одноразовыми заданиями из [отдельного Helm-чарта](../../deploy/charts/bootstrap/); готовность API и обработчиков после запуска проверяется их штатными readiness-пробами.

## Этапы

```mermaid
flowchart TD
  Cloud[Сеть, MKS, узлы и S3] --> Foundation[Пространства имен и классы томов]
  Foundation --> Operators[Istio, Prometheus и оператор PostgreSQL]
  Foundation --> Credentials[Загрузка сертификатов и Secret]
  Credentials --> Data[PostgreSQL и NATS]
  Operators --> Data
  Credentials --> Cache[Redis и его настройка]
  Data --> SQL[Схемы всех основных баз и исходное размещение]
  SQL --> Cities[Один справочник на всех узлах Discovery]
  Credentials --> Witness[Инициализация независимого журнала квитанций]
  Credentials --> CORS[Разрешенный origin для подписанных PUT]
  Cities --> Runtime[API и постоянные обработчики]
  Cache --> Runtime
  Witness --> Runtime
  CORS --> Runtime
  Operators --> Replicas[Две региональные реплики журнала]
  Credentials --> Replicas
  Replicas --> Runtime
  Operators --> Runtime
  Runtime --> Public[HTTPS через входной шлюз к Web BFF]
  Public --> Accounts[Два подтверждённых контрольных аккаунта]
  Accounts --> Prober[Шесть пользовательских проверок]
  Prober --> Backup[Независимые копии годовых итогов]
```

Сначала применяется конфигурация с `deploy_workloads=false`. Она устанавливает основу платформы и операторы. До следующего этапа загружаются сертификаты, учетные данные хранилищ, каталоги шардов и прикладные ключи. Для приватного реестра создается Secret доступа в `memoryplanet-app`, `memoryplanet-data`, `monitoring` и `istio-system`.

Затем `deploy_workloads=true` включает хранилища и прикладные релизы. Terraform ожидает завершения заданий через `wait_for_jobs`. При отсутствующем Secret Pod ожидает его появления; при ошибке подготовки сохраняется неуспешный Job. По истечении тайм-аута Helm завершается ошибкой. Причину можно прочитать в состоянии задания или Pod.

Пользовательские проверки включаются отдельным этапом после запуска приложения и подтверждения контрольных аккаунтов: `deploy_journey_prober=true`. Конфигурация загружается в Secret `journey-control` пространства `monitoring`. [Подготовка набора, сохранение годовых итогов и восстановление](0011-calendar-journey-totals.md) описаны отдельно.

## Подключение к кластерам и основа платформы

Пример ниже для prod. Сначала подготовьте [бакеты и роли](0013-object-storage-permissions.md),
примените облачный план и скачайте kubeconfig обоих MKS. Пути и имена
контекстов должны совпадать с [профилем prod](../../infra/platform/envs/prod.tfvars).
Для dev используйте файлы и контексты соответствующего профиля. Машине,
где выполняются команды, нужен доступ к приватному API обоих кластеров.
[Подключение к MKS](https://docs.selectel.ru/managed-kubernetes/clusters/connect-to-cluster/).

```bash
umask 077
export MP_PLATFORM_DIR="$HOME/.config/memoryplanet"
export MP_NETWORK_INPUTS="$MP_PLATFORM_DIR/network-prod.tfvars.json"
export MP_PRIMARY_KUBECONFIG="$HOME/.kube/memoryplanet-prod.yaml"
export MP_REGIONAL_KUBECONFIG="$HOME/.kube/memoryplanet-prod-regional.yaml"
export KUBE_CONTEXT=memoryplanet-prod
export REGIONAL_KUBE_CONTEXT=memoryplanet-prod-regional

install -d -m 700 "$MP_PLATFORM_DIR"
kubectl --kubeconfig "$MP_PRIMARY_KUBECONFIG" --context "$KUBE_CONTEXT" get nodes
kubectl --kubeconfig "$MP_REGIONAL_KUBECONFIG" --context "$REGIONAL_KUBE_CONTEXT" get nodes

terraform -chdir=infra/terraform output -json platform_network_inputs \
  > "$MP_NETWORK_INPUTS"

terraform -chdir=infra/platform init -backend-config=envs/prod.backend.hcl
terraform -chdir=infra/platform plan \
  -var-file=envs/prod.tfvars \
  -var-file="$MP_NETWORK_INPUTS" \
  -var="deploy_workloads=false" \
  -out="$MP_PLATFORM_DIR/foundation-prod.tfplan"
```

Включите фактические адреса из облачного state уже в первый план платформы.
На этом этапе Service входного шлюза запрашивает закреплённый публичный IP
у контроллера. IP из репозиторного `prod.tfvars` используется в локальных
проверках. План foundation содержит основу платформы и операторы. После
сверки запланированных ресурсов примените сохранённый план.

```bash
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/foundation-prod.tfplan"
```

После готовности обоих кластеров переходите к закрытой конфигурации.
DNS-имена реплик журнала должны указывать на соответствующие адреса
из `platform_network_inputs`. [Региональное размещение](0012-regional-journal-placement.md).

## Подготовка данных

[Релиз хранилищ](../../infra/platform/data.tf) устанавливает PostgreSQL и JetStream. Задание NATS использует отдельный операторский сертификат и команду Discovery `configure-broker`. Команда сверяет поток и объявленные постоянные подписки. Повтор сохраняет события и ACK-позиции. Отличающийся фильтр, политика подтверждений или репликация требуют явного изменения конфигурации; обычный выпуск их не перезаписывает.

[Подготовка SQL](0009-shard-preparation.md) выполняет миграции на каждом основном узле. Для первоначального размещения используется `initialize_placement=true`; после переноса корзин задается `false`, чтобы обновлять только схемы. Загрузка справочника Discovery начинается после успеха этого этапа. Независимое хранилище квитанций Privacy Journal инициализируется своей командой и со своими учетными данными.

CORS настраивается командой Media `configure-cors`. Ей передается отдельный Secret `media-cors-s3` с параметрами S3 и доступом к политике бакета. Каталог SQL, ключи шифрования приложения и межсервисные сертификаты этой команде не нужны. Разрешенный origin совпадает с публичным origin приложения. Правило разрешает подписанный `PUT` и возвращает браузеру заголовки `ETag` и контрольной суммы.

## Закрытая конфигурация первоначального запуска

Подготовка разделена на два этапа. [prepare.py](../../deploy/bootstrap/prepare.py) создаёт локальный CA, сертификаты сервисов, ключи шифрования и пароли служебных ролей. [release.py](../../deploy/bootstrap/release.py) связывает их с параметрами выбранного облака и собирает Secret, на которые ссылаются чарты. Оба каталога хранятся вне репозитория и Terraform state.

В [примере входных параметров](../../deploy/bootstrap/release.example.json) оставлены пустыми учётные данные, UUID журнала и подсети доверенных прокси. Заполняются адрес приложения, сертификат и ключ публичного TLS, версия образов, SMTP с STARTTLS на порту 25 или 587, S3 и адреса региональных реплик. `trustedProxyCIDRs` содержит фактические адреса или подсети входного прокси. Нулевой маршрут `0.0.0.0/0` не допускается. Адрес стиля карты попадает и в Discovery, и в разрешённые CSP-источники браузера. Для prod адрес должен указывать на версию под `/releases/` на отдельном домене CDN. Перед установкой настроек приложения домен и выделенный бакет сверяются с выходом Terraform. [Порядок настройки CDN](0018-map-origin.md)

Для Media, настройки CORS, резервных копий и witness нужны отдельные учётные данные. CORS управляет тем же бакетом, что и Media; резервные копии находятся в ru-1, основные файлы — в ru-6. Witness использует отдельный контрольный бакет. Права на стороне Selectel назначаются соответствующим служебным аккаунтам; наличие разных ключей само по себе не подтверждает их права.

Пример подготовки из корня репозитория:

```bash
export MP_AUTHORITY_DIR="$MP_PLATFORM_DIR/bootstrap-prod"
export MP_RELEASE_DIR="$MP_PLATFORM_DIR/release-prod"
export MP_INPUTS_FILE="$MP_PLATFORM_DIR/inputs-prod.json"
if [ ! -e "$MP_INPUTS_FILE" ]; then
  install -m 600 deploy/bootstrap/release.example.json "$MP_INPUTS_FILE"
fi

python3 deploy/bootstrap/prepare.py initialize \
  --environment prod --directory "$MP_AUTHORITY_DIR"
```

Перед следующей командой заполняется `MP_INPUTS_FILE`. `fullchain.pem` и `privkey.pem` в примере заданы относительно каталога этого файла; они тоже сохраняются с правами 600. Для prod проверяются цепочка публичного сертификата, имя сервера, соответствие закрытого ключа и срок действия. Dev допускает явно предоставленный локальный сертификат.

```bash
python3 deploy/bootstrap/release.py assemble \
  --environment prod --authority "$MP_AUTHORITY_DIR" \
  --inputs "$MP_INPUTS_FILE" --directory "$MP_RELEASE_DIR" \
  --initial-placement

python3 deploy/bootstrap/release.py check \
  --environment prod --authority "$MP_AUTHORITY_DIR" \
  --inputs "$MP_INPUTS_FILE" --directory "$MP_RELEASE_DIR"
```

Флаг `--initial-placement` разрешает создать начальную карту всех 4 096 корзин. Карта содержит каждый physical shard из профиля окружения. Для API и обработчиков создаются DSN через PgBouncer, для миграций — отдельные DSN непосредственно к primary. Используются разные служебные логины, проверка имени TLS и корневой CA. Миграционный каталог не монтируется в API. Начальная карта не применяется для переноса уже размещённых корзин.

| Файл подготовленного набора | Что содержит | Где используется |
| --- | --- | --- |
| `secrets.json` | Сертификаты, ключи и параметры сервисов; runtime/migration каталоги; S3, SMTP и доступ к реестру | Отдельная загрузка в Kubernetes API |
| `platform.tfvars.json` | UUID эпохи, домен, образ, имена бакетов и Secret; без паролей | Дополнительный файл переменных Terraform |
| `peers/ru-6/`, `peers/ru-1/` | Сертификат, ключ, публичный CA и ограниченный набор Secret конкретной реплики | Загрузка конфигурации в свой регион |
| `state.json` | Привязка к исходному bootstrap, входным параметрам и составу файлов | Проверка неизменности и повторный запуск |

Закрытый ключ CA остаётся в каталоге bootstrap и не передаётся репликам. Готовый набор публикуется атомарно. Повтор с теми же входными параметрами сохраняет все байты; отличающийся набор останавливает команду, существующие ключи и Secret не перезаписываются.

После установки foundation загрузите Secret по нужным kubeconfig и контекстам.
Первый набор включает приложение и реплику ru-6. Второй включает только реплику ru-1.

```bash
terraform -chdir=infra/terraform output -json storage_release_inputs \
  > "$MP_RELEASE_DIR/cloud-storage.json"

KUBECONFIG="$MP_PRIMARY_KUBECONFIG" python3 deploy/bootstrap/release.py apply \
  --environment prod --authority "$MP_AUTHORITY_DIR" \
  --inputs "$MP_INPUTS_FILE" --directory "$MP_RELEASE_DIR" \
  --cloud-inputs "$MP_RELEASE_DIR/cloud-storage.json" \
  --context "$KUBE_CONTEXT"

KUBECONFIG="$MP_REGIONAL_KUBECONFIG" python3 deploy/bootstrap/release.py apply \
  --environment prod --authority "$MP_AUTHORITY_DIR" \
  --inputs "$MP_INPUTS_FILE" --directory "$MP_RELEASE_DIR" \
  --cloud-inputs "$MP_RELEASE_DIR/cloud-storage.json" \
  --context "$REGIONAL_KUBE_CONTEXT" --peer-region ru-1

terraform -chdir=infra/platform plan \
  -var-file=envs/prod.tfvars \
  -var-file="$MP_NETWORK_INPUTS" \
  -var-file="$MP_RELEASE_DIR/platform.tfvars.json" \
  -var="deploy_workloads=true" \
  -out="$MP_PLATFORM_DIR/workloads-prod.tfplan"
```

Перед созданием первого Secret проверяются окружение всех namespace и весь
существующий набор. Уже совпадающие Secret сохраняются. При конфликте
команда завершается ошибкой. После сверки плана примените его.

```bash
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/workloads-prod.tfplan"
```

Для обычных следующих выпусков после первоначального размещения добавляется
`-var="initialize_placement=false"`. Пользовательские проверки включаются
отдельным планом после подтверждения контрольных аккаунтов и загрузки
`journey-control`. [Настройка пробера](0011-calendar-journey-totals.md#подключение-к-платформе).

## Одна конфигурация выпуска

`image_registry` и `image_tag` задают собственные образы API, обработчиков и подготовки. Например, миграции Discovery, настройка NATS и работающий Discovery используют одну версию. В Helm values и Terraform variables указаны имена готовых Secret.
Пароли и закрытые ключи хранятся отдельно от конфигурации релизов.

`geodata_sha256` одновременно передаётся загрузчику справочника, API
и проектору Discovery. `public_hostname` задаёт публичный origin BFF
и CORS, а также имя входного шлюза. UUID `recovery_epoch` создаётся
при подготовке закрытых данных. `release.py` переносит его в
`platform.tfvars.json`, откуда он попадает в каталоги SQL, NATS,
миграционные задания и прикладные роли. Обычный выпуск не меняет этот
UUID. Числовая эпоха authority/witness журнала задаётся отдельно.

При следующих выпусках используйте сетевой и прикладной файлы переменных
вместе с профилем окружения. Сохраните значения переключателей уже
включённых компонентов, включая `deploy_workloads` и
`deploy_journey_prober`. План первого этапа предназначен для чистой
установки.

Изменение шаблонов или стандартных values меняет ревизию локального чарта. Для прикладных Deployment она попадает в аннотацию Pod, поэтому Terraform видит изменение, а Kubernetes запускает обычное обновление. Для заданий подготовки ревизия входит в имя: измененный Job создается с новым именем, без попытки заменить его неизменяемый шаблон. Если содержимое Secret изменилось при сохранении его имени, после совместимой ротации увеличивается `bootstrap_revision`. Эта версия попадает в шаблоны прикладных Pod, NATS и Redis. Перезапуск позволяет процессам загрузить новые сертификаты и учетные данные. Подготовка совместимой ротации прав на стороне хранилища остается отдельной операцией.

## Публичный доступ

[Gateway и VirtualService](../../deploy/memoryplanet/templates/gateway.yaml) связывают домен с сервисом Web BFF. Входной шлюз перенаправляет HTTP на HTTPS и использует сертификат из Secret в `istio-ingress`. Между шлюзом и sidecar BFF применяется mTLS Istio; внутренние API дополнительно проверяют прикладные сертификаты своих вызывающих сервисов. Порт диагностики `9090` исключен из обязательного mTLS Istio, поскольку Prometheus работает вне mesh. Доступ к этому порту ограничен пространством имен мониторинга через NetworkPolicy.

Автоматические повторы на публичном маршруте выключены: шлюз не должен повторять изменяющий запрос без знания его ключа идемпотентности. Общий тайм-аут маршрута не обрывает длительное чтение медиа. Ограничения отдельных операций и отмена запроса остаются в BFF и его внутренних клиентах.

Настройка TLS основана на [описании Gateway](https://istio.io/latest/docs/reference/config/networking/gateway/) и [инструкции Istio по сертификатам входного шлюза](https://istio.io/latest/docs/tasks/traffic-management/ingress/secure-ingress/).

## Проверка конфигурации

[Проверка платформы](../../tools/platform/check.py) строит манифесты dev и prod и проверяет их по схемам Kubernetes и CRD установленных операторов. В расчет размещения входят одноразовые задания подготовки вместе с постоянными компонентами. Дополнительно Helm получает значения из планов Terraform: проверяются итоговые имена образов, ссылки на Secret и остальные вычисленные параметры каждого локального релиза.

[Сценарии Terraform](../../infra/platform/tests/releases.tftest.hcl) вычисляют реальные HCL-выражения с подмененным Helm-провайдером. Проверяются отключение прикладного этапа до загрузки учетных данных, согласованность версий образов, публичного origin, SHA256 справочника и эпохи. Такая проверка не обращается к облачному API и не подтверждает готовность настоящего кластера. Возможности этой проверки описаны в [документации Terraform](https://developer.hashicorp.com/terraform/language/tests/mocking).

Права служебных пользователей S3, отдельные ключи управления witness и сверка cloud-параметров описаны в [схеме доступа к бакетам](0013-object-storage-permissions.md).

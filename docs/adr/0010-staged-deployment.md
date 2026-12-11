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

В prod первую файловую реплику запускают отдельно на ВМ в `ru-8a`. Перед включением приложения подготовьте её постоянный том, сертификат и DNS. Режим dev оставляет эту реплику внутри `ru-6b`. [Инструкция для ВМ](0012-regional-journal-placement.md#подготовка-prod).

Затем `deploy_workloads=true` включает хранилища и прикладные релизы. Terraform ожидает завершения заданий через `wait_for_jobs`. При отсутствующем Secret Pod ожидает его появления; при ошибке подготовки сохраняется неуспешный Job. По истечении тайм-аута Helm завершается ошибкой. Причину можно прочитать в состоянии задания или Pod.

Пользовательские проверки включаются отдельным этапом после запуска приложения и подтверждения контрольных аккаунтов: `deploy_journey_prober=true`. Конфигурация загружается в Secret `journey-control` пространства `monitoring`. [Подготовка набора, сохранение годовых итогов и восстановление](0011-calendar-journey-totals.md) описаны отдельно.

## Частный маршрут к S3

Для полного профиля prod зарезервируйте полосу 40 Гбит/с внутри `ru-6`,
30 Гбит/с между Москвой и Санкт-Петербургом и 70 Гбит/с внутри `ru-1`.
Величины и сравнение с общим NAT приведены в [расчёте S3](../3-platform.md#пропускная-способность-s3).
У Selectel нужно подтвердить доступность частных endpoint в `ru-6` и `ru-1`,
подключить подсети обоих кластеров к Global Router и согласовать полосу
по всем трём участкам. Запросите численные значения по каждому участку
и адреса маршрутизатора в обеих подсетях.

Сначала создайте подсети `openstack_networking_subnet_v2.workers` и
`openstack_networking_subnet_v2.regional`. При первом развёртывании их
можно применить в отдельном плане с двумя `-target`, чтобы получить ID
для подключения к Global Router до создания нод MKS. После подключения
подсетей и выделения endpoint добавьте объект `storage_network` в локальный
файл параметров облачного prod. Поля `primary_gateway` и `regional_gateway`
содержат адреса Global Router в соответствующих подсетях. `origin_ipv4`
и `backup_ipv4` — выделенные частные endpoint S3 для `ru-6` и `ru-1`.
В `primary_gbit`, `interregional_gbit` и `regional_gbit` указывается
согласованная полоса. Затем примените полный облачный план.

Маршруты `/32` задаются до создания групп MKS. Если ноды уже существовали
до добавления маршрутов, примените [порядок обновления сети MKS](https://docs.selectel.ru/cloud-servers/cloud-networks/update-network-settings/).
`platform_network_inputs` передаёт записи в CoreDNS обоих кластеров и
адреса для политики исходящего трафика приложения. Для приватных IP
политика разрешает только TCP 443. Перед запуском рабочих подов проверьте
наличие `coredns-custom` и обновите CoreDNS по [инструкции Selectel](https://docs.selectel.ru/global-router/create-network/create-network-s3-to-other-products/).

Из диагностического пода разрешите имена `s3.ru-6.storage.selcloud.ru`
и `s3.ru-1.storage.selcloud.ru` в рабочем кластере и имя `ru-1` в резервном.
В выводе `curl -sS -o /dev/null -w '%{remote_ip} %{ssl_verify_result} %{http_code}\n'`
на HTTPS-адрес S3 ожидаются выделенный приватный IP и `0` для TLS.
HTTP `403` для анонимного запроса допустим. Отдельно проверьте запись и
чтение объекта с рабочей ролью приложения и загрузку по подписанной
публичной ссылке вне кластера. Бакеты и шифрование TLS используются
в обоих случаях.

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
На этом этапе Services входного шлюза запрашивают 72 закреплённых публичных
IP у контроллера. Адреса из репозиторного `prod.tfvars` предназначены для
локального плана и подменяются выходом облачного модуля. План foundation содержит основу платформы и операторы. После
сверки запланированных ресурсов примените сохранённый план.

```bash
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/foundation-prod.tfplan"
```

После готовности обоих кластеров переходите к закрытой конфигурации.
DNS-имя для `ru-1` указывает на `regional_journal_ingress_ip` из `platform_network_inputs`. Для `ru-8` используйте `address` из выхода `journal_offsite`. [Региональное размещение](0012-regional-journal-placement.md).

## Подготовка данных

[Релиз хранилищ](../../infra/platform/data.tf) устанавливает PostgreSQL и JetStream. Задание NATS использует отдельный операторский сертификат и команду Discovery `configure-broker`. Команда сверяет поток и объявленные постоянные подписки. Повтор сохраняет события и ACK-позиции. Отличающийся фильтр, политика подтверждений или репликация требуют явного изменения конфигурации; обычный выпуск их не перезаписывает.

[Подготовка SQL](0009-shard-preparation.md) выполняет миграции на каждом основном узле. Для первоначального размещения используется `initialize_placement=true`; после переноса корзин задается `false`, чтобы обновлять только схемы. Загрузка справочника Discovery начинается после успеха этого этапа. Независимое хранилище квитанций Privacy Journal инициализируется своей командой и со своими учетными данными.

CORS настраивается командой Media `configure-cors`. Ей передается отдельный Secret `media-cors-s3` с параметрами S3 и доступом к политике бакета. Каталог SQL, ключи шифрования приложения и межсервисные сертификаты этой команде не нужны. Разрешенный origin совпадает с публичным origin приложения. Правило разрешает подписанный `PUT` и возвращает браузеру заголовки `ETag` и контрольной суммы.

## Закрытая конфигурация первоначального запуска

Подготовка разделена на два этапа. [prepare.py](../../deploy/bootstrap/prepare.py) создаёт локальный CA, сертификаты сервисов, ключи шифрования и пароли служебных ролей. [release.py](../../deploy/bootstrap/release.py) связывает их с параметрами выбранного облака и собирает Secret, на которые ссылаются чарты. Оба каталога хранятся вне репозитория и Terraform state.

В [примере входных параметров](../../deploy/bootstrap/release.example.json) оставлены пустыми учётные данные, UUID журнала и подсети доверенных прокси. Заполняются адрес приложения, сертификат и ключ публичного TLS, версия образов, SMTP с STARTTLS на порту 25 или 587, S3 и адреса региональных реплик. `trustedProxyCIDRs` содержит фактические адреса или подсети входного прокси. Нулевой маршрут `0.0.0.0/0` не допускается. Адрес стиля карты попадает и в Discovery, и в разрешённые CSP-источники браузера. В dev замените `ru-8` на `ru-6` в `journal.replicas`. Для prod адрес должен указывать на версию под `/releases/` на отдельном домене CDN. Перед установкой настроек приложения домен и выделенный бакет сверяются с выходом Terraform. [Порядок настройки CDN](0018-map-origin.md)

Для Media, настройки CORS, резервных копий и witness нужны отдельные учётные данные. Правила CORS применяются ко всем рабочим бакетам Media; резервные копии находятся в ru-1, основные файлы — в ru-6. Witness использует отдельный контрольный бакет. Права на стороне Selectel назначаются соответствующим служебным аккаунтам; наличие разных ключей само по себе не подтверждает их права.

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
| `peers/ru-8/`, `peers/ru-1/` | Сертификат, ключ, публичный CA и ограниченный набор Secret конкретной реплики | Загрузка конфигурации в свой регион |
| `state.json` | Привязка к исходному bootstrap, входным параметрам и составу файлов | Проверка неизменности и повторный запуск |

Закрытый ключ CA остаётся в каталоге bootstrap и не передаётся репликам. Готовый набор публикуется атомарно. Повтор с теми же входными параметрами сохраняет все байты; отличающийся набор останавливает команду, существующие ключи и Secret не перезаписываются.

После установки foundation загрузите Secret по нужным kubeconfig и контекстам.
Первый набор включает приложение. Второй включает только реплику `ru-1`. Сертификат для `ru-8` установите по инструкции для ВМ. [Размещение реплик](0012-regional-journal-placement.md#подготовка-prod).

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

## Публикация публичного входа prod

В основном регионе для каждого адреса предусмотрен отдельный Service типа
`LoadBalancer`. Все 72 Service используют один набор реплик Istio. Облачный
контроллер направляет трафик только на узлы с готовыми локальными endpoint.
Перед применением подтвердите квоты на публичные IP, балансировщики,
группы и узлы MKS, сетевые порты и ёмкость подов. Для групп `application`, `cache`, `memories-db` и `memories-pooler`
запросите у Selectel исходящую полосу 10 Гбит/с на узел.
Сохраните подтверждение и проверьте реальную полосу на стенде.

Когда установлены TLS и приложение, проверьте публичное имя на каждом
адресе. Команда из корня репозитория обходит DNS, сохраняя проверку имени
в сертификате. `MP_PUBLIC_HOST` задаётся адресом приложения из релиза.

```bash
(
  set -euo pipefail
  terraform -chdir=infra/terraform output -json public_ingress_endpoints \
    | jq -r '.[]' > "$MP_PLATFORM_DIR/ingress-prod.txt"
  while IFS= read -r address; do
    curl --fail --silent --show-error --max-time 10 \
      --resolve "$MP_PUBLIC_HOST:443:$address" "https://$MP_PUBLIC_HOST/" \
      --output /dev/null
  done < "$MP_PLATFORM_DIR/ingress-prod.txt"
)
```

Публичные записи создаются отдельным применением облачного модуля после
проверки. В локальных параметрах prod задайте `public_dns` с `host`,
`zone_id` существующей публичной зоны Route 53, именем AWS-профиля `profile`
и подтверждённым `workload_ports_confirmed = true`. Для публикации требуется также настроенный `storage_network`. Сохраняйте эти параметры
в следующих запусках облачного модуля. Для выбранного имени проверьте
отсутствие конфликтующей записи. В предварительном плане публикации
ожидаются проверки TCP 443 и записи A с TTL 30 с.

Route 53 включает в ответ до восьми адресов. Если все отметились
недоступными, Route 53 может вернуть недоступные адреса. Готовность API
и загрузку данных проверяет Journey Prober через публичный HTTPS.
При выводе адреса дождитесь обновления DNS и завершения существующих
соединений. Изменение flavor уже созданных балансировщиков планируйте
как замену с проверкой нового адреса до снятия старого.
[Лимиты Selectel](https://docs.selectel.ru/cloud-servers/load-balancers/about-load-balancers/)
· [Правила Route 53](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/routing-policy-multivalue.html).

## Проверка конфигурации

[Проверка платформы](../../tools/platform/check.py) строит манифесты dev и prod и проверяет их по схемам Kubernetes и CRD установленных операторов. В расчет размещения входят одноразовые задания подготовки вместе с постоянными компонентами. Дополнительно Helm получает значения из планов Terraform: проверяются итоговые имена образов, ссылки на Secret и остальные вычисленные параметры каждого локального релиза.

[Сценарии Terraform](../../infra/platform/tests/releases.tftest.hcl) вычисляют реальные HCL-выражения с подмененным Helm-провайдером. Проверяются отключение прикладного этапа до загрузки учетных данных, согласованность версий образов, публичного origin, SHA256 справочника и эпохи. Такая проверка не обращается к облачному API и не подтверждает готовность настоящего кластера. Возможности этой проверки описаны в [документации Terraform](https://developer.hashicorp.com/terraform/language/tests/mocking).

Права служебных пользователей S3, отдельные ключи управления witness и сверка cloud-параметров описаны в [схеме доступа к бакетам](0013-object-storage-permissions.md).

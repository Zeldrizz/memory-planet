# Порядок развертывания приложения

Terraform создаёт инфраструктуру в Selectel, устанавливает Istio, Prometheus и Argo CD, поднимает хранилища и регистрирует приложение. За выпуск отвечает Argo CD. Он берёт из одного коммита чарт, версии образов и [задания подготовки](../../deploy/charts/bootstrap/). Зависимости между ними задают [волны синхронизации](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-waves/).

## Этапы

```mermaid
flowchart TD
  Cloud[Сеть, MKS, узлы и S3] --> Foundation[Пространства имен и классы томов]
  Foundation --> Operators[Istio, Prometheus, Argo CD и оператор PostgreSQL]
  Foundation --> Credentials[Загрузка сертификатов и Secret]
  Credentials --> Data[PostgreSQL и NATS]
  Operators --> Data
  Credentials --> Cache[Redis и его настройка]
  Data --> CD[Регистрация Application в Argo CD]
  Cache --> CD
  Git[Чарт и версия образов в Git] --> Sync[Синхронизация Argo CD]
  CD --> Sync
  Sync --> SA[Сервисный аккаунт подготовки]
  SA --> SQL[Схемы баз и размещение данных]
  SA --> Witness[Журнал квитанций]
  SA --> CORS[Настройка CORS в S3]
  SQL --> Cities[Справочник Discovery]
  Witness --> Cities
  CORS --> Cities
  Cities --> Runtime[API и постоянные обработчики]
  Operators --> Replicas[Две региональные реплики журнала]
  Credentials --> Replicas
  Replicas --> CD
  Operators --> CD
  Runtime --> Public[HTTPS через входной шлюз к Web BFF]
  Public --> Accounts[Два подтверждённых контрольных аккаунта]
  Accounts --> Prober[Шесть пользовательских проверок]
  Prober --> Backup[Независимые копии годовых итогов]
```

Сначала применяется конфигурация с `deploy_workloads=false`. Она устанавливает основу платформы и операторы. До следующего этапа загружаются сертификаты, учетные данные хранилищ, каталоги шардов и прикладные ключи. Для приватного реестра создается Secret доступа в `memoryplanet-app`, `memoryplanet-data`, `monitoring` и `istio-system`.

В prod первую файловую реплику запускают отдельно на ВМ в `ru-8a`. Перед включением приложения нужно подготовить её постоянный том, сертификат и DNS. Режим dev оставляет эту реплику внутри `ru-6b`. [Инструкция для ВМ](0012-regional-journal-placement.md#подготовка-prod).

После загрузки секретов нужно указать `deploy_workloads=true`. На этом этапе Terraform устанавливает PostgreSQL, NATS, Redis, региональные хранилища журнала и [профили безопасности узлов](../../infra/platform/security-profiles.tf). Образ установщика профилей загружается в `istio-system`. Для закрытого реестра к этому моменту там уже должен быть Secret `registry-credentials`. Пока `gitops_revision` пуст, приложение и миграции не запускаются. Так можно проверить доступность хранилищ и загрузить закрытые настройки до первого выпуска.

Пользовательские проверки включаются отдельным этапом после запуска приложения и подтверждения контрольных аккаунтов: `deploy_journey_prober=true`. Конфигурация загружается в Secret `journey-control` пространства `monitoring`. [Подготовка набора, сохранение годовых итогов и восстановление](0011-calendar-journey-totals.md) описаны отдельно.

## Частный маршрут к S3

Для полного профиля prod нужно зарезервировать полосу 40 Гбит/с внутри `ru-6`,
30 Гбит/с между Москвой и Санкт-Петербургом и 70 Гбит/с внутри `ru-1`.
Величины и сравнение с общим NAT приведены в [расчёте S3](../3-platform.md#пропускная-способность-s3).
У Selectel нужно подтвердить доступность частных endpoint в `ru-6` и `ru-1`,
подключить подсети обоих кластеров к Global Router и согласовать полосу
по всем трём участкам. Для Terraform нужны согласованные значения полосы и адреса маршрутизатора в обеих подсетях.

Сначала нужно создать подсети `openstack_networking_subnet_v2.workers` и
`openstack_networking_subnet_v2.regional`. При первом развёртывании их
можно применить в отдельном плане с двумя `-target`, чтобы получить ID
для подключения к Global Router до создания нод MKS. После подключения
подсетей и выделения endpoint нужно добавить объект `storage_network` в локальный
файл параметров облачного prod. Поля `primary_gateway` и `regional_gateway`
содержат адреса Global Router в соответствующих подсетях. `origin_ipv4`
и `backup_ipv4` — выделенные частные endpoint S3 для `ru-6` и `ru-1`.
В `primary_gbit`, `interregional_gbit` и `regional_gbit` указывается
согласованная полоса. Затем нужно применить полный облачный план.

Маршруты `/32` задаются до создания групп MKS. Если ноды уже существовали
до добавления маршрутов, нужно применить [порядок обновления сети MKS](https://docs.selectel.ru/cloud-servers/cloud-networks/update-network-settings/).
`platform_network_inputs` передаёт записи в CoreDNS обоих кластеров и
адреса для политики исходящего трафика приложения. Для приватных IP
политика разрешает только TCP 443. Перед запуском рабочих подов нужно проверить
наличие `coredns-custom` и обновить CoreDNS по [инструкции Selectel](https://docs.selectel.ru/global-router/create-network/create-network-s3-to-other-products/).

Из диагностического пода нужно разрешить имена `s3.ru-6.storage.selcloud.ru`
и `s3.ru-1.storage.selcloud.ru` в рабочем кластере и имя `ru-1` в резервном.
В выводе `curl -sS -o /dev/null -w '%{remote_ip} %{ssl_verify_result} %{http_code}\n'`
на HTTPS-адрес S3 ожидаются выделенный приватный IP и `0` для TLS.
HTTP `403` для анонимного запроса допустим. Отдельно нужно проверить запись и
чтение объекта с рабочей ролью приложения и загрузку по подписанной
публичной ссылке вне кластера. Бакеты и шифрование TLS используются
в обоих случаях.

## Подключение к кластерам и основа платформы

Пример ниже для prod. Сначала нужно подготовить [бакеты и роли](0013-object-storage-permissions.md),
применить облачный план и скачать kubeconfig обоих кластеров MKS. Пути и имена
контекстов должны совпадать с [профилем prod](../../infra/platform/envs/prod.tfvars).
Для dev нужно использовать файлы и контексты соответствующего профиля. Машине,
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

В первый план платформы входят фактические адреса из состояния облачного модуля.
На этом этапе Services входного шлюза запрашивают 72 закреплённых публичных
IP у контроллера. Адреса из репозиторного `prod.tfvars` предназначены для
локального плана и подменяются выходом облачного модуля. План foundation содержит основу платформы и операторы. После
сверки запланированных ресурсов нужно применить сохранённый план.

```bash
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/foundation-prod.tfplan"
```

После готовности обоих кластеров нужно перейти к закрытой конфигурации.
DNS-имя для `ru-1` указывает на `regional_journal_ingress_ip` из `platform_network_inputs`. Для `ru-8` нужно использовать `address` из выхода `journal_offsite`. [Региональное размещение](0012-regional-journal-placement.md).

## Подготовка данных

[Релиз хранилищ](../../infra/platform/data.tf) устанавливает PostgreSQL и JetStream. Задание NATS использует отдельный операторский сертификат и команду Discovery `configure-broker`. Команда сверяет поток и объявленные постоянные подписки. Повтор сохраняет события и ACK-позиции. Отличающийся фильтр, политика подтверждений или репликация требуют явного изменения конфигурации; обычный выпуск их не перезаписывает.

При первом запуске [задания SQL](0009-shard-preparation.md) создают схемы и исходное размещение корзин. На работающем окружении те же задания применяют только миграции. Загрузчик справочника Discovery запускается после завершения всех пяти заданий SQL. Для инициализации независимого журнала квитанций у Privacy Journal есть отдельная команда и свои учётные данные.

CORS настраивается командой Media `configure-cors`. Ей передается отдельный Secret `media-cors-s3` с параметрами S3 и доступом к политике бакета. Каталог SQL, ключи шифрования приложения и межсервисные сертификаты этой команде не нужны. Разрешенный origin совпадает с публичным origin приложения. Правило разрешает подписанный `PUT` и возвращает браузеру заголовки `ETag` и контрольной суммы.

## Закрытая конфигурация первоначального запуска

Подготовка разделена на два этапа. [prepare.py](../../deploy/bootstrap/prepare.py) создаёт локальный CA, сертификаты сервисов, ключи шифрования и пароли служебных ролей. [release.py](../../deploy/bootstrap/release.py) связывает их с параметрами выбранного облака и собирает Secret, на которые ссылаются чарты. Оба каталога хранятся вне репозитория и Terraform state.

В [примере входных параметров](../../deploy/bootstrap/release.example.json) оставлены пустыми учётные данные, UUID журнала и подсети доверенных прокси. Заполняются адрес приложения, сертификат и ключ публичного TLS, версия образов, SMTP с STARTTLS на порту 25 или 587, S3 и адреса региональных реплик. `trustedProxyCIDRs` содержит фактические адреса или подсети входного прокси. Нулевой маршрут `0.0.0.0/0` не допускается. Адрес стиля карты попадает и в Discovery, и в разрешённые CSP-источники браузера. В dev нужно заменить `ru-8` на `ru-6` в `journal.replicas`. Для prod адрес должен указывать на версию под `/releases/` на отдельном домене CDN. Перед установкой настроек приложения домен и выделенный бакет сверяются с выходом Terraform. [Порядок настройки CDN](0018-map-origin.md)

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
python3 deploy/bootstrap/prepare.py prepare-rpc \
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

У первого запуска два отдельных шага. Флаг `--initial-placement` у `release.py assemble` разрешает подготовить локальные файлы с исходным распределением 4 096 корзин между шардами. На этом шаге скрипт не подключается к PostgreSQL. В файле `platform.tfvars.json` он по умолчанию оставляет `initialize_placement=false`.

Когда пустые базы готовы к записи, параметр `-var="initialize_placement=true"` в плане первого выпуска разрешает заданиям Argo CD записать это распределение в PostgreSQL. При следующих выпусках сохраняется действующая карта.

Для API и обработчиков создаются DSN через PgBouncer, для миграций — отдельные DSN непосредственно к primary. Используются разные служебные логины, проверка имени TLS и корневой CA. Миграционный каталог не монтируется в API. Начальная карта не применяется для переноса уже размещённых корзин.

| Файл подготовленного набора | Что содержит | Где используется |
| --- | --- | --- |
| `secrets.json` | Сертификаты, ключи и параметры сервисов; runtime/migration каталоги; S3, SMTP и доступ к реестру | Отдельная загрузка в Kubernetes API |
| `platform.tfvars.json` | UUID эпохи, домен, образ, имена бакетов и Secret; без паролей | Дополнительный файл переменных Terraform |
| `peers/ru-8/`, `peers/ru-1/` | Сертификат, ключ, публичный CA и ограниченный набор Secret конкретной реплики | Загрузка конфигурации в свой регион |
| `state.json` | Привязка к исходному bootstrap, входным параметрам и составу файлов | Проверка неизменности и повторный запуск |

Закрытый ключ CA остаётся в каталоге bootstrap и не передаётся репликам. Готовый набор публикуется атомарно. Повтор с теми же входными параметрами сохраняет все байты; отличающийся набор останавливает команду, существующие ключи и Secret не перезаписываются.

После установки foundation нужно загрузить Secret по нужным kubeconfig и контекстам.
В основной кластер попадают секреты приложения и отдельные сертификаты локальных входов Envoy. В кластер `ru-1` попадают только секреты реплики журнала. Сертификат для `ru-8` нужно установить по инструкции для ВМ. [Размещение реплик](0012-regional-journal-placement.md#подготовка-prod).

```bash
terraform -chdir=infra/terraform output -json storage_release_inputs \
  > "$MP_RELEASE_DIR/cloud-storage.json"

KUBECONFIG="$MP_PRIMARY_KUBECONFIG" python3 deploy/bootstrap/release.py apply \
  --environment prod --authority "$MP_AUTHORITY_DIR" \
  --inputs "$MP_INPUTS_FILE" --directory "$MP_RELEASE_DIR" \
  --cloud-inputs "$MP_RELEASE_DIR/cloud-storage.json" \
  --context "$KUBE_CONTEXT"

KUBECONFIG="$MP_PRIMARY_KUBECONFIG" python3 deploy/bootstrap/prepare.py apply-rpc \
  --environment prod --directory "$MP_AUTHORITY_DIR" --context "$KUBE_CONTEXT"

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
команда завершается ошибкой. После сверки плана нужно применить его.

```bash
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/workloads-prod.tfplan"
```

До первого выпуска нужно проверить готовность PostgreSQL, NATS, Redis и обеих реплик журнала. Дальше порядок действий зависит от того, пустые ли базы. Повторно создавать исходную карту корзин на действующем окружении нельзя.

## Первый запуск через Argo CD

В каждом основном кластере работает свой экземпляр [Argo CD](../../infra/platform/argocd.tf). Его интерфейс доступен только внутри кластера. В резервном кластере контроллера нет. Для первого выпуска нужна ветка, в которой лежат [чарт Memory Planet](../../deploy/memoryplanet/), его `Chart.lock` и [локальные зависимости](../../deploy/memoryplanet/Chart.yaml). В примере для выпуска выбраны защищённые ветки `releases/dev` и `releases/prod`. Их нужно заранее создать из проверенной версии проекта или указать свои имена. Право сливать изменения в такую ветку даёт возможность выпускать приложение.

Для первого выпуска должны выполняться три условия.

1. В реестре опубликованы образы всех ролей. В начале [профиля prod](../../deploy/memoryplanet/values-prod.yaml) или [профиля dev](../../deploy/memoryplanet/values-dev.yaml) указан их общий тег `releaseTag`. Для закрытого реестра подам нужен отдельный Secret доступа к образам.
2. У `argocd-repo-server` есть доступ к Git по HTTPS. По умолчанию используется адрес из [переменной `gitops_repository`](../../infra/platform/variables.tf). Для закрытого репозитория заранее нужно создать в `argocd` [Secret для чтения Git](https://argo-cd.readthedocs.io/en/stable/operator-manual/declarative-setup/#repositories). URL в Secret должен совпадать с `gitops_repository`. Токен хранится только в Secret. В адрес репозитория и переменные Terraform он не попадает.
3. Хранилища принимают соединения. В кластере есть сертификаты и Secret для миграций, настройки CORS, журнала и доступа к базам. Для миграций нужны прямые подключения к основным узлам PostgreSQL.

Для пустой базы нужно указать точный SHA опубликованного коммита и включить `initialize_placement` на один выпуск. В примере текущий коммит уже опубликован и проверен. Terraform отклонит план, если для первичного размещения указана движущаяся ветка. Если база уже инициализирована, можно сразу перейти к обычному выпуску.

```bash
export TF_VAR_gitops_revision="$(git rev-parse HEAD)"

terraform -chdir=infra/platform plan \
  -var-file=envs/prod.tfvars \
  -var-file="$MP_NETWORK_INPUTS" \
  -var-file="$MP_RELEASE_DIR/platform.tfvars.json" \
  -var="deploy_workloads=true" \
  -var="initialize_placement=true" \
  -out="$MP_PLATFORM_DIR/gitops-prod.tfplan"
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/gitops-prod.tfplan"
```

[Чарт регистрации](../../deploy/argocd/templates/) создаёт два проекта Argo CD и по одному объекту `Application` в каждом. При сборке только с `values-dev.yaml` или `values-prod.yaml` автоматическая синхронизация выключена. Её включает Terraform, когда передаёт адрес репозитория, ревизию и настройки окружения.

Приложение `memoryplanet` читает чарт из `deploy/memoryplanet`. Argo CD передаёт Helm профиль окружения и параметры кластера из `valuesObject`, затем применяет манифесты через API Kubernetes. В `memoryplanet-app` контроллер управляет сервисами, обработчиками, сетевыми правилами и сбором метрик. В `istio-ingress` ему разрешено менять только `Gateway` и `Telemetry`. Поды входного шлюза устанавливает Terraform.

Приложение `memoryplanet-monitoring` читает `monitoring/`. Его проект разрешает устанавливать только `PodMonitor` и `PrometheusRule` в пространстве имён `monitoring`.

У [заданий](../../deploy/charts/bootstrap/templates/) и сервисов одно приложение в Argo CD. Контроллер ждёт готовности ресурсов текущей волны, прежде чем начать следующую.

| Волна | Что происходит |
| --- | --- |
| `-3` | Kubernetes создаёт сервисный аккаунт для заданий. Токен доступа к API в поды не монтируется. |
| `-2` | Пять Job готовят базы Identity, Memories, Media, Discovery и Archives. Ещё две настраивают журнал и CORS. |
| `-1` | Discovery сверяет контрольную сумму справочника и загружает его на основные узлы. |
| `0` | Обновляются 14 ролей приложения, маршруты и правила доступа. |
| `1` | Если включены пользовательские проверки, запускается Journey Prober в `monitoring`. |

Например, если у Media нет доступа к базе, выпуск остановится на волне `-2`. Прежние поды продолжат работу. Часть миграций к этому моменту уже могла пройти, поэтому новая схема должна поддерживать прежнюю версию API.

В имя каждого задания входит хеш его параметров. Завершённые Job остаются в кластере до замены, иначе самовосстановление Argo CD запускало бы их заново. При изменении версии или настроек появляется новое задание. Старое Argo CD удалит в конце успешной синхронизации. Если поменялся только шаблон Job, нужно увеличить `bootstrap_revision`, чтобы Kubernetes получил новое имя вместо попытки изменить неизменяемые поля.

Успешный `terraform apply` подтверждает регистрацию обоих приложений. Для проверки выпуска нужно убедиться, что оба приложения синхронизированы с выбранным коммитом и перешли в состояние `Healthy`. Отдельно проверяются задания подготовки и готовность сервисов.

```bash
export KUBECONFIG="$MP_PRIMARY_KUBECONFIG"
kubectl --context "$KUBE_CONTEXT" -n argocd wait application.argoproj.io/memoryplanet application.argoproj.io/memoryplanet-monitoring \
  --for=jsonpath='{.status.sync.revision}'="$TF_VAR_gitops_revision" --timeout=100m
kubectl --context "$KUBE_CONTEXT" -n argocd wait application.argoproj.io/memoryplanet application.argoproj.io/memoryplanet-monitoring \
  --for=jsonpath='{.status.sync.status}'=Synced --timeout=100m
kubectl --context "$KUBE_CONTEXT" -n argocd wait application.argoproj.io/memoryplanet application.argoproj.io/memoryplanet-monitoring \
  --for=jsonpath='{.status.health.status}'=Healthy --timeout=30m
kubectl --context "$KUBE_CONTEXT" -n memoryplanet-app get jobs -l app.kubernetes.io/component=bootstrap
kubectl --context "$KUBE_CONTEXT" -n argocd get application.argoproj.io/memoryplanet application.argoproj.io/memoryplanet-monitoring \
  -o custom-columns=NAME:.metadata.name,COMMIT:.status.sync.revision,SYNC:.status.sync.status,HEALTH:.status.health.status
kubectl --context "$KUBE_CONTEXT" -n memoryplanet-app get deployments
```

Если статус не меняется, причину можно поискать в `Conditions` и `Operation State`. Их выводит команда `kubectl --context "$KUBE_CONTEXT" -n argocd describe application.argoproj.io/memoryplanet`. Для проверки мониторинга вместо `memoryplanet` указывается `memoryplanet-monitoring`. Ошибка чтения Git или сборки чарта появляется до запуска подов. Если манифесты уже совпадают с Git, а статус остаётся `Progressing`, нужно проверить загрузку образов, наличие Secret и readiness-пробы. После проверки HTTPS можно создать контрольные аккаунты и включить пробер.

## Одна конфигурация выпуска

Terraform задаёт `recovery_epoch` непосредственно для NATS и передаёт тот же UUID в Argo CD для миграций и приложения. Значение хранится в `platform.tfvars.json` и сохраняется между выпусками. У журнала отдельная числовая эпоха. Опубликованный адрес `public_hostname` должен совпадать у Web BFF, Gateway и правила CORS. Обе роли Discovery и загрузчик справочника получают одну контрольную сумму `geodata_sha256`.

После успешной инициализации нужно переключить приложение на защищённую ветку с тем же коммитом. Для работающего окружения выпуск начинается с этого шага. В следующих планах сохраняется `initialize_placement=false`.

```bash
export TF_VAR_gitops_revision=refs/heads/releases/prod
terraform -chdir=infra/platform plan \
  -var-file=envs/prod.tfvars \
  -var-file="$MP_NETWORK_INPUTS" \
  -var-file="$MP_RELEASE_DIR/platform.tfvars.json" \
  -var="deploy_workloads=true" \
  -var="initialize_placement=false" \
  -out="$MP_PLATFORM_DIR/release-prod.tfplan"
terraform -chdir=infra/platform apply "$MP_PLATFORM_DIR/release-prod.tfplan"
```

После переключения нужно проверить, что в `spec.source.targetRevision` указана выбранная ветка, а `status.sync.revision` совпадает с SHA коммита этой ветки. Для сравнения нужен именно SHA. Имя ветки в `status.sync.revision` не появится. Нужно дождаться `Synced` и `Healthy` и проверить завершение новых заданий. Теперь базы обновляет команда `migrate-shards`. Только после проверки HTTPS и входа двух контрольных пользователей нужно подготовить [конфигурацию пробера](0011-calendar-journey-totals.md#подключение-к-платформе) и нужно добавить в план `-var="deploy_journey_prober=true"`.

**Обычный выпуск.** После сборки и публикации образов нужно изменить `releaseTag` в профиле dev. Ссылки YAML `*releaseTag` подставляют версию в задания подготовки, 14 ролей приложения и пробер. После слияния в ветку dev Argo CD замечает новый коммит, а Kubernetes постепенно заменяет поды. После проверки нужно перенести в ветку prod те же изменения чарта и тот же тег образов в профиле prod. При таком выпуске запускать Terraform не требуется. Если вместо ветки выбран полный SHA, версия закреплена до следующего изменения `gitops_revision`.

**Изменение инфраструктуры.** Параметр Terraform `image_tag` задаёт версию образов платформы, в том числе для настройки брокера и кэша. В следующих планах нужно сохранять активные значения `deploy_workloads`, `gitops_revision` и `deploy_journey_prober`. При замене содержимого Secret с прежним именем нужно увеличить `bootstrap_revision`. Тогда Kubernetes перезапустит поды, которым нужны новые настройки.

**Откат.** Нужно вернуть предыдущую версию в ветку выпуска через `git revert`. Если менялся чарт, откат должен вернуть и его совместимую версию. Результат отката проверяется по SHA, статусам Argo CD и доступности API. Откат приложения сам по себе не отменяет миграции SQL. Старые столбцы и форматы данных можно удалять только после того, как прошёл срок отката.

Ручные правки управляемых ресурсов Argo CD исправляет при синхронизации. Удалённые из Git объекты он убирает в конце успешного обновления. Если чарт вернёт пустой набор ресурсов, автоматическое удаление всего приложения заблокируется. Подробности описаны в [настройках синхронизации](https://argo-cd.readthedocs.io/en/stable/user-guide/auto_sync/) и [правилах работы с Helm](https://argo-cd.readthedocs.io/en/stable/user-guide/helm/).

### Если приложение уже установлено через Helm

Сначала нужно сохранить прежние параметры выпуска и сравнить результат сборки чарта с текущими объектами. При передаче управления должны совпасть имена, пространства имён, версии образов и параметры подключения. В плане Terraform для старых релизов приложения, четырёх этапов подготовки и пробера ожидается [вывод из состояния без удаления](../../infra/platform/argocd.tf). Если план предлагает уничтожить релиз или хранилища, нужно остановиться. После передачи управления нельзя запускать `helm uninstall memoryplanet` или `helm rollback` для старого релиза. Они затронут те же объекты, которыми уже управляет Argo CD.

## Публичный доступ

[Gateway](../../deploy/memoryplanet/templates/gateway.yaml) перенаправляет HTTP на HTTPS и использует сертификат из Secret в `istio-ingress`. [VirtualService](../../deploy/memoryplanet/templates/routes.yaml) выбирает маршрут по методу и пути запроса. Между шлюзом и прокси Web BFF действует mTLS Istio. Внутренние API дополнительно проверяют сертификат вызывающего сервиса. [Как устроено шифрование](../4-operations.md#два-уровня-шифрования).

Prometheus работает вне сети Istio. Из обязательного mTLS приложения исключён только порт диагностики 9090. Метрики самого прокси доступны на порту 15090. Доступ к обоим портам в `memoryplanet-app` ограничивает [NetworkPolicy](../../deploy/memoryplanet/templates/network-policy.yaml).

Автоматические повторы на публичном маршруте выключены: шлюз не должен повторять изменяющий запрос без знания его ключа идемпотентности. Общий тайм-аут маршрута не обрывает длительное чтение медиа. Ограничения отдельных операций и отмена запроса остаются в BFF и его внутренних клиентах.

Настройка TLS основана на [описании Gateway](https://istio.io/latest/docs/reference/config/networking/gateway/) и [инструкции Istio по сертификатам входного шлюза](https://istio.io/latest/docs/tasks/traffic-management/ingress/secure-ingress/).

## Публикация публичного входа prod

В основном регионе для каждого адреса предусмотрен отдельный Service типа
`LoadBalancer`. Все 72 Service используют один набор реплик Istio. Облачный
контроллер направляет трафик только на узлы с готовыми локальными endpoint.
До применения плана требуется подтверждение квот на публичные IP, балансировщики,
группы и узлы MKS, сетевые порты и ёмкость подов. Для групп `application`, `cache`, `memories-db` и `memories-pooler`
нужно запросить у Selectel исходящую полосу 10 Гбит/с на узел.
Подтверждённое значение нужно сохранить, а фактическую полосу проверить на стенде.

Когда установлены TLS и приложение, нужно проверить публичное имя на каждом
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
проверки. В локальных параметрах prod нужно задать `public_dns` с `host`,
`zone_id` существующей публичной зоны Route 53, именем AWS-профиля `profile`
и подтверждённым `workload_ports_confirmed = true`. Для публикации требуется также настроенный `storage_network`. Эти параметры используются и в следующих запусках облачного модуля. Для выбранного имени нужно проверить
отсутствие конфликтующей записи. В предварительном плане публикации
ожидаются проверки TCP 443 и записи A с TTL 30 с.

Route 53 включает в ответ до восьми адресов. Если все отметились
недоступными, Route 53 может вернуть недоступные адреса. Готовность API
и загрузку данных проверяет Journey Prober через публичный HTTPS.
При выводе адреса нужно дождаться обновления DNS и завершения существующих
соединений. Изменение flavor уже созданных балансировщиков нужно планировать
как замену с проверкой нового адреса до снятия старого.
[Лимиты Selectel](https://docs.selectel.ru/cloud-servers/load-balancers/about-load-balancers/)
· [Правила Route 53](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/routing-policy-multivalue.html).

## Проверка конфигурации

[Проверка платформы](../../tools/platform/check.py) строит манифесты dev и prod и проверяет их по схемам Kubernetes и CRD установленных операторов. В расчет размещения входят одноразовые задания подготовки вместе с постоянными компонентами. Дополнительно Helm получает значения из планов Terraform: проверяются итоговые имена образов, ссылки на Secret и остальные вычисленные параметры каждого локального релиза.

[Сценарии Terraform](../../infra/platform/tests/releases.tftest.hcl) проверяют порядок включения компонентов и передачу параметров с [подменёнными провайдерами](https://developer.hashicorp.com/terraform/language/tests/mocking). [Проверка GitOps](../../tools/platform/gitops.py) берёт из полученного Application путь к чарту, профиль и параметры окружения, собирает манифесты из локальной копии Git и сверяет права проекта и контроллера, порядок волн, теги образов и команды для пустой и действующей базы. Доступ к удалённому репозиторию, синхронизацию и готовность подов проверяют в кластере.

Права служебных пользователей S3, отдельные ключи управления witness и сверка cloud-параметров описаны в [схеме доступа к бакетам](0013-object-storage-permissions.md).

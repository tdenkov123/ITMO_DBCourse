# Проектное решение: аналитический прототип «Склад»

| Поле | Значение |
| --- | --- |
| Документ | Архитектура прототипа OLTP → ETL → ClickHouse |
| Автор | студент курса «Корпоративные платформы данных» |
| Дата | 2026-11-30 |
| Статус | Draft |
| Репозиторий | `/home/tdenkov/ITMO/DB_course/Practises/2/project2` |
| Код на момент документа | только `pom.xml` (Java 25, артефакт `org.dbcourse:project2:1.0-SNAPSHOT`), пустые `src/main/java`, `src/main/resources`, `src/test/java`. Классов, Docker и схемы нет. |

## Overview

Прототип регистрирует складские поступления и отгрузки в нормализованной OLTP-базе PostgreSQL 16, синтетическим генератором на фиксированном seed наполняет её историей (профиль по умолчанию — 500 000 движений за 730 дней, профиль `large` — 2 000 000 без смены кода) и отдельным Java-конвейером переносит данные в колоночное хранилище ClickHouse. Конвейер устроен как явный оркестратор, а не как копирование таблиц: extract по high-water mark пишет staging в PostgreSQL, Java-проверки качества либо принимают строку, либо кладут её в карантин с кодом причины, transform строит суррогатные ключи и SCD2 товара, load пишет факт движения в `ReplacingMergeTree`, после чего витрины пересобираются из факта командой `REPLACE PARTITION`.

Повторный запуск на тех же данных не двигает watermark и не меняет показатели. Повтор после обрыва возможен, потому что watermark сдвигается только в конце успешного батча, повторная вставка факта схлопывается движком, а витрина месяца заменяется целиком, а не дополняется триггером. Аналитика и сравнение с PostgreSQL читают уже построенный DWH; в PostgreSQL звёзды нет.

## Background & Motivation

Сейчас репозиторий не содержит ни схемы, ни генератора, ни загрузки. Операционный учёт склада (документ, строка, движение, текущий остаток) и аналитические вопросы (оборот, сезонность, дефицит, поставщики, история цены) требуют разных моделей. Если строить отчёты поверх OLTP, придётся либо сканировать миллионы нормализованных строк без честной колоночной укладки, либо заранее материализовать звезду в PostgreSQL и тем самым испортить сравнение производительности.

Учебная защита требует показать всю цепочку на живых данных, включая повтор без дублей, инкремент, карантин и сверку. Поэтому механизмы выбраны скучные и видимые в `psql` и `clickhouse-client`: watermark в таблице, карантин колонками, журнал батча, замена партиции витрины. CDC, Spring Batch, dbt и материализованные представления ClickHouse на вставке эту видимость и идемпотентность ухудшают (разбор — в «Alternatives Considered»).

## Goals & Non-Goals

### Goals

- Цепочка «генератор → OLTP „Склад“ → extract → staging → DQ → ClickHouse → витрины → аналитика» поднимается одной локальной машиной: Docker Compose для СУБД, Java-процесс на хосте через `./mvnw`.
- OLTP в 3NF, не звезда. По каждому движению видны товар, количество, время, тип, склад, документ-основание; у поступления ещё и поставщик.
- Генератор воспроизводим: один seed, один профиль, пустая база → те же натуральные ключи и те же суммы.
- Initial load и incremental load — один конвейер. Полное перечитывание источника на каждом запуске запрещено. Принудительная перезагрузка — только флаг `--full`.
- Минимум две витрины из DWH, не из OLTP: оборот и дневной остаток.
- Не меньше 10 аналитических запросов, из них не меньше трёх с оконными функциями. SQL лежит в ресурсах и приведён ниже.
- Восемь обязательных сценариев закрываются тестами Testcontainers и тем же кодом, что и демонстрация.
- Сверка количеств и денег — точное равенство целых и `Decimal`, без допуска «почти».

### Non-Goals

- Веб-UI, REST, аутентификация CLI, Kafka, CDC/Debezium, Spring Batch, JPA, dbt, Python, Airflow, Prometheus, трассировка.
- Репликация ClickHouse, Keeper, `ReplicatedMergeTree`, insert-dedup tokens.
- Зоны хранения, партии, сроки годности, сотрудники, заказы, резервы, корректирующие движения `ADJUSTMENT`. Ни один обязательный запрос их не использует.
- Планировщик. В v1 загрузка только явной командой.
- Численный SLO по латентности. В отчёте сравниваются отношения времён на машине студента.
- Итоговый отчёт курса и сам код. Этот документ — источник для реализации, не отчёт.

## Proposed Design

### Архитектура

```mermaid
flowchart LR
    subgraph host [Хост]
        CLI[WarehouseCommandRunner]
        GEN[Генератор]
        ETL[EtlOrchestrator]
        AN[AnalyticsRunner / BenchRunner]
    end
    subgraph pg [PostgreSQL 16]
        OLTP[schema warehouse]
        STG[schema staging]
        META[schema etl: watermark, journal, quarantine, loaded_movement]
    end
    subgraph ch [ClickHouse 25.8 single node]
        DIM[измерения и dim_date]
        FACT[fact_stock_movement]
        MART[mart_turnover и mart_stock_balance]
    end
    CLI --> GEN --> OLTP
    CLI --> ETL
    ETL --> OLTP
    ETL --> STG
    ETL --> META
    ETL --> DIM
    ETL --> FACT
    ETL --> MART
    CLI --> AN --> MART
    AN --> FACT
    AN --> OLTP
```

Две базы, два клиента. Единственный `@Primary DataSource` Spring — PostgreSQL (OLTP, staging, карантин, watermark, журнал). ClickHouse — отдельный Hikari-пул, не primary, не репозиторий заданий. Распределённой транзакции нет и не предполагается: PostgreSQL фиксирует успех последним, ClickHouse идемпотентен к повтору вставки.

Роли схем:

| Место | Что хранит | Чего не хранит |
| --- | --- | --- |
| `warehouse` | Операционная модель | Журнал ETL, карантин, витрины |
| `staging` | Снимок извлечённого батча | Историю дольше трёх успешных батчей |
| `etl` | Watermark, журнал, карантин, реестр загруженных движений, история DDL ClickHouse | Факты и остатки |
| `warehouse_dwh` в ClickHouse | Измерения, факт, витрины, календарь | Сырой OLTP, карантин, журнал |

### Стек, который нельзя подменять

- Java 25. В родительском POM Boot свойство компилятора — `java.version`, не `maven.compiler.source`. В PR 1 явно задать `<java.version>25</java.version>`. Иначе `spring-boot-starter-parent` 4.1.3 соберёт код как Java 17, даже если в старом `pom.xml` стояли `maven.compiler.source` и `target` 25. Не понижать язык.
- Spring Boot **4.1.3** (актуальный патч линии 4.1 на 2026-11-30, релиз 19 ноября 2026). Перед реализацией сверить Maven Central и закрепить последний патч 4.1.x. Линию 4.2 без согласования не брать: зафиксирована линия 4.1. Boot 3.5 Java 25 умеет (системные требования 3.5.16: Java 17–25, `JavaVersion.TWENTY_FIVE` есть с 3.5.7). Стартеры Boot 3 не использовать не из-за JDK, а потому что курс зафиксировал линию 4.1, а автоконфигурация Flyway в Boot 4 вынесена в отдельный стартер.
- Родитель: `org.springframework.boot:spring-boot-starter-parent:4.1.3`. Версии артефактов BOM не писать явно.
- Зависимости: `spring-boot-starter`, `spring-boot-starter-jdbc`, `spring-boot-starter-validation`, `spring-boot-starter-flyway`, `org.flywaydb:flyway-database-postgresql` (scope `runtime`, без версии), `org.postgresql:postgresql` (runtime), `spring-boot-starter-test`.
- ClickHouse JDBC **не** в BOM Spring. Координаты: `com.clickhouse:clickhouse-jdbc`, classifier `all`, версия не ниже 0.9.4 (с этой версии есть и артефакт `com.clickhouse:clickhouse-jdbc-all`). Класс драйвера, подтверждённый документацией ClickHouse: `com.clickhouse.jdbc.ClickHouseDriver` — фасад, по умолчанию ведёт на JDBC V2. Не использовать `ru.yandex.clickhouse.ClickHouseDriver` и не вызывать классы client-v2 напрямую. Если classifier `all` у выбранного патча снят, брать `clickhouse-jdbc-all`. Точную версию закрепить при реализации по Maven Central (линия 0.9.x или 0.11.x; на 2026-11-30 `jdbc-v2` 0.11.2 опубликован, фасад в `clickhouse-jdbc` остаётся тем, что описан в JDBC docs).
- Testcontainers: версия из BOM Boot. Модуль ClickHouse — `org.testcontainers.clickhouse.ClickHouseContainer` (исходник Testcontainers на main). Координата артефакта в линии 2.x — `org.testcontainers:testcontainers-clickhouse`, в линии 1.x — `org.testcontainers:clickhouse`. Если импорт BOM не подтягивает модуль, fallback — `GenericContainer` с образом `clickhouse/clickhouse-server:25.8` и ожиданием HTTP `GET /ping`. Класс контейнера подтвердить при реализации, не выдумывать другой пакет.
- PostgreSQL: образ `postgres:16`. ClickHouse: `clickhouse/clickhouse-server:25.8`. Линия 25.8 была LTS, последний патч серии — 25.8.33.x (в частности 25.8.33.6 от 26 августа 2026). Поддержка upstream закончилась 29 августа 2026. На ноябрь 2026 поддерживаемые LTS — 26.3 и 26.8. Тег 25.8 закреплён сознательно, это не «текущий LTS» и не `latest`. При реализации можно сузить тег до конкретного патча 25.8.x. На 26.8 без повторной проверки `DateTime64` в `ReplacingMergeTree` и `REPLACE PARTITION` не переходить.
- Flyway владеет только PostgreSQL. В Boot 4 автоконфигурация Flyway живёт в `spring-boot-starter-flyway`; одного `flyway-core` недостаточно, миграции молча не стартуют. Для PostgreSQL обязателен модуль `flyway-database-postgresql` (ядро Flyway 10+ больше не содержит этот диалект).
- Jackson не добавлять: JSON API нет. Карантин хранит колонки, не документ.

Точка входа — не-веб приложение:

```yaml
spring:
  main:
    web-application-type: none
  config:
    import: optional:file:./application-local.yaml
```

`spring-boot-starter-web`, `spring-boot-starter-webmvc`, `spring-boot-starter-data-jpa` не добавлять. `@EnableScheduling` и `@EnableAsync` не включать: в v1 нет фоновых задач.

### Пакеты

Корень `org.dbcourse.warehouse`. Упаковка по фиче. Публичные типы при реализации получают Javadoc; здесь только имена и ответственность. Внедрение — через конструктор. Параметры команд и свойства — records. Ошибки предметной области — непроверяемые исключения с контекстом (`batchId`, `sourceId`, шаг). Логи — SLF4J.

| Пакет | Типы |
| --- | --- |
| корень | `WarehouseApplication` |
| `config` | `WarehouseProperties`, `ClickHouseDataSourceConfig`, `ClickHouseMigrator` |
| `cli` | `WarehouseCommandRunner` |
| `generator` | `InitialLoadGenerator`, `IncrementalGenerator`, `DirtyDataGenerator`, `StockInvariantChecker` |
| `oltp` | репозитории JDBC, перечислены ниже |
| `etl` | `EtlOrchestrator`, `WatermarkRepository`, `StagingExtractor`, `MovementDataQualityChecker`, `SurrogateKeyFactory`, `DimensionLoader`, `FactLoader`, `MartRefresher`, `QuarantineRepository`, `EtlBatchRepository`, `LoadedMovementRegistry`, `FailureInjection` |
| `analytics` | `AnalyticsRunner`, `BenchRunner`, `ReconciliationChecker` |

Репозитории `oltp` (JdbcTemplate, пакетные `batchUpdate`, не JPA):

- `CategoryRepository`, `ProductRepository`, `SupplierRepository`, `WarehouseRepository` — `insertBatch`, `findChanged(Optional<OffsetDateTime>, OptionalLong, limit)`.
- `ReceiptRepository`, `ShipmentRepository` — `insertDocumentBatch`, `insertLineBatch`. ETL их не читает.
- `StockMovementRepository` — `insertBatch`, `findChanged`, `updatePrices` (для инкремента), `assertSignedSumMatchesBalance`.
- `StockBalanceRepository` — `upsertBatch`, `findAll` для сверки.

Сигнатура ключа инкремента у всех читаемых репозиториев одна:

```java
List<T> findChanged(
        Optional<OffsetDateTime> modifiedAtExclusive,
        OptionalLong sourceIdExclusive,
        int limit);
```

Контракт один. Экстрактор передаёт оба аргумента пустыми только когда в `etl.watermark` нет строки этой таблицы: SQL тогда `ORDER BY modified_at, id LIMIT ?` без `WHERE`. Если строка watermark есть, оба значения заданы вместе и предикат `WHERE (modified_at, id) > (?, ?)`. Индекс `(modified_at, id)` делает его индексным поиском. Сентинел вроде `1970-01-01` или `OffsetDateTime.MIN` не подставлять: он молча отрежет строки со штампом раньше сентинела. Пустой `Optional` и обязательный `OffsetDateTime` одновременно не объявлять.

### Команды CLI

`ClickHouseMigrator` — отдельный `ApplicationRunner` с `@Order(0)`. Он выполняется и в CLI, и в `@SpringBootTest`, потому что тестам нужны таблицы ClickHouse. `WarehouseCommandRunner` реализует `CommandLineRunner` и `ExitCodeGenerator`. Пустой `args` — это код выхода 1 и немедленный return: ни одна команда не запускается, исключение не бросается, `System.exit` не вызывается. В тесте контекст из-за этого не падает; сценарии зовут генераторы и `EtlOrchestrator` как бины, а не через runner. Ошибки предметной области и сбой пайплайна переводятся в код 2 через `ExitCodeExceptionMapper`. Отказ до работы (нет команды, пустая или непустая база не по режиму, чужое имя базы) — код 1 тем же mapper или через `ExitCodeGenerator`. Планировщика нет.

| Команда | Действие |
| --- | --- |
| `generate-initial` | Справочники и история. Отказ, если в `warehouse.stock_movement` уже есть строки (код выхода 1). |
| `generate-incremental` | Новые товары и движения со следующего бизнес-дня после бизнес-максимума, не после `SELECT max(event_ts)` по всему журналу. Отказ, если истории нет. |
| `generate-dirty` | Пачка заведомо плохих движений с `modified_at` новее текущего максимума. Чистый генератор такое не пишет. |
| `etl` | Инкремент от watermark. Если строк watermark нет — это и есть первая полная загрузка. |
| `etl --full` | Срез аналитических таблиц ClickHouse, сброс watermark, staging, карантина и `etl.loaded_movement`, затем та же загрузка с начала. Журнал не удаляется. |
| `analytics` | Исполняет SQL-файлы `classpath:analytics/*.sql` по имени и печатает результат. |
| `bench` | Три пары запросов, протокол измерений ниже. |
| `reconcile` | Сверка сценария 8. Нужна защите, поэтому это отдельная команда, а не скрытый шаг. |

Код выхода: 0 — успех, 1 — отказ до работы (нет аргументов, пустая база, непустая база, чужое имя базы ClickHouse), 2 — сбой генератора или ETL. Код отдаёт Spring через `ExitCodeGenerator` / `ExitCodeExceptionMapper`, не через `System.exit` внутри бина.

Профиль объёма: `--profile=default|large` перекрывает `warehouse.generator.profile` только у `generate-initial` и `bench`.

### Конфигурация

Секретов в git нет. `application.yaml` ссылается только на переменные окружения. Локальные значения студент кладёт в неотслеживаемый `.env` (Compose) и при необходимости в `application-local.yaml`. Для стенда курса пароль обеих СУБД — строка `warehouse`; она записана здесь, в проектном решении, и не копируется в коммитящиеся файлы как «настоящий» секрет. Пустое значение пароля — отказ на старте.

```java
@ConfigurationProperties(prefix = "warehouse")
public record WarehouseProperties(
        Generator generator,
        Etl etl,
        Clickhouse clickhouse) {

    public record Generator(
            long seed,
            String profile,
            Map<String, Profile> profiles,
            int incrementalMovements,
            int incrementalNewProducts,
            int incrementalRenames,
            int incrementalPriceCorrections,
            LocalDate startDate,
            int historyDays) {}

    public record Profile(
            int movementTarget,
            int productCount,
            int warehouseCount,
            int supplierCount,
            int categoryCount) {}

    public record Etl(
            int stagingRetentionBatches,
            int quantityCeiling,
            LocalDate calendarStart,
            LocalDate calendarEnd,
            int extractPageSize,
            int clickHouseBatchSize,
            int generatorJdbcBatchSize) {}

    public record Clickhouse(
            String jdbcUrl,
            String adminJdbcUrl,
            String username,
            String password,
            String database) {}
}
```

Значения по умолчанию, которые реализация обязана зашить в `application.yaml` (пароль — из окружения, не литералом):

| Ключ | Значение |
| --- | --- |
| `warehouse.generator.seed` | `42` |
| `warehouse.generator.profile` | `default` |
| `warehouse.generator.start-date` | `2024-01-01` |
| `warehouse.generator.history-days` | `730` |
| `profiles.default` | movements `500000`, products `200`, warehouses `5`, suppliers `20`, categories `10` |
| `profiles.large` | movements `2000000`, products `500`, warehouses `5`, suppliers `30`, categories `10` |
| `incremental-movements` | `5000` |
| `incremental-new-products` | `20` |
| `incremental-renames` | `15` |
| `incremental-price-corrections` | `5` |
| `etl.staging-retention-batches` | `3` |
| `etl.quantity-ceiling` | `1000000` |
| `etl.calendar-start` | `2023-12-01` |
| `etl.calendar-end` | `2029-12-31` |
| `etl.extract-page-size` | `10000` |
| `etl.click-house-batch-size` | `10000` |
| `etl.generator-jdbc-batch-size` | `2000` |
| `clickhouse.database` | `warehouse_dwh` |
| `clickhouse.jdbc-url` | `jdbc:clickhouse://localhost:8123/warehouse_dwh?compress=1&async_insert=0` |
| `clickhouse.admin-jdbc-url` | тот же хост, база `default` (только `CREATE DATABASE`) |

`async_insert=0`, чтобы `executeBatch` не возвращал управление, пока блок принят сервером только в буфер. Ждать фоновый merge тестам не нужно: чтение факта не зависит от того, схлопнулись ли куски.

```java
@Configuration
public class ClickHouseDataSourceConfig {

    @Bean(name = "clickHouseDataSource", destroyMethod = "close")
    public HikariDataSource clickHouseDataSource(WarehouseProperties properties) {
        WarehouseProperties.Clickhouse ch = properties.clickhouse();
        if (ch.password() == null || ch.password().isBlank()) {
            throw new IllegalStateException("warehouse.clickhouse.password is empty");
        }
        if (!"warehouse_dwh".equals(ch.database())) {
            throw new IllegalStateException("refusing ClickHouse database " + ch.database());
        }
        HikariDataSource ds = new HikariDataSource();
        ds.setPoolName("clickhouse");
        ds.setJdbcUrl(ch.jdbcUrl());
        ds.setUsername(ch.username());
        ds.setPassword(ch.password());
        ds.setDriverClassName("com.clickhouse.jdbc.ClickHouseDriver");
        ds.setMaximumPoolSize(2);
        ds.setReadOnly(false);
        return ds;
    }
}
```

Spring сам поднимает primary-пул из `spring.datasource.*`. Второй бин не помечать `@Primary`. Имя базы проверяется ещё раз в рантайме запросом `SELECT currentDatabase()` перед любым DDL и перед `--full`. Аналогично primary-пул проверяет `SELECT current_database()` = `warehouse`. Это защита от «почистил не ту базу», а не от злоумышленника.

Flyway:

```yaml
spring:
  datasource:
    url: ${WAREHOUSE_PG_URL}
    username: ${WAREHOUSE_PG_USER}
    password: ${WAREHOUSE_PG_PASSWORD}
  flyway:
    enabled: true
    locations: classpath:db/migration
    schemas: etl,warehouse,staging
    default-schema: etl
    create-schemas: true
```

История Flyway лежит в `etl.flyway_schema_history`. В миграциях все объекты квалифицированы именем схемы, на `search_path` расчёт не делать.

### Генератор

Один поток, один `java.util.random.RandomGenerator`. Алгоритм `L64X128MixRandom` (JDK, не `java.util.Random` и не несеянный `ThreadLocalRandom`):

```java
RandomGenerator rng = RandomGeneratorFactory.of("L64X128MixRandom").create(seed);
```

Инкрементальный запуск пересоздаёт генератор так: `create(seed ^ 0xA5A5A5A5A5A5A5A5L ^ maxMovementId)`. От пустой базы `generate-initial`, затем `generate-incremental` дают один и тот же результат. Повторный incremental видит новый `max(id)` и пишет следующую порцию, а не ту же самую. Это продолжение ряда, не реплей.

Идентификаторы `GENERATED ALWAYS AS IDENTITY` детерминированы, только если вставки идут в одном порядке и нет отката после `nextval`. Генератор вставляет родителей раньше детей, батчами, и не делает построчных откатов. Откат успешного дня не предусмотрен: при любом исключении команда завершается с кодом 2, база считается грязной, студент делает `TRUNCATE` (скрипт в разделе выката) и запускает генерацию заново. Догенерировать «с места обрыва» v1 не умеет.

Время бизнеса синтетическое, не `now()`. Иначе seed не воспроизводит `modified_at`. Часовой пояс хранения — UTC. Дата движения в ClickHouse — календарный день этого UTC-времени, без сдвига машины студента.

Справочники, в порядке вставки:

| Сущность | Количество в `default` | Натуральный ключ | Имя |
| --- | --- | --- | --- |
| category | 10 | id | `Категория {id}` |
| supplier | 20 | `SUP-%03d` | `Поставщик {id}` |
| warehouse | 5 | `WH-%02d` | `Склад {id}` |
| product | 200 | `SKU-%05d` | `Товар {id}` |

`product.category_id = (id - 1) % categoryCount + 1`. Единица измерения только `PCS`. `created_at = modified_at = startDate` в `00:00:00Z` для всех справочников начальной генерации.

Цены, без RNG, чтобы формулу можно было пересчитать руками:

```text
basePrice   = 50.00 + (productId * 37 % 4950)          -- 50.00 .. 4999.00
years       = dayIndex / 365.0
drift       = 1 + 0.08 * years                          -- +8% за год
seasonPrice = 1 + 0.02 * sin(2π * dayOfYear / 365)
purchase    = round(basePrice * drift * seasonPrice, 2, HALF_UP)
margin      = 1.20 + 0.01 * (productId % 5)            -- 1.20 .. 1.24
issue       = round(purchase * margin, 2, HALF_UP)
```

`list_price` товара при создании равен `purchase` на `dayIndex = 0`. На факте хранится цена строки документа в момент события, поэтому история стоимости не зависит от того, что список позже изменили.

Сезонность при плоском суточном бюджете движений (иначе нельзя попасть ровно в 500 000):

```text
shipFraction(month) = 0.50 + 0.20 * sin(2π * (month - 9) / 12)
```

Декабрь: `sin(π/2) = 1`, доля отгрузок 0.70. Июнь: доля 0.30. На дне с квотой `q` сначала считаются целые квоты: `shipQuota = floor(q * shipFraction)`, `receiptQuota = q - shipQuota`. Количество в строке: поступление `30` штук, отгрузка `10` штук. Для товаров с `product_id % 10 == 0` в ноябре и декабре размер отгрузки `18` штук — эта когорта к концу года упирается в остаток и даёт низкое покрытие для запроса дефицита. Остальные товары в среднем копят запас: в декабре 0.30×30 против 0.70×10.

Суточный бюджет ровно бьёт цель. `movementTarget / historyDays` — целое частное, первые `movementTarget % historyDays` дней получают `+1`. Для 500 000 и 730 дней: 680 дней по 685 движений и 50 дней по 684. Сумма 500 000. Профиль `large` считает той же формулой от 2 000 000. `dayIndex` идёт от 0 до `historyDays - 1` включительно. При `startDate = 2024-01-01` и 730 днях последний день начальной истории — `2025-12-31`.

Порядок внутри дня, в памяти, затем пачками JDBC по `generatorJdbcBatchSize` (2000) в одной транзакции на день:

1. Сгруппировать плановые поступления в документы `(supplier, warehouse, day)`. Поставщик строки: `(productId + dayIndex) % supplierCount + 1`. Склад: `(productId + dayIndex) % warehouseCount + 1`. Товары обходятся round-robin по `id`, начиная со сдвига `dayIndex`.
2. Вставить `receipt`, `receipt_line`, `stock_movement` типа `RECEIPT`, увеличить остаток в памяти и в `stock_balance`.
3. Аналогично отгрузки, но не больше текущего остатка пары `(warehouse, product)`. Поставщика у отгрузки нет.
4. Если слоты отгрузки не выбраны из-за нулевого остатка, добрать день поступлениями, чтобы число движений суток равнялось квоте. Сезонность из-за этого чуть сглаживается, но не исчезает: размер отгрузки и доля слотов заданы формулой, а не отчётом.
5. `event_ts` поступления — `startDate + dayIndex` в `08:00:00Z` плюс секунда на номер строки. Отгрузка — `15:00:00Z` плюс секунда. `created_at = modified_at = event_ts`.
6. Номер документа: `RCT-{yyyyMMdd}-{warehouseId}-{n}` и `SHP-{yyyyMMdd}-{warehouseId}-{n}`.

Каждое чистое движение порождено ровно одной строкой документа, количества совпадают, `stock_balance.on_hand` равен сумме знаковых движений и не бывает отрицательным. После последнего дня `StockInvariantChecker` выполняет этот расчёт одним SQL и при расхождении бросает исключение. Генератор не пишет `ADJUSTMENT`.

Бизнес-максимум — один и тот же запрос везде, где нужен «следующий бизнес-день». Это `max(event_ts)` только по строкам, у которых UTC-день лежит в `[calendarStart, calendarEnd]` (`2023-12-01` .. `2029-12-31`) и не равен `1999-01-01` или `2099-01-01`. `SELECT max(event_ts)` по всему `stock_movement` запрещён: после `generate-dirty` он равен сентинелу `2099-01-01`, следующий день `2099-01-02` вне календаря, и строка уходит в `INVALID_DATE`. Снимок снимается до вставки грязных строк и больше не перечитывается из журнала, пока эта пачка пишется.

Инкремент (`IncrementalGenerator`) стартует со следующего календарного дня после текущего бизнес-максимума, время штампа `00:00:00Z`. Пока сентинелов нет, это совпадает с последним чистым днём. На профиле `default` начальная история кончается `2025-12-31`, первый штамп — `2026-01-01`.

Сетка первого инкремента — не «один день на 5000» и не квота исходных ~685. Берутся следующие `historyDays` дней от штампа, но не дальше `calendarEnd`. Суточные квоты — остаточный расклад: числитель `incrementalMovements` (5000), знаменатель 730. Частное 6, остаток 620: первые 620 дней по 7 движений, последние 110 по 6. Сумма `620 * 7 + 110 * 6 = 5000`. Правила внутри дня те же. Первый день — `2026-01-01`, последний — `2027-12-31`.

- Новые товары: `incrementalNewProducts` штук, следующие identity, те же формулы имени и цены. `created_at = modified_at =` штамп инкремента, не `startDate`.
- Новые движения: как в сетке выше.
- Переименование и цена списка: `incrementalRenames` товаров с наименьшими `id`. Имя становится `Товар {id} (ред. 2)` только если суффикса ещё нет. `list_price = round(list_price * 1.05, 2)` только вместе с первой наклейкой суффикса, не на каждом повторном запуске. `modified_at` — штамп инкремента. Исторические движения при этом не переписываются, старые факты сохраняют старый суррогат.
- Коррекция цены уже загруженного движения: `incrementalPriceCorrections` движений с наименьшими `id`, у которых ещё `modified_at = event_ts` (генератор их не трогал). `unit_price = unit_price + 1.00`, `modified_at` — штамп инкремента. Зерно (товар, склад, дата, id) не меняется. Повторный `generate-incremental` эти строки больше не выбирает. Это сценарий 4: строка уже была в DWH, watermark её раньше прошёл, новый `modified_at` заставляет extract взять её снова.

Повторный `generate-incremental` не повторяет ни суффикс, ни надбавку `1.00`. Его штамп — снова следующий день после бизнес-максимума, а не `max(event_ts)` по журналу. На профиле `default` после строки 13 и починки этот день — `2028-01-03`, не `2028-01-01`: `2028-01-01` занят строкой 13, `2028-01-02` — починенным поступлением. Сетка идёт по `2029-12-30` включительно и на этом останавливается, даже если `historyDays = 730` просит дальше. От `2028-01-03` до `2029-12-30` включительно 728 дней. Квота тех же 5000 движений: `728 * 6 = 4368`, остаток 632, первые 632 дня по 7, последние 96 по 6 (`632 * 7 + 96 * 6 = 5000`). Конец `2029-12-30`, не `2030-01-01`.

`appendMovementsOnly(30)` для сценария 6 использует тот же бизнес-максимум и тот же `seed ^ 0xA5A5A5A5A5A5A5A5L ^ maxMovementId`. На профиле `default` после починки это 30 дней `2028-01-03` .. `2028-02-01`, без новых товаров, без переименований и без коррекции цен. Отдельной команды CLI нет. Короткий профиль теста считает даты той же функцией от своей истории, а не подставляет литералы 2028 года.

`DirtyDataGenerator` перед первой вставкой один раз запоминает бизнес-максимум и `max(modified_at)` уже существующих строк. Дальше журнал не перечитывает. `modified_at` грязных строк — этот снимок плюс `n` секунд, не `event_ts` сентинела: иначе watermark уедет в 2099 и движения 2028 года extract больше не увидит. `document_id` и `document_line_id` заполнены синтетическими отрицательными числами там, где правило не про документ. Внешних ключей и `CHECK` на журнале движений нет, иначе PostgreSQL не примет пачку. Целостность чистых данных держат ключи документов и пост-проверка генератора. У строк 1–6 и 10–12 `event_ts` равен дню снимка (`2027-12-31` на профиле `default`), а не новому максимуму.

| n | Код | Отличие от валидной строки |
| --- | --- | --- |
| 1 | `MISSING_REQUIRED` | `product_id` NULL |
| 2 | `INVALID_QUANTITY` | `quantity = 0` |
| 3 | `INVALID_QUANTITY` | `quantity = -3` |
| 4 | `INVALID_QUANTITY` | `quantity = 1000001` |
| 5 | `INVALID_PRICE` | `unit_price = -1` |
| 6 | `INVALID_PRICE` | `unit_price` NULL, тип `RECEIPT`, поставщик реальный |
| 7 | `INVALID_DATE` | `event_ts` NULL |
| 8 | `INVALID_DATE` | `event_ts = 1999-01-01` |
| 9 | `INVALID_DATE` | `event_ts = 2099-01-01` |
| 10 | `DANGLING_PRODUCT` | `product_id = -1` |
| 11 | `DANGLING_WAREHOUSE` | `warehouse_id = -1` |
| 12 | `DANGLING_SUPPLIER` | тип `RECEIPT`, `supplier_id = -1`, товар и склад реальные |
| 13 | `IMPOSSIBLE_OPERATION` | `SHIPMENT`, реальные товар и склад, `quantity = on_hand + 1000`, цена `10.00`. `event_ts` — день снимка бизнес-максимума плюс один день, `15:00:00Z`. На профиле `default` после первого инкремента это `2028-01-01`, не `2099-01-02`. День внутри календаря и не сентинел, поэтому код остаётся `IMPOSSIBLE_OPERATION`. |

`DUPLICATE_SOURCE_ID` генератором не создаётся: первичный ключ OLTP это запрещает. Правило покрыто модульным тестом чекера (две staged-строки с одним `source_id` и разным количеством).

### Оркестратор ETL

Класс `EtlOrchestrator`. Шаги строго по порядку. Боевой `FailureInjection` — пустой бин `@ConditionalOnMissingBean`. Тест подставляет свой `@TestConfiguration` и тем самым не даёт подняться второму бину. Двойник бросает `EtlFailedException` один раз после названного шага и дальше молчит.

1. `recoverAbandonedBatches` — строка журнала в `RUNNING` помечается `FAILED`, `error_message = 'abandoned: no graceful finish'`, staging этого `batch_id` удаляется. Watermark не трогается.
2. `startBatch` — вставка `etl.etl_batch` со статусом `RUNNING` и немедленный commit. `mode = FULL`, если передан `--full` или watermark ещё нет, иначе `INCREMENTAL`. `attempt_no = 1`, если предыдущего батча нет или он `SUCCESS`; иначе `previous.attempt_no + 1` и `retried_from_batch_id` указывает на него.
3. `resetForFullLoad` — только для `--full`, и только после проверки `currentDatabase()`. `TRUNCATE` факта, витрин, `dim_product`, `dim_supplier`, `dim_warehouse`. Сразу после `TRUNCATE` заново вставить три unknown-строки (`sk = 0`) в `dim_supplier`, `dim_warehouse`, `dim_product`. Мигратор их не восстановит: `etl.ch_schema_history` скрипт второй раз не запускает. Статические `dim_date` и `dim_movement_type` не удаляются, unknown-тип движения остаётся. В PostgreSQL удаляются watermark, staging, карантин, `etl.loaded_movement`.
4. `extract` — по каждой отслеживаемой таблице страницы по `extractPageSize`, commit staging на каждую страницу. Список таблиц фиксирован: `warehouse.category`, `warehouse.product`, `warehouse.supplier`, `warehouse.warehouse`, `warehouse.stock_movement`. Документы и `stock_balance` не читаются: аналитические атрибуты документа уже скопированы на движение генератором, остаток OLTP нужен только сверке. `warehouse.category` нужна только учёту watermark. Отдельного `dim_category` нет, в ClickHouse категория не грузится, в `rows_loaded` её строки дают 0. Имя категории копируется в версию товара в момент записи этой версии. Переименование категории само по себе новую версию товара не открывает.
5. Если извлечено 0 строк и это не `--full` — `completeEmpty`: журнал `SUCCESS`, счётчики нулевые, ClickHouse и витрины не пишутся, watermark не сдвигается. Это сценарии 2 и 7. До `loadFacts` управление не доходит, поэтому точка отказа сценария 6 на пустом extract не срабатывает. Сценарий 6 обязан прийти сюда с `rows_read > 0`.
6. `clearQuarantine` — `DELETE FROM etl.quarantine` по парам `(source_table, source_id)`, которые лежат в staging этого батча. Это единственное место, где снятый ранее отказ исчезает. `ON CONFLICT DO UPDATE` обновляет только строку, которая провалилась снова, и прошедшую проверку сам не удаляет.
7. `runDataQuality` — Java-чекер, не «фильтр в SQL загрузчика». Новые отказы вставляются после удаления, не вместо него.
8. `loadDimensions`. Категории сюда не входят.
9. `loadFacts`. Точка отказа для сценария 6: `FailureInjection.after("load-facts")`. К этому моменту факт уже принял блоки батча.
10. `refreshMarts`. Чистое изменение SCD2 без принятых движений витрины не пересобирает.
11. `commitSuccess` — одна транзакция PostgreSQL: upsert `etl.loaded_movement`, сдвиг watermark по каждой таблице на максимальные `(source_modified_at, source_id)` **среди всех** staged-строк батча, включая отклонённые, журнал `SUCCESS`, удаление staging старее последних `stagingRetentionBatches` успешных батчей. Карантин и журнал не чистятся никогда. Раньше этого шага watermark не двигается, в том числе в промежуточных PR, где ClickHouse ещё нет.

Любое исключение на шагах 4–10: staging текущего `batch_id` удаляется, журнал `FAILED` с текстом исключения, watermark и `loaded_movement` не меняются. Уже записанные блоки ClickHouse остаются. Повтор их переваривает. Удаление карантина на шаге 6 при таком обрыве не восстанавливается из журнала: повторный extract тех же id (watermark на месте) снова выполняет шаг 6 и заново вставляет актуальные отказы.

Watermark хранит пару `(last_modified_at, last_source_id)`, а не одну метку времени: у двух строк бывает один и тот же `modified_at`. Предикат строго больше пары, поэтому граница не читается повторно и не теряет соседа с тем же временем.

Отклонённая строка сдвигает watermark. Иначе одна грязная запись навсегда блокирует инкремент. Исправление данных — это `UPDATE` в OLTP с новым `modified_at`. Следующий extract видит строку, шаг 6 снимает старый карантин по этому `source_id`, и если проверка прошла, отказ не вставляется заново. Без шага 6 уникальный ключ карантина оставил бы старую причину, и сверка исключила бы уже исправленный id.

```mermaid
sequenceDiagram
    participant C as CLI
    participant O as EtlOrchestrator
    participant P as PostgreSQL
    participant H as ClickHouse
    C->>O: etl
    O->>P: INSERT etl_batch RUNNING (commit)
    O->>P: extract keyset в staging (страницы)
    O->>P: DELETE карантина по staged id, затем INSERT отказов
    O->>H: INSERT измерений и факта
    O->>H: REPLACE PARTITION витрин
    O->>P: loaded_movement + watermark + SUCCESS (одна транзакция)
    O-->>C: код 0, rows_read/loaded/rejected
```

```mermaid
sequenceDiagram
    participant C as CLI
    participant O as EtlOrchestrator
    participant P as PostgreSQL
    participant H as ClickHouse
    C->>O: etl (попытка 1)
    O->>P: RUNNING attempt_no=1
    O->>H: часть INSERT факта уже легла
    O--xO: сбой после load-facts
    O->>P: DELETE staging, статус FAILED, watermark прежний
    C->>O: etl (попытка 2)
    O->>P: RUNNING attempt_no=2, retried_from=1
    O->>P: тот же extract, watermark не сдвинут
    O->>H: повторный INSERT, тот же row_version
    Note over H: ReplacingMergeTree хранит одну версию ключа
    O->>H: REPLACE PARTITION тех же месяцев
    O->>P: SUCCESS и только теперь watermark
```

Определения счётчиков журнала, их нельзя «улучшать» по ходу:

- `rows_read` — число строк, записанных в staging по всем пяти таблицам.
- `rows_rejected` — число source-строк, оставшихся в карантине этим батчем.
- `rows_loaded` — число принятых строк, отправленных в ClickHouse (новые или закрытые версии измерений плюс принятые движения). Строки `staging.category` в счётчик не входят: категория в ClickHouse не грузится. Строки витрины тоже не входят: витрина заменяется, а не копится. Список партиций пишется в лог.
- `error_message` — `NULL` при `SUCCESS`.

### Идемпотентность

Повтор без изменений источника читает ноль строк, потому что предикат строго больше watermark. Это основной механизм сценариев 2 и 7, а не дедупликация вставки.

Повтор после частичной загрузки:

- Факт: `ReplacingMergeTree(row_version)`. Версия — `modified_at` источника в UTC (`DateTime64(6, 'UTC')`). Документация движка: из строк с одинаковым ключом сортировки остаётся максимальная версия; при равной версии остаётся последняя вставленная. Повтор с тем же `modified_at` вставляет ту же полезную нагрузку, показатель не меняется. Токены дедупликации вставки не используются: на нереплицированном `MergeTree` они не являются гарантией корректности, а `ReplicatedMergeTree` проекту запрещён.
- Ключ схлопывания — весь `ORDER BY`, не `PRIMARY KEY`. В документации ClickHouse это сказано прямо. Поэтому зерно, которое имеет право меняться у уже загруженного движения, не входит в `ORDER BY`. Неизменяемы `warehouse_nk`, `product_nk`, `movement_date`, `source_movement_id`. Смена любого из них — не «обновление», а `IMMUTABLE_GRAIN` в карантин, факт не переписывается. Иначе старая и новая строки имели бы разный ключ сортировки и жили бы обе.
- Витрины не вешаются материализованным представлением на `INSERT` в факт. Такое представление посчитало бы блок повторной вставки ещё раз, до того как merge схлопнет версии, и оборот удвоился бы. Обновление витрины — `INSERT SELECT` в таблицу той же структуры и `REPLACE PARTITION` затронутого месяца. Повтор заменяет партицию тем же результатом.
- Карантин не накапливает копий: уникальный ключ `(source_table, source_id, reason_code)`, вставка делается как `INSERT ... ON CONFLICT DO UPDATE` (обновляются `batch_id`, `attempt_no`, `reason_detail`, полезная нагрузка, `rejected_at`). Шаг 6 до проверки удаляет карантинные строки извлечённых `source_id`. Прошедшая повторно строка не вставляется заново и в карантине не остаётся. Один только upsert этого не делает.
- `batch_id` — новый на каждую попытку, в том числе на повтор после `FAILED`. `attempt_no` — счётчик попыток подряд, пока не случится `SUCCESS`. Путать их нельзя: идемпотентность карантина сознательно не включает `batch_id`, иначе повтор попытки плодил бы одинаковые отказы.

Чтение факта, чтобы не посчитать несхлопнутые куски дважды. Горячий путь аналитики — витрины, обычный `MergeTree`, `FINAL` не нужен. Факт читается только при сборке витрины, в запросах уровня операции и в сверке, всегда так:

```sql
SELECT
    source_movement_id,
    argMax(movement_date, row_version)       AS movement_date,
    argMax(quantity_signed, row_version)     AS quantity_signed
    -- остальные меры и ключи так же
FROM fact_stock_movement
WHERE movement_date >= toDate('2024-01-01')
  AND movement_date <  toDate('2030-01-01')
GROUP BY source_movement_id
```

Фильтр по `movement_date` стоит до агрегации и отрезает партиции. Это законно, потому что дата входит в неизменяемое зерно: обе версии строки лежат в одной партиции. `FINAL` на горячем пути не использовать. Для разовой проверки глазками в клиенте `FINAL` допустим; сверять отчёт с путём `argMax`, а не с другим. Проекций в v1 нет: реестр `etl.loaded_movement` закрывает точечный вопрос «какой grain уже успешно загружен» первичным ключом PostgreSQL, без второго порядка сортировки в ClickHouse.

### Transform

Преобразования делаются в Java после DQ, над принятыми строками, не в генераторе и не «само» в ClickHouse.

- Время источника — `Instant` из `timestamptz`, не строка и не `Float64`. `movement_ts` пишется как `DateTime64(3, 'UTC')`: усечение до миллисекунд. `row_version`, `effective_from` и `effective_to` пишутся как `DateTime64(6, 'UTC')`: микросекунды того же `Instant`, без второго округления до миллисекунд. `row_version` — ключ сравнения `ReplacingMergeTree`, округление до миллисекунд склеило бы две правки внутри одной миллисекунды. Генератор сейчас ставит секундное разрешение, поэтому обе точности представляют один момент, но загрузчик всё равно шлёт их разными типами. Календарный `Date` факта — UTC-день `movement_ts`.
- Деньги считаются в `BigDecimal`, шкала 2, `HALF_UP`. В JDBC уходит `BigDecimal`. `double` запрещён.
- Тип движения: `trim` + верхний регистр. Значение вне `{RECEIPT, SHIPMENT}` до сюда не доходит (DQ).
- Производные меры движения: `quantity_received` и `quantity_shipped` (ровно одно из них ноль), `quantity_signed` (`+` поступление, `−` отгрузка), `amount = quantity * unit_price`.
- Календарь не вычисляется заново на каждой строке факта. `dim_date` заполняет мигратор ClickHouse на диапазон `2023-12-01 .. 2029-12-31`. Transform считает `date_key = year * 10000 + month * 100 + day` и убеждается, что день есть в измерении; иначе строка отклоняется как `INVALID_DATE`. Запас покрывает начальные 730 дней (по `2025-12-31`), первый инкремент (`2026-01-01` .. `2027-12-31`), строку 13 (`2028-01-01`), починку (`2028-01-02`) и вторую сетку (`2028-01-03` .. `2029-12-30`).
- Неизвестный поставщик: у отгрузки `supplier_id IS NULL` → `supplier_sk = 0`, `supplier_nk = 0`. Это единственный разрешённый unknown member на факте. Висячий товар или склад в unknown не отображается, оба идут в карантин.
- Суррогаты детерминированные, не sequence PostgreSQL. Sequence после обрыва между вставкой в ClickHouse и commit watermark выдала бы новый ключ на ту же версию, и в измерении остались бы две «текущие» жизни одного товара.

```java
public final class SurrogateKeyFactory {
    public static final long UNKNOWN = 0L;

    public long productKey(long productNk, int version) {
        return hash(productNk + "|" + version);
    }

    public long supplierKey(long supplierNk) {
        return hash("S|" + supplierNk);
    }

    public long warehouseKey(long warehouseNk) {
        return hash("W|" + warehouseNk);
    }

    private long hash(String natural) {
        byte[] digest = sha256(natural); // UTF-8, первые 8 байт, big-endian
        long value = ByteBuffer.wrap(digest).getLong();
        return value == UNKNOWN ? 1L : value;
    }
}
```

`SHA-256` берётся из JDK (`MessageDigest`), отдельной библиотеки нет. Усечение до 64 бит на тысячах версий товаров приемлемо; `sk = 0` зарезервирован за unknown member, при коллизии с нулём используется `1`. Коллизию двух разных входов реализация не маскирует.

Колонки `*_sk` — `Int64`, не `UInt64`. `ByteBuffer.getLong` даёт знаковый `long`, старший бит установлен примерно у половины входов. JDBC v2 отображает `UInt64` на `BigInteger`, а отрицательный `setLong` в `UInt64` сервер отвергает как выход за диапазон. `Int64` совпадает с тем, что фабрика уже возвращает, и `setLong` достаточен и на запись, и на чтение. Unknown member остаётся `0`. Модульный тест, помимо стабильности `(nk=1, version=1)` и неравенства версий 1 и 2, берёт вход, у которого первый байт SHA-256 не меньше `0x80`, и проверяет, что ключ отрицательный и не равен 0. В `BigInteger` и `Long.toUnsignedString` ключ не перекодировать.

### SCD2 товара и SCD1 остального

`dim_product` историзует атрибуты, которые меняет сценарий 4 и которые имеют смысл «как товар назывался и сколько стоил в списке»: `product_name`, `sku`, `unit`, `category_nk`, `category_name`, `list_price`.

Интервал версии полуоткрытый: `[effective_from, effective_to)`. Первая версия: `version = 1`, `effective_from = product.created_at`, `effective_to = 9999-12-31 00:00:00Z`, `is_current = 1`. При изменении сравниваемого набора: старая версия переписывается вставкой с тем же `(product_nk, version)`, `is_current = 0`, `effective_to = новый modified_at`, `row_version = modified_at`; новая версия получает `version + 1`, новый суррогат `productKey(nk, version + 1)`, `effective_from = modified_at`. Факты не обновляются. Движение получает ту версию, для которой `effective_from <= movement_ts < effective_to`. Движения после переименования ссылаются на новый суррогат, старые сохраняют старый.

Чтение измерения до merge такое же строгое, как чтение факта. Закрытие версии — вторая вставка с тем же `ORDER BY (product_nk, version)` и большим `row_version`. Пока куски не схлопнулись, голый `SELECT` возвращает и ещё открытую строку (`effective_to = 9999-12-31`, `is_current = 1`), и закрытую. Предикат `effective_from <= movement_ts < effective_to` тогда истинен для обеих, и историческое движение получило бы суррогат переименования. `WHERE is_current = 1` без агрегации запрещён и в загрузчике, и в аналитике.

Единственное чтение `dim_product`:

```sql
SELECT
    product_nk,
    version,
    argMax(product_sk, row_version)      AS product_sk,
    argMax(effective_from, row_version)  AS effective_from,
    argMax(effective_to, row_version)    AS effective_to,
    argMax(is_current, row_version)      AS is_current,
    argMax(product_name, row_version)    AS product_name,
    argMax(sku, row_version)             AS sku,
    argMax(unit, row_version)            AS unit,
    argMax(category_nk, row_version)     AS category_nk,
    argMax(category_name, row_version)   AS category_name,
    argMax(list_price, row_version)      AS list_price
FROM dim_product
GROUP BY product_nk, version
```

SCD1 читается так же, группа по натуральному ключу: `GROUP BY supplier_nk` и `GROUP BY warehouse_nk`, атрибуты через `argMax(..., row_version)`.

Таймлайн батча строится в памяти из этого схлопнутого набора плюс изменение из staging. Повтор того же изменения сравнивает атрибуты источника с `argMax` текущей версии, а не с сырой строкой, которая ещё может быть открытой. Совпало — вставки нет. Обрыв между закрытием старой версии и вставкой новой лечится повтором: закрытие с тем же `row_version` идемпотентно для движка, отсутствующая новая версия создаётся, потому что атрибуты источника не совпали ни с одной схлопнутой текущей.

Сурогат на факте, в том числе при повторной загрузке коррекции цены, выбирается по `event_ts`: та версия, у которой `effective_from <= movement_ts < effective_to`. Текущая версия (`is_current = 1`) для старого движения не используется. Переименование и правка цены старого движения в одном батче не перевешивают старый факт на новый суррогат.

Переименование категории само по себе новые версии товаров не порождает. Имя категории копируется в версию товара в момент создания этой версии. Сценарий 4 меняет товар, не категорию. Это сознательное сужение, чтобы одно переименование категории не переписывало всю историю.

`dim_supplier` и `dim_warehouse` — SCD1, `ReplacingMergeTree` по натуральному ключу. Смена имени затирает строку. `dim_movement_type` и `dim_date` статичны и пишутся мигратором, не ETL.

Реестр `etl.loaded_movement` обновляется только в `commitSuccess`. Проверка зерна смотрит его, а не полный скан факта. После обрыва на шаге 8 реестр ещё не знает о уже вставленных фактах; повторная вставка тех же ключей для движка безвредна.

### Качество данных

Класс `MovementDataQualityChecker`. Первая неуспешная проверка побеждает, у строки одна причина. Порядок:

1. `MISSING_REQUIRED` — нет товара, склада, количества, типа, `document_id` или `document_line_id`. Пустой тип и тип вне `{RECEIPT, SHIPMENT}` — тот же код. Отсутствующее `event_ts` сюда не входит.
2. `INVALID_QUANTITY` — количество не `null` и (`<= 0` или `> quantityCeiling`). `null` уже пойман шагом 1.
3. `INVALID_PRICE` — цена `null` или `< 0`. Цена обязательна и у поступления, и у отгрузки.
4. `INVALID_DATE` — `event_ts` пусто, UTC-день вне `[calendarStart, calendarEnd]` (`2023-12-01` .. `2029-12-31`, те же границы, что у `dim_date`), или UTC-день равен одному из явных сентинелов `1999-01-01` и `2099-01-01`. С часами ноутбука, `extractStartedAt` и допуском вроде `5m` событие не сравнивается. Синтетический инкремент `2026-01-01` .. `2029-12-30` лежит внутри календаря и этим правилом не отбраковывается. Сентинелы и так вне календаря; они названы отдельно, чтобы расширение `dim_date` не «вылечило» грязные строки 8 и 9. `null` кодируется как `INVALID_DATE`, а не `MISSING_REQUIRED`, чтобы на защите было видно отдельное правило даты. Это единственное сознательное сужение формулировки «event time входит в MISSING_REQUIRED». Строка 13 до этого правила не дотягивается отказом: её день внутри календаря и не сентинел, поэтому она доходит до `IMPOSSIBLE_OPERATION`.
5. `DANGLING_PRODUCT` — `product_id` не найден среди принятых в этом батче и среди `warehouse.product`. Если сам товар в этом батче отклонён, движение отклоняется этим же кодом, деталь `product rejected in batch`.
6. `DANGLING_WAREHOUSE` — аналогично.
7. `DANGLING_SUPPLIER` — для `RECEIPT` поставщик обязателен и должен существовать. Для `SHIPMENT` `NULL` законен; не-`NULL`, которого нет в справочнике, — этот код.
8. `DUPLICATE_SOURCE_ID` — внутри батча две строки с одним `source_id` и разным бизнес-содержимым (`product_id`, `warehouse_id`, `event_ts`, тип, количество, `document_line_id`). Полный дубль содержимого схлопывается в одну строку до transform и не является браком. Повторное извлечение уже загруженного id с тем же зерном — обновление (сценарий 4), не дубль. Запрос «есть ли id в факте» не сканирует ClickHouse: смотрит `etl.loaded_movement`.
9. `IMMUTABLE_GRAIN` — id уже есть в реестре, но не совпали склад, товар или дата (дата сравнивается как UTC-день).
10. `IMPOSSIBLE_OPERATION` — только по выжившим после шагов 1–9. Отклонённые раньше остаток не двигают.

Шаг 10 исполняется в памяти, отдельным SQL на каждую строку его делать нельзя. Для каждой пары `(warehouse, product)`, которую задевает батч:

- взять из ClickHouse уже лежащие движения пары в виде `argMax` по `source_movement_id` (на первой загрузке множество пустое);
- наложить принятых кандидатов батча поверх, по `source_movement_id` (повтор после обрыва заменяет, а не прибавляет количество);
- проиграть в порядке `(event_ts, source_movement_id)` с нуля;
- поступление прибавляет количество, отгрузка вычитает; если вычитать нечего, строка получает `IMPOSSIBLE_OPERATION` и в остаток проигрыша не входит.

Быстрый путь «прибавить дельту к текущей сумме» в v1 запрещён. После обрыва сумма в ClickHouse уже содержит эти id, и дельта посчитала бы их дважды. Полный проигрыш затронутых пар на 500 тысячах и даже на 2 миллионах — это десятки мегабайт, не отдельный контур.

Стартовый остаток проигрыша — ноль по фактам, а не `warehouse.stock_balance`. Операционный остаток включает ещё не загруженные и грязные строки, аналитическая проверка — нет.

### Витрины

Обе таблицы в ClickHouse, движок `MergeTree`. Партиция `toYYYYMM(movement_date)`, порядок `(warehouse_nk, product_nk, movement_date)`. Наполнение — только из дедуплицированного факта и измерений ClickHouse. PostgreSQL витрины не читают.

Почему не `ReplacingMergeTree` и не сумма поверх старого месяца: витрина — полный агрегат месяца. Замена партиции даёт ровно один набор строк. Дозапись инкремента double-count не отличима от законного поступления.

Технически на каждый затронутый месяц `YYYYMM`:

1. `TRUNCATE TABLE mart_*_stage`.
2. `INSERT INTO mart_*_stage SELECT ...` за этот месяц.
3. `ALTER TABLE mart_* REPLACE PARTITION YYYYMM FROM mart_*_stage`.

Выражение партиции — значение `toYYYYMM(movement_date)`, то есть число `202401`, не строка даты. Если конкретный патч 25.8 в `system.parts` покажет другой `partition_id`, использовать форму `REPLACE PARTITION ID '...'` с этим идентификатором, ключ партиционирования не менять. `TRUNCATE` + `REPLACE` синхронны относительно следующего `SELECT` в том же клиенте; `OPTIMIZE` и сон в тестах не нужны.

`mart_turnover`, зерно день × склад × товар, только дни, в которые было хотя бы одно принятое движение:

| Мера | Смысл |
| --- | --- |
| `qty_received`, `qty_shipped` | Суммы штук |
| `amount_received`, `amount_shipped` | Суммы денег соответствующего типа |
| `amount` | `amount_received + amount_shipped`, сумма оборота |
| `operation_count` | Число движений |
| `price_numerator` | Равен `amount` |
| `price_denominator` | `qty_received + qty_shipped` |

Средняя цена в запросе — `price_numerator / price_denominator`. Отдельным `avg(unit_price)` витрина не хранится: среднее средних по дням враньё. Деление денег — `Decimal`, не `Float64`. Имя и SKU на строке витрины — атрибуты версии товара, привязанной к последнему движению этого дня (`argMax` по `movement_ts` при сборке). Зерно группировки — `product_nk`, не суррогат: смена версии внутри дня не раскалывает оборот на две строки.

Окно пересборки оборота — только месяцы, в которые попали принятые в батче движения. Следующие месяцы не трогаются: у оборота нет переходящего остатка. Правая коррекция цены старого движения пересобирает месяц этого движения и больше ничего.

`mart_stock_balance`, зерно день × склад × товар, **включая дни без движений**. Правило остатка:

```text
closing_qty = opening_qty + qty_received - qty_shipped
opening_qty = closing предыдущего дня, для первого дня пары opening_qty = 0
```

Ряд пары начинается в день её первого принятого движения и идёт по календарю до `as_of_date` включительно. `as_of_date` — `max(movement_date)` дедуплицированного факта после загрузки батча, не настенные часы. Тогда сверка не зависит от дня защиты, а «текущий» остаток — последний день ряда. При неизменном зерне `max(movement_date)` по сырому факту совпадает с максимумом по `argMax`; для единообразия брать тот же дедуп-подзапрос.

Пересчёт, один алгоритм, без второго толкования «начала окна». `Dmin` — минимальная `movement_date` среди принятых движений батча. `monthStart` — первый день месяца `toYYYYMM(Dmin)`, не сам `Dmin`. Если правка попала на 15 ноября, `monthStart` — 1 ноября. Заменяются все партиции от `toYYYYMM(monthStart)` до `toYYYYMM(as_of_date)` включительно. `REPLACE PARTITION` стирает месяц целиком; вставка, начатая с 15 ноября, потеряла бы 1–14 ноября.

В ряд попадают все пары, у которых первое принятое движение не позже `as_of_date`, а не только пары батча. Для пары:

- `opening` на `monthStart` — `sum(quantity_signed)` дедуплицированного факта с `movement_date < monthStart`. Это не остаток из старой витрины и не сумма «до `Dmin`». Если первое движение пары позже `monthStart`, `opening = 0`, а ряд начинается в день первого движения.
- Иначе ряд идёт по каждому календарному дню от `max(first_movement, monthStart)` до `as_of_date` включительно, пересекая границы месяцев внутри окна одним проходом.
- `qty_received` и `qty_shipped` дня — сумма движений этого дня или `0`. В таблицу не пишется `NULL`: `avg` в запросе 10 пропускает `NULL` и завышает скорость расхода. Пустая группа в `sum` даёт `0`, голый `LEFT JOIN` без `ifNull` — нет. В `INSERT` обе меры прогоняются через `ifNull(..., 0)`.
- `opening_qty` дня = `opening` на `monthStart` плюс знаковая сумма дней ряда строго до этого дня. `closing_qty` = `opening_qty + qty_received - qty_shipped`. Следующий месяц того же прогона продолжает эту сумму. Отдельно пересчитывать его opening из факта можно, числа совпадут, второй источник истины не заводить.

Поздняя правка старого движения (дата неизменна, количество изменилось) сдвигает `Dmin` в прошлое, и все месяцы от `monthStart` до as-of пересобираются. Если заменить только день правки или начать вставку с `Dmin` внутри месяца, дни месяца до `Dmin` исчезнут, а incoming на 1-е число их не содержит. Это и есть дыра, из-за которой окно — месяц целиком, а не «с `Dmin`».

Чистое SCD2-обновление товара движений не принимает и витрины не пересобирает. Окно остатка — всегда `monthStart(Dmin)` .. `as_of`, без усечения до последних месяцев. Первый инкремент профиля `default` имеет `Dmin = 2026-01-01` и `as_of = 2027-12-31`, это 24 месяца, а не один и не два. Если оставить только два последних месяца, более ранние месяцы инкремента выпадут из `mart_stock_balance` и сверка остатка разъедется. Отдельная оптимизация «только тронутые пары внутри месяца» в v1 не делается: она сложнее замены партиции и легко расходится с идемпотентностью.

Верхняя оценка плотного ряда — не `500 × 5 × 730`. На профиле `large` ряд идёт с `2024-01-01` по `2029-12-30` включительно, это 2191 день: `500 × 5 × 2191 = 5 477 500` строк, если каждая пара живёт каждый день. На `default` та же длина и 200 товаров дают `2 191 000` строк. Оценка только по первым 730 дням (`1 825 000`) занижает витрину после инкремента.

Скелет сборки (логический):

```sql
-- monthStart = toStartOfMonth(Dmin)
-- opening(pair) = sum(quantity_signed) по deduped fact, movement_date < monthStart
-- spine: пары с first_movement <= as_of,
--        дни от max(first_movement, monthStart) до as_of
-- qty_received / qty_shipped = ifNull(sum дня, 0)
-- closing — running sum от opening, без фильтра «только пары батча»
```

Дни без движений обязательны, иначе окно 28 дней в запросе дефицита рвётся и скорость расхода завышается. Нулевые меры на этих днях — нули, не пустые значения.

### Аналитические запросы

Команда `analytics` выполняет файлы по порядку. Каждый файл — один оператор, в конце `SETTINGS use_query_cache = 0`. Параметры не склеиваются из командной строки: границы, где они нужны, написаны литералами в файле. Верхняя граница одна и та же в `deduped.sql`, в сверке и в бенч-файлах: `movement_date < toDate('2030-01-01')` при нижней `toDate('2024-01-01')`. Календарь заполнен по `2029-12-31`. Полуинтервал до `2026-01-01` прячет первый инкремент. Граница `2028-01-01` прячет строку 13 (`2028-01-01`), починку (`2028-01-02`) и вторую сетку (`2028-01-03` .. `2029-12-30`). `max(movement_date) + 1` как подстановка в SQL не используется: литерал проще и покрывает весь `dim_date`.

Подзапрос `deduped` везде один: `argMax` по `fact_stock_movement` с этим фильтром, группа `source_movement_id`. Общий фрагмент `analytics/deduped.sql` раннер подставляет вместо маркера `/*{{deduped}}*/` как текст ресурса, не как ввод пользователя.

Оконные функции — в запросах 04, 06, 07, 09, 10, 12. Запаздывание пишется `lagInFrame`, не `neighbor`. Это не стандартный `lag`. Кадр по умолчанию при `ORDER BY` заканчивается текущей строкой, поэтому предыдущая строка для смещения 1 видна, а `leadInFrame` при том же кадре — нет. Пропущенный третий аргумент — значение по умолчанию типа, не `NULL`: для чисел это `0`. Первый месяц товара получил бы `prev_price = 0`, первый месяц остатка — скачок `balance_change`, равный самому остатку. В запросах 06 и 09 третий аргумент — типизированный `NULL`, выражение приведено к `Nullable`. Комментарий в файле цитирует документацию ClickHouse: функция уважает кадр окна, а значение вне кадра заменяется на default, который по умолчанию не `NULL`. Кадр не удалять, чтобы «починить» ноль.

**01. Самые подвижные товары** — `analytics/01_active_products.sql`.

```sql
SELECT
    product_nk,
    argMax(sku, movement_date)          AS sku,
    argMax(product_name, movement_date) AS product_name,
    sum(qty_received)                   AS qty_received,
    sum(qty_shipped)                    AS qty_shipped,
    sum(qty_received) + sum(qty_shipped) AS qty_moved,
    sum(amount)                         AS amount,
    sum(price_numerator) / nullIf(sum(price_denominator), 0) AS avg_price
FROM mart_turnover
GROUP BY product_nk
ORDER BY qty_moved DESC
LIMIT 20
SETTINGS use_query_cache = 0;
```

`avg_price` — `sum(price_numerator) / sum(price_denominator)` по товару, не `avg(unit_price)` и не среднее дневных средних. `nullIf` оставляет `NULL`, если знаменатель нулевой. Без этой колонки в запросе меру легко выкинуть при сборке витрины и не заметить.

**02. Минимальный оборот** — `02_low_turnover.sql`. Тот же запрос, `ORDER BY amount ASC`. Генератор хотя бы одним поступлением задевает каждый товар, поэтому нулевая группа «товар без единой операции» в начальной истории не появляется. Смысл запроса — нижние 20 среди тех, у кого оборот есть.

**03. Динамика поступлений и отгрузок** — `03_monthly_dynamics.sql`.

```sql
SELECT
    toStartOfMonth(movement_date) AS month,
    sum(qty_received)             AS qty_received,
    sum(qty_shipped)              AS qty_shipped,
    sum(amount_received)          AS amount_received,
    sum(amount_shipped)           AS amount_shipped,
    sum(operation_count)          AS operations
FROM mart_turnover
GROUP BY month
ORDER BY month
SETTINGS use_query_cache = 0;
```

**04. Сезонность** — `04_seasonality.sql`. Окно: средний месяц и индекс к нему, плюс среднее того же календарного месяца за два года.

```sql
WITH monthly AS (
    SELECT
        toStartOfMonth(movement_date) AS month,
        toMonth(movement_date)        AS month_of_year,
        sum(qty_shipped)              AS qty_shipped
    FROM mart_turnover
    GROUP BY month, month_of_year
)
SELECT
    month,
    month_of_year,
    qty_shipped,
    avg(qty_shipped) OVER ()                       AS avg_month_qty,
    qty_shipped / avg(qty_shipped) OVER ()         AS season_index,
    avg(qty_shipped) OVER (PARTITION BY month_of_year) AS avg_same_month
FROM monthly
ORDER BY month
SETTINGS use_query_cache = 0;
```

Ожидаемый сигнал: `season_index` декабря выше июня примерно в отношении долей 0.70/0.30, с поправкой на сглаживание квоты остатком и на когорту `product_id % 10 = 0`.

**05. Средний размер операции** — `05_avg_operation.sql`. Здесь `avg` уместен: вопрос про строку движения, не про среднюю цену витрины. Источник — дедуплицированный факт, не витрина.

```sql
SELECT
    movement_type_code,
    toStartOfMonth(movement_date)              AS month,
    count()                                    AS operations,
    avg(quantity_received + quantity_shipped)  AS avg_qty,
    avg(amount)                                AS avg_amount
FROM ( /*{{deduped}}*/ )
GROUP BY movement_type_code, month
ORDER BY month, movement_type_code
SETTINGS use_query_cache = 0;
```

**06. Изменение закупочной цены** — `06_price_change.sql`. Окно `lagInFrame` по товару. Для читаемой защиты наружный фильтр `product_nk <= 10`.

```sql
WITH monthly_price AS (
    SELECT
        product_nk,
        toStartOfMonth(movement_date) AS month,
        sum(amount)                    AS amount_received,
        sum(quantity_received)         AS qty_received
    FROM ( /*{{deduped}}*/ )
    WHERE movement_type_code = 'RECEIPT'
    GROUP BY product_nk, month
)
SELECT
    product_nk,
    month,
    amount_received / qty_received AS avg_purchase_price,
    -- lagInFrame respects the frame; the default value is the type default, not NULL.
    lagInFrame(
        CAST(amount_received / qty_received AS Nullable(Decimal(18, 4))),
        1,
        CAST(NULL AS Nullable(Decimal(18, 4)))
    ) OVER (
        PARTITION BY product_nk ORDER BY month
    ) AS prev_price
FROM monthly_price
WHERE qty_received > 0
  AND product_nk <= 10
ORDER BY product_nk, month
SETTINGS use_query_cache = 0;
```

Сигнал даёт множитель `1 + 0.08 * years`, около восьми процентов в год, плюс мелкая внутригодовая волна `0.02`. Пять исторических строк, которым инкремент прибавил `1.00` к цене, сдвигают свой месяц на `5 * quantity` денег; запрос 06 по `product_nk <= 10` это видит, если коррекция попала в эти товары (берутся наименьшие id, значит попадает).

**07. Поставщики** — `07_suppliers.sql`. Отгрузки в расчёт не входят: поставщика у них нет. Окно — доля поставщика в штуках.

```sql
WITH by_supplier AS (
    SELECT
        supplier_nk,
        sum(quantity_received) AS qty_received,
        sum(amount)            AS amount_received,
        count()                AS receipt_ops
    FROM ( /*{{deduped}}*/ )
    WHERE movement_type_code = 'RECEIPT'
      AND supplier_nk <> 0
    GROUP BY supplier_nk
)
SELECT
    supplier_nk,
    qty_received,
    amount_received,
    amount_received / qty_received              AS avg_purchase_price,
    receipt_ops,
    qty_received / sum(qty_received) OVER ()    AS qty_share
FROM by_supplier
ORDER BY qty_received DESC
SETTINGS use_query_cache = 0;
```

**08. Текущие остатки** — `08_current_balance.sql`.

```sql
SELECT
    warehouse_nk,
    product_nk,
    argMax(sku, movement_date)         AS sku,
    argMax(closing_qty, movement_date) AS closing_qty,
    max(movement_date)                 AS as_of_date
FROM mart_stock_balance
GROUP BY warehouse_nk, product_nk
ORDER BY closing_qty ASC, warehouse_nk, product_nk
SETTINGS use_query_cache = 0;
```

**09. История остатка и изменение к прошлому месяцу** — `09_balance_history.sql`. Окно по паре склад–товар.

```sql
WITH month_end AS (
    SELECT
        warehouse_nk,
        product_nk,
        toStartOfMonth(movement_date)         AS month,
        argMax(closing_qty, movement_date)    AS month_end_qty
    FROM mart_stock_balance
    GROUP BY warehouse_nk, product_nk, month
)
SELECT
    warehouse_nk,
    product_nk,
    month,
    month_end_qty,
    -- lagInFrame default is 0 for Int64; pass a typed NULL so the first month is not a fake jump.
    month_end_qty - lagInFrame(
        CAST(month_end_qty AS Nullable(Int64)),
        1,
        CAST(NULL AS Nullable(Int64))
    ) OVER (
        PARTITION BY warehouse_nk, product_nk ORDER BY month
    ) AS balance_change
FROM month_end
WHERE warehouse_nk = 1
ORDER BY product_nk, month
SETTINGS use_query_cache = 0;
```

**10. Потенциальный дефицит** — `10_deficit.sql`. Покрытие меньше 14 дней или нулевой остаток на последнем дне пары. Средний дневной расход — окно 28 календарных дней по плотному ряду витрины, включая нулевые отгрузки.

```sql
WITH daily AS (
    SELECT
        warehouse_nk,
        product_nk,
        movement_date,
        closing_qty,
        avg(qty_shipped) OVER (
            PARTITION BY warehouse_nk, product_nk
            ORDER BY movement_date
            ROWS BETWEEN 27 PRECEDING AND CURRENT ROW
        ) AS avg_daily_ship_28
    FROM mart_stock_balance
),
latest AS (
    SELECT warehouse_nk, product_nk, max(movement_date) AS movement_date
    FROM mart_stock_balance
    GROUP BY warehouse_nk, product_nk
)
SELECT
    d.warehouse_nk,
    d.product_nk,
    d.movement_date,
    d.closing_qty,
    d.avg_daily_ship_28,
    if(d.avg_daily_ship_28 = 0, NULL, d.closing_qty / d.avg_daily_ship_28) AS coverage_days
FROM daily AS d
INNER JOIN latest AS l
    ON d.warehouse_nk = l.warehouse_nk
   AND d.product_nk = l.product_nk
   AND d.movement_date = l.movement_date
WHERE d.closing_qty = 0
   OR (d.avg_daily_ship_28 > 0 AND d.closing_qty < d.avg_daily_ship_28 * 14)
ORDER BY coverage_days ASC
LIMIT 50
SETTINGS use_query_cache = 0;
```

**11. Два соседних периода** — `11_period_compare.sql`. Последние 30 дней ряда против предыдущих 30. Граница берётся из данных (`max(movement_date)`), не из `today()`.

```sql
WITH bounds AS (
    SELECT max(movement_date) AS as_of FROM mart_turnover
)
SELECT
    product_nk,
    sumIf(amount, movement_date > as_of - 30 AND movement_date <= as_of)      AS amount_last_30,
    sumIf(amount, movement_date > as_of - 60 AND movement_date <= as_of - 30) AS amount_prev_30,
    sumIf(qty_shipped, movement_date > as_of - 30 AND movement_date <= as_of) AS ship_last_30,
    sumIf(qty_shipped, movement_date > as_of - 60 AND movement_date <= as_of - 30) AS ship_prev_30
FROM mart_turnover, bounds
GROUP BY product_nk
ORDER BY (amount_last_30 - amount_prev_30) DESC
LIMIT 20
SETTINGS use_query_cache = 0;
```

**12. Накопленный остаток из факта** — `12_running_balance.sql`. Окно. На дни без движений ряд не плотный, поэтому с витриной он обязан совпасть в дни, когда движение было, и не обязан иметь строку в пустой день. Склад `warehouse_nk = 1` — демонстрационный срез, не ограничение модели.

```sql
SELECT
    product_nk,
    movement_date,
    qty_signed,
    sum(qty_signed) OVER (
        PARTITION BY product_nk
        ORDER BY movement_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS closing_qty
FROM (
    SELECT
        product_nk,
        movement_date,
        sum(quantity_signed) AS qty_signed
    FROM ( /*{{deduped}}*/ )
    WHERE warehouse_nk = 1
    GROUP BY product_nk, movement_date
)
ORDER BY product_nk, movement_date
SETTINGS use_query_cache = 0;
```

Отдельный файл `13_product_versions.sql` нужен защите SCD2, сверх десятки предметных вопросов. Он не заменяет запрос 06. Фильтр по числу версий стоит в подзапросе: после `GROUP BY product_nk, version` агрегат `uniqExact(version)` уже равен 1 и ничего не отсекает.

```sql
SELECT
    product_nk,
    version,
    argMax(product_name, row_version)   AS product_name,
    argMax(list_price, row_version)     AS list_price,
    argMax(effective_from, row_version) AS effective_from,
    argMax(effective_to, row_version)   AS effective_to,
    argMax(is_current, row_version)     AS is_current
FROM dim_product
WHERE product_nk IN (
    SELECT product_nk
    FROM dim_product
    GROUP BY product_nk
    HAVING uniqExact(version) > 1
)
GROUP BY product_nk, version
ORDER BY product_nk, version
SETTINGS use_query_cache = 0;
```

После `generate-incremental` и ETL у пятнадцати младших товаров две версии. Факты, произошедшие до `effective_from` второй версии, хранят суррогат первой. Это проговаривается на защите отдельно от запроса цены: цена на факте — цена документа, `list_price` — атрибут измерения.

### Сверка

`ReconciliationChecker`, команда `reconcile`. Закрытый интервал по умолчанию — `[2024-01-01, 2030-01-01)` в UTC, тот же, что у `deduped` и бенчмарка. Инкремент `2026-01-01` входит в суммы. Допуск: количества — точное равенство `long`, деньги — точное равенство `BigDecimal` шкалы 2. Эпсилон запрещён.

Три суммы поступления и три суммы отгрузки за интервал:

1. OLTP: `sum(quantity)` по `warehouse.stock_movement`, тип соответственно, `event_ts` в интервале. Исключаются только id, которые есть в `etl.quarantine` для `source_table = 'warehouse.stock_movement'` и которых нет в `etl.loaded_movement`. Отказ `IMMUTABLE_GRAIN` по уже загруженной строке не означает «этого id никогда не было»: факт и витрина хранят прежние количество и цену. Выкинуть id только из OLTP — гарантированный разъезд сумм.
2. Факт: `sum(quantity_received)` и `sum(quantity_shipped)` по подзапросу `argMax`, без исключения загруженных id.
3. Витрина: `sum(qty_received)` и `sum(qty_shipped)` по `mart_turnover` за те же даты.

Фикстура `IMMUTABLE_GRAIN` меняет только `warehouse_id` и `modified_at`. Количество и `unit_price` в OLTP остаются те, что уже на факте. Если правка меняет ещё и количество или цену, сверка по текущим колонкам OLTP бессмысленна, пока строку не откатили. Такие правки тестом не делаются. После отказа тест проверяет, что на факте через `argMax` лежат прежние количество и цена и что этот id входит в обе стороны суммы.

Деньги: `sum(quantity * unit_price)` в OLTP по тем же чистым строкам, `sum(amount)` факта, `sum(amount)` витрины. Считать деньги в SQL PostgreSQL как `numeric`, не в `double` Java.

Остаток: `warehouse.stock_balance.on_hand` против `argMax(closing_qty, movement_date)` витрины по паре `(warehouse_id, product_id)`. Пары, у которых нет ни одного принятого движения, в витрине отсутствуют и в OLTP имеют нулевой остаток только если генератор их не создавал; сравниваются пары, присутствующие в OLTP. Грязный генератор в остаток ничего не пишет. Единственное исключение — фикстура починки в сценарии 5: принятое поступление `+1` проведено и в факт, и в `on_hand`. Сверка обязана увидеть эту единицу с обеих сторон. Если починить строку в факте и забыть остаток, равенство падает, и это не повод ослаблять его.

Расхождение — исключение с текстом, какая сторона и какая мера разъехались. Код выхода 2.

### Производительность

Три пары, функционально одни и те же задачи. Сторона ClickHouse читает дедуплицированный факт, **не витрину**: иначе сравнивалась бы заранее посчитанная агрегация с сырым OLTP. Витрина в бенчмарк не подмешивается.

| Пара | Вопрос | PostgreSQL | ClickHouse |
| --- | --- | --- | --- |
| `top_products` | Топ-20 товаров по штукам за `[2024-01-01, 2030-01-01)` | `stock_movement` ⋈ `product`, `GROUP BY`, `LIMIT 20` | тот же расчёт по deduped fact |
| `monthly_dynamics` | Суммы поступлений и отгрузок по месяцам, тот же интервал | `date_trunc('month', event_ts)` | `toStartOfMonth(movement_date)` |
| `running_balance` | Накопленный знаковый остаток склада 1 по дням с движением | оконный `sum` | запрос 12 |

Каждый бенч-файл возвращает одну строку `count(*), sum(метрика)`. Иначе клиент мерит печать сотен тысяч строк, а не запрос. Аналитические файлы 01–13 остаются человекочитаемыми; бенч — обёртка той же логики в `src/main/resources/bench/postgres/` и `bench/clickhouse/`.

Протокол `BenchRunner`:

- сессия ClickHouse: `SET use_query_cache = 0`; в каждом файле ещё и `SETTINGS use_query_cache = 0`. Кэш запросов по документации включается только явно, но бенч не должен зависеть от профиля пользователя на сервере;
- один прогрев, затем пять измеряемых прогонов; в зачёт идёт время от передачи SQL до чтения единственной строки результата (`System.nanoTime`);
- в отчёт пишутся min, median (третий из пяти отсортированных), max, миллисекунды, имя пары, движок, профиль, число движений;
- вывод — таблица в stdout и дозапись `target/bench/results.csv` (каталог `target` не коммитится);
- страничный кэш ОС не сбрасывается: на ноутбуке студента это требует прав и подменяет вопрос. Прогрев как раз выравнивает кэш. В отчёте одной фразой сказать, что мерится тёплое чтение.

Честные индексы PostgreSQL перечислены в физической модели. Специально не создаются: выражение на `date_trunc('month', event_ts)`, покрывающий индекс с `quantity` внутри, частичный индекс по типу движения, отдельная сводная таблица, материализованное представление, звезда. Индекс `(warehouse_id, product_id, event_ts)` остаётся: это операционный доступ «история ячейки», и он законно помогает паре `running_balance`. Прятать его ради красивого отношения времён нельзя.

Объёмы: профиль `default` (500 000) обязателен, профиль `large` (2 000 000) — если машина тянет Compose. В отчёте подпись «ноутбук студента», сравниваются отношения, не абсолютные SLO. Ориентир здравого смысла, не критерий приёмки: группировка ClickHouse по нескольким миллионам строк на ноутбуке — от долей секунды до нескольких секунд. Десятки секунд значат, что запрос сканирует факт через `FINAL` без фильтра по дате или что партиции не отрезаются. PostgreSQL на той же группировке часто укладывается в секунды–десятки секунд; сам по себе более медленный PostgreSQL не является дефектом модели.

### Тесты

Юнит-тесты без контейнеров: `SurrogateKeyFactory` (стабильность, `sk != 0`, отрицательный ключ при старшем бите SHA-256), `MovementDataQualityChecker` на наборах строк в памяти, включая две конфликтующие строки одного `source_id` и проигрыш отрицательного остатка, формулы квот `680 * 685 + 50 * 684 = 500000` и `620 * 7 + 110 * 6 = 5000`.

Интеграция: один класс `MandatoryScenarioTest`, `@SpringBootTest`, статические контейнеры PostgreSQL 16 и ClickHouse 25.8, `@DynamicPropertySource` подставляет оба JDBC URL. `@TestMethodOrder` фиксирует порядок. Восемь сценариев — одна жизнь данных, а не восемь изолированных пустых баз: так устроена и защита. Сон запрещён. Опрос с таймаутом не нужен, пока загрузчик не включает `async_insert` и не ждёт merge. Контекст поднимается с пустыми аргументами: `WarehouseCommandRunner` сразу выходит, сценарии вызывают бины. `FailureInjection` объявлен только в `@TestConfiguration` этого класса.

| # | Что делает тест |
| --- | --- |
| 1 | `generate-initial` на урезанном профиле (см. ниже) и `etl`. Журнал `SUCCESS`, факт не пуст, карантин пуст. |
| 2 | Второй `etl`. `rows_read = 0`, watermark тот же, `count()` факта через `argMax` тот же. |
| 3 | `generate-incremental`, `etl`. Извлечены новые товары, новые движения и 5 старых с новым `modified_at`, не вся история. |
| 4 | Две версии у переименованных товаров; у пяти движений одна логическая строка факта и цена на 1.00 выше. Затем `UPDATE` меняет только `warehouse_id` и `modified_at` одного движения, не количество, не `unit_price` и не `stock_balance`. Следующий `etl` кладёт `IMMUTABLE_GRAIN`. `argMax` факта хранит прежние склад, количество и цену. Id есть в `loaded_movement` и входит в обе стороны суммы сверки. |
| 5 | `generate-dirty` снимает бизнес-максимум до вставок, затем `etl`. В карантине все 13 кодов, в факте их `source_id` нет. Строка 13 на профиле `default` имеет `event_ts = 2028-01-01`. Починка не делает `SELECT max(event_ts)`: строку `quantity = 0` превращают в поступление `+1` с `event_ts = 2028-01-02` (на коротком профиле — день после строки 13, посчитанный тем же снимком, а не литералом 2028 года), `modified_at` новее watermark, `on_hand` этой пары `+1`. Следующий `etl` не находит `source_id` в карантине и находит его в факте и в обеих суммах потока. Проигрыш только дописывает `+1` и не переводит уже загруженные отгрузки в `IMPOSSIBLE_OPERATION`. |
| 6 | Сначала `appendMovementsOnly(30)` со дня после починки (бизнес-максимум, не `max(event_ts)` всего журнала; на `default` это `2028-01-03`). Первая попытка `etl` имеет `rows_read > 0`, доходит до `load-facts`, бин роняет её после вставки блоков. `completeEmpty` не вызывается. Журнал `FAILED`, watermark старый. Вторая попытка, уже без броска, `SUCCESS`, `attempt_no = 2`. |
| 7 | Ещё один `etl` без новых данных: `rows_read = 0`. Число логических фактов и суммы витрины равны снимку после попытки 2. |
| 8 | `reconcile` на `[2024-01-01, 2030-01-01)`. Равенство точное, включая инкремент и срез сценария 6. Id из сценария 4 не вычтен из OLTP. Поступление `+1` из починки сценария 5 есть и в `stock_balance.on_hand`, и в последнем `closing_qty` витрины. |

Урезанный профиль тестов задаётся свойствами, не отдельной веткой кода: `history-days=30`, `movement-target=4000`, те же формулы. Иначе Testcontainers на 500 000 слишком долгий для обычного `./mvnw test`. Короткий профиль целиком лежит внутри `[2024-01-01, 2030-01-01)`, поэтому сверка на этом окне видит и его инкремент. Это не повод сужать окно до `2026-01-01`: на профиле `default` так пропал бы январь 2026. Полный профиль гоняется вручную командами, не в этом классе. Отдельный тест `FullProfileSmoke` в сборку по умолчанию не входит (`@Tag("manual")`).

Проверка отсутствия дублей — `SELECT count() FROM (subquery argMax GROUP BY source_movement_id)` против `SELECT count() FROM fact_stock_movement` не требуется быть равной до merge. Равенство требуется у двух последовательных аналитических сумм и у сверки. `SELECT count() FROM fact FINAL` может использоваться как дополнительный assert, но не как единственный: горячий путь — `argMax`.

### Docker Compose

Файл `docker-compose.yml` в корне. Сервиса приложения нет.

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: warehouse
      POSTGRES_USER: ${WAREHOUSE_PG_USER:?}
      POSTGRES_PASSWORD: ${WAREHOUSE_PG_PASSWORD:?}
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $$POSTGRES_USER -d warehouse"]
      interval: 5s
      timeout: 3s
      retries: 20
  clickhouse:
    image: clickhouse/clickhouse-server:25.8
    environment:
      CLICKHOUSE_DB: warehouse_dwh
      CLICKHOUSE_USER: ${WAREHOUSE_CH_USER:?}
      CLICKHOUSE_PASSWORD: ${WAREHOUSE_CH_PASSWORD:?}
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: "1"
    ports:
      - "8123:8123"
      - "9000:9000"
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    volumes:
      - chdata:/var/lib/clickhouse
      - ./docker/clickhouse/memory.xml:/etc/clickhouse-server/config.d/memory.xml:ro
    healthcheck:
      test: ["CMD", "clickhouse-client", "--query", "SELECT 1"]
      interval: 5s
      timeout: 3s
      retries: 30
volumes:
  pgdata:
  chdata:
```

`docker/clickhouse/memory.xml` ограничивает сервер половиной RAM контейнера (`max_server_memory_usage_to_ram_ratio` = `0.5`), чтобы профиль на 2 миллиона не отъел ноутбук вместе с PostgreSQL. Образ официальный, переменные `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DB` — контракт этого образа. JDBC ходит на 8123 (HTTP). Порт 9000 публикуется для `clickhouse-client` на хосте и бенчмарку не обязателен.

Приложение: `./mvnw spring-boot:run -Dspring-boot.run.arguments=etl`. Wrapper добавляется в первом PR (`mvn wrapper:wrapper`), в git попадает `mvnw`, `mvnw.cmd`, `.mvn/wrapper`, не каталог `target`.

### Сценарий защиты

Порядок, который студент проговаривает и который совпадает с тестом:

1. `docker compose up -d`, дождаться health.
2. `generate-initial` на `default` или на `large`, если хватает памяти.
3. `etl` — первая загрузка, watermark был пуст.
4. `etl` ещё раз — в логе `rows_read=0`.
5. `generate-incremental`, затем `etl` — в staging нет сотен тысяч старых движений; в `dim_product` две версии у переименованных; у пяти фактов новая цена и одна логическая строка.
6. `generate-dirty` сначала запоминает бизнес-максимум (`2027-12-31` на профиле `default`), потом вставляет пачку. `etl` показывает в карантине все коды, включая `IMPOSSIBLE_OPERATION` у строки 13 с `event_ts = 2028-01-01`, а не `INVALID_DATE` и не `2099-01-02`. Факт этих id не содержит. Починка строки `quantity = 0` — поступление `+1` на `2028-01-02` и `on_hand := on_hand + 1`. Дата берётся как день после строки 13, не как `max(event_ts)` всего журнала: тот максимум уже `2099-01-01`. Иначе сверка остатка в шаге 8 разъедется на единицу, а сама починка получит `INVALID_DATE`. Снятие карантина делает `clearQuarantine`.
7. Сбой только на непустом extract. Повторный `etl` сразу после шага 6 попадёт в `completeEmpty`. Сначала вторая порция. Её штамп — `2028-01-03`, следующий день после починки, не `2028-01-01` и не день после `2099-01-01`. Полный второй `generate-incremental` занимает `2028-01-03` .. `2029-12-30`. В тесте вместо него `appendMovementsOnly(30)` с тем же правилом даты. Затем `etl` обрывается остановкой ClickHouse после начала вставки факта либо хуком после `load-facts`. Журнал `FAILED`, watermark не сдвинут, `rows_read > 0`. После подъёма контейнера повторный `etl` даёт `SUCCESS` и `attempt_no = 2`. `--full` для этого показа не использовать.
8. `analytics`, затем `reconcile`. Запросы к факту и сверка идут до `2030-01-01` и показывают инкремент, а не только историю до конца 2025.
9. `bench` и таблица min/median/max.

Хук `FailureInjection` в боевом `application.yaml` отсутствует. На защите честнее оборвать процесс или сеть, чем оставлять включённый рубильник.

## API / Interface Changes

Публичного HTTP нет. Наружный интерфейс — команды CLI и SQL-файлы. Внутренние контракты, которые реализация не должна размазывать по `main`:

```java
public interface FailureInjection {
    void after(String step);
}

public final class EtlOrchestrator {
    public BatchResult run(EtlRequest request) { /* шаги 1..11 */ }
}

public record EtlRequest(boolean full) {}

public record BatchResult(
        long batchId,
        int attemptNo,
        String status,
        long rowsRead,
        long rowsLoaded,
        long rowsRejected) {}
```

`EtlRequest.full` соответствует флагу `--full`. Выбор initial против incremental по отсутствию watermark делает оркестратор, а не вызывающий.

Загрузчики принимают уже проверенные записи и не ходят в карантин сами. Чекер возвращает два списка: принятые и отклонённые. Оркестратор пишет карантин до вставок в ClickHouse, чтобы обрыв после карантина не терял объяснение, а повторный upsert не плодил строки.

## Data Model Changes

Новая база, миграция из существующей схемы не нужна. Порядок Flyway: `V001__schemas.sql`, `V002__oltp.sql`, `V003__staging_etl.sql`. ClickHouse — отдельные файлы, их применяет `ClickHouseMigrator`, учитывая имя файла в `etl.ch_schema_history (script_name PRIMARY KEY, applied_at)`. Повторный старт файлы не исполняет. Скрипты всё равно пишутся с `IF NOT EXISTS`.

### Почему на движении нет FK и CHECK

Документы (`receipt`, `receipt_line`, `shipment`, `shipment_line`) защищены первичными ключами, внешними ключами и `CHECK (quantity > 0)`, `CHECK (price >= 0)`. Журнал `stock_movement` — нет. Иначе сценарий 5 нельзя загрузить в источник: PostgreSQL отвергнет висящий `product_id` и отрицательное количество раньше ETL. Чистота журнала на корректных данных обеспечивается генератором и `StockInvariantChecker`, а не тем, что плохое «не влезает». Грязный генератор пишет только журнал, документы он не портит. Частичный уникальный индекс по `receipt_line_id` и `shipment_line_id` не даёт двум строкам журнала сослаться на одну и ту же реальную строку документа. Грязные строки его не нарушают: у каждой свой отрицательный идентификатор (`-1`, `-2`, …), а identity документов начинается с 1, поэтому пересечения с живыми строками нет. `NULL` в этих колонках используется только если конкретная грязная строка обязана провалить проверку «нет ссылки на документ». В пачке из 13 строк такой нет: правило `MISSING_REQUIRED` показано пустым `product_id`, а ссылка на документ заполнена отрицательным id и считается присутствующей. «Ссылки нет» для чекера означает: у `RECEIPT` пуст `receipt_id` или `receipt_line_id`, у `SHIPMENT` пуст `shipment_id` или `shipment_line_id`. Внешнего ключа на эти колонки нет, поэтому отрицательное значение сохраняется.

Поле поставщика: `NULL` у отгрузки законен. У поступления `NULL` ловит DQ, не `CHECK`.

### OLTP `warehouse`

```sql
CREATE TABLE warehouse.category (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        VARCHAR(200) NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ  NOT NULL,
    modified_at TIMESTAMPTZ  NOT NULL
);

CREATE TABLE warehouse.product (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    category_id BIGINT       NOT NULL REFERENCES warehouse.category (id),
    sku         VARCHAR(64)  NOT NULL UNIQUE,
    name        VARCHAR(300) NOT NULL,
    unit        VARCHAR(16)  NOT NULL,
    list_price  NUMERIC(12, 2) NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL,
    modified_at TIMESTAMPTZ  NOT NULL
);

CREATE TABLE warehouse.supplier (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code        VARCHAR(32)  NOT NULL UNIQUE,
    name        VARCHAR(300) NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL,
    modified_at TIMESTAMPTZ  NOT NULL
);

CREATE TABLE warehouse.warehouse (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code        VARCHAR(32)  NOT NULL UNIQUE,
    name        VARCHAR(200) NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL,
    modified_at TIMESTAMPTZ  NOT NULL
);

CREATE TABLE warehouse.receipt (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    supplier_id      BIGINT      NOT NULL REFERENCES warehouse.supplier (id),
    warehouse_id     BIGINT      NOT NULL REFERENCES warehouse.warehouse (id),
    document_number  VARCHAR(64) NOT NULL UNIQUE,
    received_at      TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL,
    modified_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE warehouse.receipt_line (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    receipt_id     BIGINT NOT NULL REFERENCES warehouse.receipt (id),
    line_no        INTEGER NOT NULL,
    product_id     BIGINT NOT NULL REFERENCES warehouse.product (id),
    quantity       INTEGER NOT NULL CHECK (quantity > 0),
    purchase_price NUMERIC(12, 2) NOT NULL CHECK (purchase_price >= 0),
    created_at     TIMESTAMPTZ NOT NULL,
    modified_at    TIMESTAMPTZ NOT NULL,
    UNIQUE (receipt_id, line_no)
);

CREATE TABLE warehouse.shipment (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    warehouse_id     BIGINT      NOT NULL REFERENCES warehouse.warehouse (id),
    document_number  VARCHAR(64) NOT NULL UNIQUE,
    shipped_at       TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL,
    modified_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE warehouse.shipment_line (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    shipment_id  BIGINT NOT NULL REFERENCES warehouse.shipment (id),
    line_no      INTEGER NOT NULL,
    product_id   BIGINT NOT NULL REFERENCES warehouse.product (id),
    quantity     INTEGER NOT NULL CHECK (quantity > 0),
    issue_price  NUMERIC(12, 2) NOT NULL CHECK (issue_price >= 0),
    created_at   TIMESTAMPTZ NOT NULL,
    modified_at   TIMESTAMPTZ NOT NULL,
    UNIQUE (shipment_id, line_no)
);

CREATE TABLE warehouse.stock_movement (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    movement_type    VARCHAR(16),
    product_id       BIGINT,
    warehouse_id     BIGINT,
    supplier_id      BIGINT,
    quantity         INTEGER,
    unit_price       NUMERIC(12, 2),
    event_ts         TIMESTAMPTZ,
    receipt_id       BIGINT,
    receipt_line_id  BIGINT,
    shipment_id      BIGINT,
    shipment_line_id BIGINT,
    created_at       TIMESTAMPTZ NOT NULL,
    modified_at      TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX stock_movement_receipt_line_uk
    ON warehouse.stock_movement (receipt_line_id)
    WHERE receipt_line_id IS NOT NULL;

CREATE UNIQUE INDEX stock_movement_shipment_line_uk
    ON warehouse.stock_movement (shipment_line_id)
    WHERE shipment_line_id IS NOT NULL;

CREATE TABLE warehouse.stock_balance (
    warehouse_id BIGINT NOT NULL REFERENCES warehouse.warehouse (id),
    product_id   BIGINT NOT NULL REFERENCES warehouse.product (id),
    on_hand      INTEGER NOT NULL CHECK (on_hand >= 0),
    updated_at   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (warehouse_id, product_id)
);
```

`stock_balance` ETL не читает, watermark на нём нет. `CHECK (on_hand >= 0)` остаётся: чистый генератор обязан его выдерживать, грязный генератор остаток не меняет.

Индексы, которые создаются (это же список «что у честного OLTP есть» для бенчмарка):

- первичные и уникальные ключи выше;
- внешние ключи документов и товара: `product(category_id)`, `receipt(supplier_id)`, `receipt(warehouse_id)`, `receipt_line(receipt_id)`, `receipt_line(product_id)`, `shipment(warehouse_id)`, `shipment_line(shipment_id)`, `shipment_line(product_id)`;
- инкремент: `(modified_at, id)` на `category`, `product`, `supplier`, `warehouse`, `stock_movement`;
- операционные: `receipt(received_at)`, `shipment(shipped_at)`, `stock_movement(event_ts)`, `stock_movement(warehouse_id, product_id, event_ts)`, `stock_movement(product_id)`, `stock_movement(warehouse_id)`, `stock_movement(supplier_id)`.

Не создаются индексы из раздела производительности (выражение по месяцу, покрывающие аналитические, частичные по типу).

Зоны хранения не вводятся. Место движения — склад. Этого хватает всем запросам.

### Staging

На каждую из пяти извлекаемых таблиц — своя staging-таблица с бизнес-колонками источника (для движения все аналитические поля nullable, как в OLTP) плюс технический хвост:

```sql
CREATE TABLE staging.stock_movement (
    batch_id            BIGINT      NOT NULL,
    source_id           BIGINT      NOT NULL,
    extracted_at        TIMESTAMPTZ NOT NULL,
    source_modified_at  TIMESTAMPTZ NOT NULL,
    movement_type       VARCHAR(16),
    product_id          BIGINT,
    warehouse_id        BIGINT,
    supplier_id         BIGINT,
    quantity            INTEGER,
    unit_price          NUMERIC(12, 2),
    event_ts            TIMESTAMPTZ,
    receipt_id          BIGINT,
    receipt_line_id     BIGINT,
    shipment_id         BIGINT,
    shipment_line_id    BIGINT,
    PRIMARY KEY (batch_id, source_id)
);
```

`staging.category`, `staging.product`, `staging.supplier`, `staging.warehouse` устроены так же: ключ `(batch_id, source_id)`, колонки `extracted_at`, `source_modified_at`, далее поля источника, нужные SCD (у товара — `category_id`, `sku`, `name`, `unit`, `list_price`, `created_at`).

Назначение staging — отделить чтение источника от проверки и от записи в ClickHouse, чтобы повтор и разбор на защите смотрели уже снятый батч, а не живой OLTP. Это не сырой слой хранилища и не история изменений.

Хранение: строки успешных батчей остаются, пока батч входит в последние 3 успеха (`etl.staging-retention-batches`). Более старые удаляет сам ETL в `commitSuccess`. Провальный батч удаляется сразу в обработчике сбоя и при `recoverAbandonedBatches`. Архива в объектное хранилище нет: объём трёх батчей на учебном профиле меньше источника, отдельный архив нечего защищать.

### Журнал, watermark, карантин, реестр

```sql
CREATE TABLE etl.etl_batch (
    batch_id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mode                  VARCHAR(16) NOT NULL,          -- FULL | INCREMENTAL
    attempt_no            INTEGER     NOT NULL,
    retried_from_batch_id BIGINT      REFERENCES etl.etl_batch (batch_id),
    started_at            TIMESTAMPTZ NOT NULL,
    finished_at           TIMESTAMPTZ,
    status                VARCHAR(16) NOT NULL,          -- RUNNING | SUCCESS | FAILED
    rows_read             BIGINT      NOT NULL DEFAULT 0,
    rows_loaded           BIGINT      NOT NULL DEFAULT 0,
    rows_rejected         BIGINT      NOT NULL DEFAULT 0,
    error_message         TEXT,
    watermark_advanced    BOOLEAN     NOT NULL DEFAULT FALSE
);

CREATE TABLE etl.watermark (
    source_table         TEXT        PRIMARY KEY,       -- 'warehouse.product' и т.д.
    last_modified_at     TIMESTAMPTZ NOT NULL,
    last_source_id       BIGINT      NOT NULL,
    updated_at           TIMESTAMPTZ NOT NULL,
    updated_by_batch_id  BIGINT      NOT NULL REFERENCES etl.etl_batch (batch_id)
);

CREATE TABLE etl.quarantine (
    quarantine_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_table       TEXT        NOT NULL,
    source_id          BIGINT      NOT NULL,
    reason_code        TEXT        NOT NULL,
    reason_detail      TEXT        NOT NULL,
    batch_id           BIGINT      NOT NULL REFERENCES etl.etl_batch (batch_id),
    attempt_no         INTEGER     NOT NULL,
    rejected_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    movement_type      TEXT,
    product_id         BIGINT,
    warehouse_id       BIGINT,
    supplier_id        BIGINT,
    quantity           INTEGER,
    unit_price         NUMERIC(12, 2),
    event_ts           TIMESTAMPTZ,
    document_id        BIGINT,
    document_line_id   BIGINT,
    source_modified_at TIMESTAMPTZ,
    UNIQUE (source_table, source_id, reason_code)
);

CREATE TABLE etl.loaded_movement (
    source_movement_id BIGINT PRIMARY KEY,
    warehouse_nk       BIGINT      NOT NULL,
    product_nk         BIGINT      NOT NULL,
    movement_date      DATE        NOT NULL,
    row_version        TIMESTAMPTZ NOT NULL,
    batch_id           BIGINT      NOT NULL REFERENCES etl.etl_batch (batch_id)
);

CREATE TABLE etl.ch_schema_history (
    script_name TEXT PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL
);
```

`document_id` / `document_line_id` в карантине заполняются из пары поступление-или-отгрузка, которая у строки была, чтобы на защите не соединять четыре колонки. Это снимок для объяснения, не источник для повторной загрузки. JSON не используется.

Карантин живёт до конца курса или до `etl --full`. Журнал не удаляется даже при `--full`.

### ClickHouse

База `warehouse_dwh`. Мигратор подключается `adminJdbcUrl` к `default`, выполняет `CREATE DATABASE IF NOT EXISTS warehouse_dwh`, дальше работает только JDBC URL этой базы и сверяет `currentDatabase()`.

```sql
CREATE TABLE IF NOT EXISTS dim_date (
    date_key    UInt32,
    date_value  Date,
    year        UInt16,
    quarter     UInt8,
    month       UInt8,
    month_name  LowCardinality(String),
    day         UInt8,
    day_of_week UInt8,
    iso_week    UInt8,
    is_weekend  UInt8
) ENGINE = MergeTree
ORDER BY date_key;

CREATE TABLE IF NOT EXISTS dim_movement_type (
    movement_type_sk   UInt8,
    movement_type_code LowCardinality(String),
    movement_type_name LowCardinality(String)
) ENGINE = MergeTree
ORDER BY movement_type_sk;

CREATE TABLE IF NOT EXISTS dim_supplier (
    supplier_sk   Int64,
    supplier_nk   Int64,
    supplier_code LowCardinality(String),
    supplier_name String,
    row_version   DateTime64(6, 'UTC')
) ENGINE = ReplacingMergeTree(row_version)
ORDER BY supplier_nk;

CREATE TABLE IF NOT EXISTS dim_warehouse (
    warehouse_sk   Int64,
    warehouse_nk   Int64,
    warehouse_code LowCardinality(String),
    warehouse_name String,
    row_version    DateTime64(6, 'UTC')
) ENGINE = ReplacingMergeTree(row_version)
ORDER BY warehouse_nk;

CREATE TABLE IF NOT EXISTS dim_product (
    product_sk     Int64,
    product_nk     Int64,
    sku            String,
    product_name   String,
    unit           LowCardinality(String),
    category_nk    Int64,
    category_name  LowCardinality(String),
    list_price     Decimal(12, 2),
    version        UInt32,
    effective_from DateTime64(6, 'UTC'),
    effective_to   DateTime64(6, 'UTC'),
    is_current     UInt8,
    row_version    DateTime64(6, 'UTC')
) ENGINE = ReplacingMergeTree(row_version)
ORDER BY (product_nk, version);

CREATE TABLE IF NOT EXISTS fact_stock_movement (
    source_movement_id  Int64,
    movement_date       Date,
    movement_ts         DateTime64(3, 'UTC'),
    product_sk          Int64,
    product_nk          Int64,
    supplier_sk         Int64,
    supplier_nk         Int64,
    warehouse_sk        Int64,
    warehouse_nk        Int64,
    movement_type_sk    UInt8,
    movement_type_code  LowCardinality(String),
    quantity_received   UInt32,
    quantity_shipped    UInt32,
    quantity_signed     Int32,
    unit_price          Decimal(12, 2),
    amount              Decimal(18, 2),
    document_id         Int64,
    document_line_id    Int64,
    batch_id            Int64,
    row_version         DateTime64(6, 'UTC')
) ENGINE = ReplacingMergeTree(row_version)
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_nk, product_nk, movement_date, source_movement_id)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS mart_turnover (
    movement_date      Date,
    warehouse_nk       Int64,
    warehouse_code     LowCardinality(String),
    product_nk         Int64,
    sku                String,
    product_name       String,
    qty_received       UInt64,
    qty_shipped        UInt64,
    amount_received    Decimal(18, 2),
    amount_shipped     Decimal(18, 2),
    amount             Decimal(18, 2),
    operation_count    UInt64,
    price_numerator    Decimal(18, 2),
    price_denominator  UInt64
) ENGINE = MergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_nk, product_nk, movement_date);

CREATE TABLE IF NOT EXISTS mart_turnover_stage AS mart_turnover
ENGINE = MergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_nk, product_nk, movement_date);

CREATE TABLE IF NOT EXISTS mart_stock_balance (
    movement_date   Date,
    warehouse_nk    Int64,
    warehouse_code  LowCardinality(String),
    product_nk      Int64,
    sku             String,
    opening_qty     Int64,
    qty_received    UInt64,
    qty_shipped     UInt64,
    closing_qty     Int64
) ENGINE = MergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_nk, product_nk, movement_date);

CREATE TABLE IF NOT EXISTS mart_stock_balance_stage AS mart_stock_balance
ENGINE = MergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_nk, product_nk, movement_date);
```

`CREATE TABLE AS` в ClickHouse копирует столбцы, но движок и ключ задаются явно, как выше. Если патч не примет сочетание `AS` и своего `ENGINE`, мигратор создаёт stage тем же списком столбцов, скопированным буквально. Список столбцов stage и боевой таблицы обязан совпадать, иначе `REPLACE PARTITION` запрещён.

Начальные строки мигратора, не ETL:

- `dim_movement_type`: `(0, 'UNKNOWN', 'Unknown')`, `(1, 'RECEIPT', 'Поступление')`, `(2, 'SHIPMENT', 'Отгрузка')`.
- `dim_supplier`: `(0, 0, '', 'Неизвестный поставщик', toDateTime64('1970-01-01', 6, 'UTC'))`.
- `dim_warehouse` и `dim_product`: аналогичная нулевая строка. На факт нулевые товар и склад загрузчик не ставит.
- `dim_date`: по дню от `2023-12-01` до `2029-12-31`. `day_of_week` — ISO, понедельник = 1. `is_weekend` = 1 для субботы и воскресенья.

Посев идемпотентен без опоры на `ch_schema_history`. `dim_date` и `dim_movement_type` — обычный `MergeTree`: повторный запуск скрипта после вставки, но до записи истории, задвоил бы календарь. Вставлять календарь только если `SELECT count() FROM dim_date = 0`, типы движений — только отсутствующие `movement_type_sk` (`WHERE sk NOT IN (...)` или такая же проверка count). Unknown-строки измерений — `ReplacingMergeTree`, повтор с тем же `row_version` безвреден, но `--full` их всё равно вставляет сам, не через мигратор.

`LowCardinality` ставится там, где словарь крошечный относительно строк факта или витрины: тип движения (2), код склада (5), единица измерения, имя категории (10), код поставщика (20), имя месяца (12). Название товара и SKU остаются `String`: их больше, они попадают в SCD2, выигрыш словаря на измерении из сотен строк не стоит объяснения на защите. Деньги — `Decimal`, не `Float64`. Время — `Date` и `DateTime64`, не строки.

`ORDER BY` факта разобран под реальные запросы, а не «по первичному ключу OLTP»:

- сборка витрины и запросы по складу и товару идут префиксом `(warehouse_nk, product_nk, movement_date)` внутри месячной партиции;
- отбор периода делает `PARTITION BY toYYYYMM(movement_date)`, не ключ сортировки. Суточная партиция дала бы сотни кусков на два года, годовая — слишком толстый кусок для предиката «один месяц». Месяц совпадает с окном пересборки витрины;
- `source_movement_id` стоит последним, чтобы ключ сортировки был уникален для движка замены и при этом одинаковые товары лежали рядом. Вынести id в начало значило бы уничтожить локальность;
- отчёт по поставщику не имеет префикса `supplier_nk`. На 0,5–2 млн строк это скан отфильтрованных партиций, для ноутбука приемлемый. Отдельная проекция под поставщика в v1 не заводится: она не чинит корректность, а поведение проекции вместе с `ReplacingMergeTree` пришлось бы защищать отдельно;
- явный `PRIMARY KEY` короче `ORDER BY` не задаётся ни у факта, ни у витрины, ни у `*_stage`. Иначе легко решить, что схлопывание идёт по первичному ключу. Документация движка говорит обратное: уникальность — это `ORDER BY`. На 25.8 `REPLACE PARTITION` ещё и отвергает копию партиции, если явный `PRIMARY KEY` есть только у одной из двух таблиц. Это поправлено в 26.7, которого в пине нет. Обе стороны оставляют ключ неявным и равным `ORDER BY`.

Версия типа `DateTime64` официально допустима как аргумент `ReplacingMergeTree(ver)`.

Оценка места, грубо, чтобы выбрать память Docker, не чтобы обещать сжатие: факт профиля `large` — исходные 2 млн плюс два инкремента по 5000, сотни мегабайт несжатых. Витрина остатка на `large` — до `500 × 5 × 2191 = 5 477 500` строк, если ряд доходит до `2029-12-30`, а не только первые 730 дней (`1 825 000`). Оба объёма помещаются в контейнер с лимитом в несколько гигабайт, но расчёт памяти нельзя строить на короткой оценке.

## Alternatives Considered

**CDC / Debezium вместо watermark.** Журнал WAL даёт удаления и порядок коммитов, но тащит Kafka или слот репликации, которых в ограничениях проекта нет. На защите пришлось бы объяснять коннектор, а не пару `(modified_at, id)`. Генератор и так проставляет `modified_at`. Отвергнуто.

**Spring Batch вместо `EtlOrchestrator`.** У Batch есть рестарт шага и метатаблицы, но метамодель (`BATCH_JOB_EXECUTION`, контекст шага) прячет ровно тот журнал, который задание просит показать в `psql`. Идемпотентность витрин Batch сам не обеспечивает. Шагов мало, они линейные. Явный класс короче, чем конфигурация job. Отвергнуто.

**Staging в ClickHouse.** Ближе к приёмнику и быстрее на объёме, но карантин и статус батча тогда живут в СУБД без нормальных транзакций статуса. Защита DQ и журнала в `psql` — часть демонстрации. Хранилище перестало бы отличаться от сырой копии источника. Отвергнуто. В ClickHouse попадает только аналитическая модель.

**Материализованное представление на INSERT в факт.** Считало бы витрину «само». На повторной вставке до merge `ReplacingMergeTree` агрегат удваивается. Refreshable MV (`REFRESH EVERY`) считает заново и корректность может сохранить, но расписание не совпадает с границей батча и прячет момент, когда витрина обязана совпасть со сверкой. Отвергнуто. Замена партиции из оркестратора совпадает с commit успеха.

**SCD1 для товара.** Меньше кода. Сценарий 4 (новое имя и `list_price`) затёр бы прошлое, а запрос «какое имя было у старого факта» стал бы невозможен. Цена документа на факте спасает только денежный ряд, не название. SCD2 оставлен точечно на товаре. Поставщик и склад SCD1: их переименование инкремент не делает, история названия склада запросам не нужна.

**Python и dbt вместо Java.** Для витрин dbt выразителен, но ограничение курса — Java 25 и уже выбранный Spring Boot 4.1. Второй рантайм на защите — лишняя точка отказа. SQL витрин и так лежит файлами, которые исполняет Java.

**JPA для генератора.** Удобные связи, непригодный путь для 500 тысяч строк: построчный persist и кэш сессии. Генератор пишет `JdbcTemplate.batchUpdate`. JPA в зависимостях нет, чтобы следующий PR не «чуть-чуть» протянул Hibernate в ETL.

**Проекция `ORDER BY source_movement_id`.** Ускорила бы точечный поиск факта и не удвоила бы меры, если не читать её как вторую витрину. Реестр в PostgreSQL решает ту же задачу первичным ключом и не зависит от merge проекции. Проекция отложена. Вернуться к ней имеет смысл только если бенчмарк факта упрётся в поиск по id, чего текущие три пары не делают.

**Знаковый остаток отдельным движением `ADJUSTMENT`.** Нужен был бы, чтобы чинить прошлое без смены количества документа. Инкремент и так меняет цену существующей строки через watermark. Новый тип усложнил бы DQ и не используется ни одним запросом.

## Security & Privacy

Учебный стенд на localhost, не боевая система. Модель угроз короткая.

| Угроза | Что делаем |
| --- | --- |
| Пароль уезжает в git | В коммитящихся yaml и compose только `${VAR:?}`. Значения — в `.env` и `application-local.yaml`, оба в `.gitignore`. Пустой пароль не стартует. |
| Подстановка SQL из строк | Extract, загрузка и параметры команд — `PreparedStatement`. Аналитические файлы — ресурсы сборки, раннер не принимает произвольный SQL аргументом CLI. |
| `--full` или мигратор чистит чужой ClickHouse | Перед DDL и перед сбросом `currentDatabase()` обязан равняться `warehouse.clickhouse.database`. Иначе код выхода 1. То же для `current_database()` PostgreSQL = `warehouse`. |
| Секрет в логе | Пароли и полные строки карантина на INFO не пишутся. На INFO — `batch_id`, счётчики, коды причин, длительность. Полезная нагрузка брака — DEBUG. |
| Сеть | Порты 5432, 8123, 9000 только на машине студента. Аутентификации CLI нет: локальный процесс и так имеет доступ к базе. |

Персональных данных нет: имена товаров и поставщиков синтетические.

## Observability

SLF4J, один INFO на шаг оркестратора: `batch_id`, имя шага, число строк, длительность. После DQ — одна строка со счётчиками `reason_code`, не по строке на каждый брак. Журнал `etl.etl_batch` — единственный аудит, который студент показывает на защите. Prometheus, Micrometer-экспорт и трассировка в v1 не подключаются. Ошибка пишется в `error_message` целиком, насколько влезает в `TEXT`, и в лог на ERROR со стеком.

Отдельного алерта нет. Неуспех — ненулевой код процесса и строка `FAILED`.

## Rollout Plan

Выкат — это поднятие стенда, не канареечный релиз.

1. Скопировать пример имён переменных в `.env`, выставить пользователя и пароль `warehouse` для обеих СУБД (значение из этого документа, не из git).
2. `docker compose up -d`, дождаться healthy.
3. `./mvnw spring-boot:run` с аргументом `generate-initial`, затем `etl`, затем команды из сценария защиты.
4. Откат аналитики без потери OLTP: `etl --full`. Откат OLTP, если генерация оборвалась:

```sql
TRUNCATE TABLE
    warehouse.stock_balance,
    warehouse.stock_movement,
    warehouse.shipment_line,
    warehouse.shipment,
    warehouse.receipt_line,
    warehouse.receipt,
    warehouse.product,
    warehouse.supplier,
    warehouse.warehouse,
    warehouse.category
RESTART IDENTITY CASCADE;
```

После `TRUNCATE` удалить watermark и staging, либо сразу вызвать `etl --full`, который и так их чистит. Журнал можно оставить.

Функционального флага, кроме `--full` и `--profile`, нет. Нельзя включить «половину SCD2».

Профиль `large` запускать, только если Docker имеет хотя бы 4 ГБ. Иначе оставаться на 500 000: задание разрешает согласовать объём, но сам код менять не нужно, достаточно профиля.

## Risks

| Риск | Серьёзность | Митигация |
| --- | --- | --- |
| Проверка отрицательного остатка дорожает на 2 млн | Средняя | Проигрыш только затронутых пар, в памяти, без построчного SQL. Быстрый путь «прибавить к сумме» запрещён: после обрыва он двоит количество. |
| Поздняя правка старого движения пересобирает все месяцы до as-of | Средняя | Окно — `monthStart(Dmin)` .. `as_of`. Первый инкремент профиля `default` пересобирает 24 месяца (`2026-01` .. `2027-12`), это обычный случай, не запасной. Усекать до двух месяцев нельзя. Плотный ряд на `large` до `2029-12-30` — до 5,5 млн строк витрины. |
| `ReplacingMergeTree` до merge хранит две версии, `count()` врёт | Высокая, если читать факт напрямую | Витрины читаются как обычный `MergeTree`. Факт — только `GROUP BY source_movement_id` + `argMax`. `FINAL` не стоит на горячем пути. |
| `ALTER DELETE` / мутация как способ убрать дубль | Высокая | Мутаций нет. Лишнее уезжает заменой партиции или новой версией строки. |
| Память Docker на профиле `large` | Средняя | Лимит памяти ClickHouse в `memory.xml`, приложение на хосте, не третий тяжёлый контейнер. 500 тысяч остаются обязательным профилем. |
| Возврат проверки `event_ts` по часам ноутбука | Высокая | Инкремент `2026-01-01` .. `2029-12-30` для защиты 2026-11-30 почти весь «в будущем». Такое правило кладёт хвост в карантин как `INVALID_DATE`, сдвигает watermark, и `stock_balance` расходится с витриной. Сравнения с `extractStartedAt` нет. Дата отклоняется только вне `dim_date` или если это сентинел `1999-01-01` / `2099-01-01`. |
| Seed против identity | Средняя | Один поток, фиксированный порядок вставок, отказ `generate-initial` на непустой базе, синтетические `created_at`. Откат транзакции после `nextval` оставляет дырки и ломает воспроизводимость — генератор так не делает. |
| Смена зерна не схлопывается движком | Высокая, если пропустить правило | `IMMUTABLE_GRAIN` по `etl.loaded_movement`. В `ORDER BY` стоят только неизменяемые поля плюс id. |
| Двойной счёт витрины из-за MV | Высокая | MV нет. Это отдельное решение, не оптимизация «на потом». |
| Студент объясняет магию Boot, которую не читал | Средняя | Нет Batch, JPA, своего планировщика и client-v2 API. JDBC и SQL-файлы можно открыть на защите. |

## Open Questions

Нет. Сетка инкремента (730 дней, остаточный расклад 5000) и `monthStart` как первый день месяца `Dmin` зафиксированы в разделах генератора и витрин, а не оставлены открытыми. Код причины для `event_ts IS NULL` по-прежнему `INVALID_DATE`.

## Assignment Coverage

| Раздел задания | Где закрыт |
| --- | --- |
| 1. Цель и цепочка, колоночная СУБД | Overview, архитектура. ClickHouse не заменяется. |
| 2. Предметная область | Модель OLTP: товар, категория, поставщик, склад, поступление и строки, отгрузка и строки, движение, остаток. Зоны и расширение сознательно не добавлены. |
| 3. OLTP, 3NF, атрибуты движения, `created_at`/`modified_at` | Раздел модели. Журнал движения отвечает на товар, количество, время, тип, склад, документ; поставщик — на поступлении. |
| 4. Генератор, 4.1 начальный, 4.2 инкремент, seed, 500 тыс. / несколько млн | Раздел генератора, два профиля без смены кода. |
| 5. Отдельная аналитическая модель, зерно, измерения, ключи, историзация | Факт = одно движение одного товара в один момент; SCD2 товара; SCD1 склада и поставщика; ключи в разделе transform. |
| 6. MergeTree, ORDER BY, PARTITION BY, типы, LowCardinality, MV/projection | Физическая модель ClickHouse и отказ от MV/проекций. |
| 7. Staging и технические атрибуты, срок жизни | Схема `staging`, хранение трёх успешных батчей, удаление силами ETL. |
| 8. ETL, 8.1 initial, 8.2 incremental | `EtlOrchestrator`, watermark, флаг `--full`. Полное перечитывание только с флагом. |
| 9. Преобразования и DQ, карантин с причиной | Разделы transform, SCD2, качества данных. Строки не выбрасываются молча. |
| 10. Идемпотентность и журнал | Отдельный раздел идемпотентности; поля `etl.etl_batch` совпадают с минимумом задания. |
| 11. Две витрины из DWH | `mart_turnover`, `mart_stock_balance`, правило остатка и окно пересборки. |
| 12. ≥ 10 запросов, ≥ 3 оконных | Файлы 01–12, окна в 04, 06, 07, 09, 10, 12. |
| 13. Сравнение PostgreSQL и ClickHouse | Три пары, протокол min/median/max, честные индексы. |
| 14. Восемь сценариев | Таблица `MandatoryScenarioTest` и поведение оркестратора. |
| 15. Сквозная демонстрация (шаги 9–18 в тексте задания) | «Сценарий защиты»: база, генератор, ETL, только новые строки, staging и DQ, ClickHouse, карантин, витрины, запросы, повтор без дублей. |
| 16. Состав сдачи | Этот документ задаёт DDL, генератор, ETL, витрины, SQL и протокол бенчмарка. Сам отчёт курса — non-goal. |
| 17. Обоснование решений и понимание кода | «Key Decisions», альтернативы, отказ от магии фреймворка. |

## References

- Задание: `docs/Задание_проект_Хранилище_данных_Склад_ClickHouse_ETL.pdf` в репозитории проекта.
- ClickHouse, `ReplacingMergeTree`: https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree — уникальность по `ORDER BY`, аргумент `ver` типов `UInt*`, `Date`, `DateTime`, `DateTime64`, дедупликация на merge не гарантирует отсутствие дублей в `SELECT` без `FINAL` или явного схлопывания.
- ClickHouse, query cache: https://clickhouse.com/docs/operations/query-cache — `SETTINGS use_query_cache = 0`.
- ClickHouse JDBC: https://clickhouse.com/docs/integrations/language-clients/java/jdbc — драйвер `com.clickhouse.jdbc.ClickHouseDriver`, артефакт `com.clickhouse:clickhouse-jdbc` classifier `all`.
- Docker-образ: https://clickhouse.com/docs/install/docker — теги веток. Стенд пинит `clickhouse/clickhouse-server:25.8` сознательно. Поддержка 25.8 закончилась 2026-08-29; поддерживаемые LTS на ноябрь 2026 — 26.3 и 26.8. Это не «текущий LTS».
- Spring Boot 4.1.3 (2026-11-19) и линия 4.1: https://github.com/spring-projects/spring-boot/wiki/Spring-Boot-4.1-Release-Notes . Модульность Flyway в Boot 4 требует `spring-boot-starter-flyway`, диалект PostgreSQL — `flyway-database-postgresql`.
- Spring Boot 3.5 system requirements (Java 17–25, опровержение фразы «3.5 не умеет Java 25»): https://docs.spring.io/spring-boot/3.5/system-requirements.html
- ClickHouse `lagInFrame`: третий аргумент — default типа, не `NULL`, если его опустить. Не приравнивать к стандартному `lag`.
- Testcontainers, контейнер ClickHouse, класс `org.testcontainers.clickhouse.ClickHouseContainer`: https://java.testcontainers.org/modules/databases/clickhouse/ — координату артефакта сверить с версией BOM при реализации.
- `pom.xml` репозитория: Java 25, зависимостей пока нет.

## Key Decisions

1. **ClickHouse остаётся приёмником.** Задание разрешает замену только с согласия преподавателя. Замены нет.
2. **Java 25 и Spring Boot 4.1.3.** В POM задаётся `java.version=25`, иначе родитель соберёт Java 17. Boot 3.5 Java 25 поддерживает; линия 4.1 взята как ограничение курса и из-за разнесения Flyway в Boot 4, не из-за несовместимости JDK. Патч 4.1.3 — текущий на дату документа; при реализации закрепляется последний 4.1.x, не 4.2.
3. **Не-веб CLI.** REST и UI задание не просит. Один `CommandLineRunner`, без `@EnableScheduling`.
4. **PostgreSQL — единственный primary DataSource.** Staging, карантин, watermark и журнал лежат в нём. ClickHouse — второй JDBC-пул, драйвер `com.clickhouse.jdbc.ClickHouseDriver`.
5. **Flyway только для PostgreSQL.** ClickHouse обновляет маленький мигратор и `etl.ch_schema_history`. В Boot 4 нужен стартер Flyway и модуль `flyway-database-postgresql`.
6. **Один узел, обычный MergeTree, без Keeper. Образ 25.8 закреплён после EOL (2026-08-29), это не текущий LTS.** `ReplicatedMergeTree` и insert deduplication token не являются механизмом корректности. Явный `PRIMARY KEY` не ставится ни витрине, ни stage: на 25.8 `REPLACE PARTITION` ломается, если ключ задан только с одной стороны.
7. **Изменения ловятся watermark `(modified_at, source_id)`, не CDC.** Метка сдвигается только в транзакции успешного батча, вместе с реестром зёрен. Провал метку не двигает. Отклонённые строки метку проходят, иначе одна грязная запись блокирует поток.
8. **Факт — `ReplacingMergeTree(row_version)` с версией = `modified_at` источника.** Повтор той же строки не меняет меры. Ключ схлопывания — весь `ORDER BY (warehouse_nk, product_nk, movement_date, source_movement_id)`.
9. **Зерно движения неизменно.** Смена товара, склада или даты у уже загруженного id — `IMMUTABLE_GRAIN`, не вторая строка факта. Реестр зёрен в PostgreSQL, чтобы не сканировать факт.
10. **Витрины не строятся материализованным представлением на INSERT.** MV посчитала бы повторный блок до merge и удвоила оборот. Месяц заменяется через `REPLACE PARTITION`. Проекций в v1 нет.
11. **Факт и измерения читаются через `argMax`, не через `FINAL` и не через `is_current` без агрегации.** Фильтр факта по дате стоит до группировки и доходит до `2030-01-01`, чтобы не отрезать инкремент. Витрины — обычный `MergeTree` и являются горячим путём. Суррогат факта выбирается по `event_ts`, не по текущей версии товара.
12. **Товар — SCD2, поставщик и склад — SCD1.** Суррогат — знаковый `Int64`, усечённый SHA-256, не `UInt64` и не sequence. `0` занят unknown member. Отрицательный `long` для JDBC v2 в `UInt64` не входит. Sequence после обрыва между ClickHouse и commit watermark дала бы второй ключ на ту же версию.
13. **Unknown member только у поставщика отгрузки.** Висячие товар и склад уходят в карантин.
14. **Средняя цена витрины — отношение сумм,** числитель и знаменатель хранятся отдельно. Деньги — `Decimal`. Запрос 01 считает `sum(price_numerator) / sum(price_denominator)`.
15. **Остаток плотный по календарю от первого движения пары до `max(movement_date)` факта.** Пересборка — весь отрезок `monthStart(Dmin)` .. `as_of`, включая 24 месяца первого инкремента, а не «последний месяц или два». Пустые дни пишутся нулями. Чистое SCD2 витрину не трогает.
16. **DQ — явный Java-чек в фиксированном порядке, одна причина на строку.** `event_ts IS NULL`, день вне календаря `2023-12-01` .. `2029-12-31` и сентинелы `1999-01-01` / `2099-01-01` кодируются как `INVALID_DATE`. С `extractStartedAt` и часами машины дата не сравнивается: иначе инкремент уходит в карантин. Отрицательный остаток проигрывается с нуля по затронутым парам с наложением батча поверх факта, чтобы повтор после обрыва не удвоил количество.
17. **Карантин уникален по `(source_table, source_id, reason_code)`.** Перед проверкой строки извлечённых id удаляются, потом вставляются новые отказы. Upsert сам прошедшую строку не чистит. `batch_id` — идентификатор попытки, `attempt_no` — номер попытки в серии до успеха. Колонки снимка, не JSON. Сверка исключает из OLTP только карантинные id, которых нет в `loaded_movement`.
18. **Staging живёт три успешных батча в PostgreSQL и чистится ETL.** Карантин и журнал не чистятся. `--full` стирает карантин и аналитику, журнал сохраняет, и сразу заново вставляет unknown-строки измерений. Посев календаря идемпотентен по `count()`, не только по истории мигратора.
19. **Генератор детерминирован и не использует стенные часы.** Следующий бизнес-день считается от бизнес-максимума (день внутри календаря и не сентинел), снимок снимается до грязных вставок. `SELECT max(event_ts)` по всему журналу после строки `2099-01-01` запрещён. DQ дат тоже не смотрит на `now()`. Два профиля — конфигурация. На журнале движений нет FK и CHECK, иначе источник не примет сценарий 5; документы при этом остаются нормальными.
20. **Бенчмарк сравнивает сырой факт ClickHouse с OLTP, не витрину с OLTP.** Кэш запросов выключен настройкой `use_query_cache`. В PostgreSQL нет отчётных индексов сверх операционных.
21. **Корректировок `ADJUSTMENT` и зон хранения нет.** Ни один запрос и тест их не читает.

## PR Plan

### PR 1 — Каркас сборки и Compose

- Затрагивает: `pom.xml` (parent Boot 4.1.3, `<java.version>25</java.version>`, зависимости без версий BOM, явная версия clickhouse-jdbc), Maven Wrapper, `docker-compose.yml`, `docker/clickhouse/memory.xml`, `.gitignore`, `.env.example` только с именами переменных, `application.yaml`, `WarehouseApplication`, `WarehouseProperties`, `ClickHouseDataSourceConfig`, `WarehouseCommandRunner` (`CommandLineRunner` и `ExitCodeGenerator`), `ExitCodeExceptionMapper`.
- Зависит от: нет.
- Зачем: приложение стартует без веб-порта, пустые аргументы дают код 1 без `System.exit` и без работы, отказ от пустого пароля и чужого имени базы тоже код 1, сбой пайплайна позже будет кодом 2. Compose поднимает PostgreSQL 16 и ClickHouse 25.8. Команды пока печатают «не реализовано» и выходят с кодом 1. `@SpringBootTest` с пустыми args контекст не роняет.

### PR 2 — Схема OLTP

- Затрагивает: `src/main/resources/db/migration/V001__schemas.sql`, `V002__oltp.sql`.
- Зависит от: PR 1.
- Зачем: Flyway создаёт `warehouse`, `staging`, `etl` и все операционные таблицы с индексами из этого документа. Демонстрация — `\d warehouse.*` в `psql`. Данных ещё нет.

### PR 3 — Начальный генератор

- Затрагивает: пакеты `generator` и `oltp`, команда `generate-initial`.
- Зависит от: PR 2.
- Зачем: от пустой базы и seed 42 появляются справочники, документы, ровно `movementTarget` движений и согласованный `stock_balance`. Пачки JDBC по 2000. Пост-проверка инварианта. Повторный запуск на непустой базе отказывается. Профиль переключается `--profile` без правки кода.

### PR 4 — Инкремент и грязные строки

- Затрагивает: `IncrementalGenerator`, `DirtyDataGenerator`, методы обновления цены в `StockMovementRepository`.
- Зависит от: PR 3.
- Зачем: сетка инкремента на следующие `historyDays` дней с остаточным раскладом 5000, `created_at` новых товаров равен штампу инкремента, 15 переименований, 5 коррекций цены только у ещё не тронутых движений, 13 грязных строк. Повторный запуск не клеит суффикс и не прибавляет `1.00` второй раз. Чистый генератор грязь не создаёт. ETL ещё нет: проверка глазами в `psql`.

### PR 5 — Журнал, watermark, staging, extract

- Затрагивает: `V003__staging_etl.sql`, `EtlBatchRepository`, `WatermarkRepository`, `StagingExtractor`, заготовка extract без `commitSuccess`.
- Зависит от: PR 4.
- Зачем: команда `extract-only` снимает пять таблиц в staging и пишет журнал со статусом `FAILED` и `error_message = 'stub: clickhouse load is a later PR'`. `etl.watermark` остаётся пустым. `SUCCESS` не пишется. Повторный `extract-only` читает те же строки, не ноль: это не сценарий 2. `--full` и `TRUNCATE` ClickHouse здесь нет, таблиц ещё нет, `resetForFullLoad` не вызывается. Финальное правило «watermark только после успешной загрузки в ClickHouse» этой заготовкой не нарушается.

### PR 6 — Проверки и карантин

- Затрагивает: `MovementDataQualityChecker`, `QuarantineRepository`, шаг DQ в оркестраторе, юнит-тесты правил, включая дубль `source_id` и отрицательный остаток.
- Зависит от: PR 5.
- Зачем: команда `dq-only` после `extract-only` гоняет чекер. Перед вставкой отказов удаляет карантин по staged id. `generate-dirty` оставляет 13 строк с нужными кодами. Повтор не плодит копий. Принятость — «есть в staging батча и нет в карантине», отдельной колонки статуса нет. Watermark по-прежнему пуст, статус журнала заготовки — тот же `FAILED`-stub, не `SUCCESS`. Исправленная грязная строка при повторном `dq-only` из карантина уходит.

### PR 7 — DDL ClickHouse и первая загрузка факта

- Затрагивает: `ClickHouseMigrator`, `src/main/resources/db/clickhouse/V001__dims.sql`, `V002__fact.sql`, `SurrogateKeyFactory`, `DimensionLoader`, `FactLoader`, `LoadedMovementRegistry`. SCD2-закрытие версий ещё не требуется: первая загрузка пишет версию 1.
- Зависит от: PR 6.
- Зачем: мигратор создаёт базу, календарь и типы движений с посевом через `count()`, чтобы повтор скрипта не задвоил `dim_date`. Команды `extract-only` и `dq-only` удаляются. Первый настоящий `etl` идёт по пустому watermark (заготовки его не двигали; строки-заглушки журнала на демо-базе PR 5/6 перед этим стираются или база поднимается заново) и только в `commitSuccess` пишет `SUCCESS` и сдвигает watermark. `--full` после этого заново вставляет unknown-строки. Обрыв после вставки факта watermark не двигает. Сценарий «второй `etl` читает 0» появляется здесь, не в PR 5.

### PR 8 — SCD2 и инкремент в DWH

- Затрагивает: логику закрытия версии в `DimensionLoader`, правило `IMMUTABLE_GRAIN`, доработку extract так, чтобы повторно пришедшее движение заменяло факт той же версией или более новой.
- Зависит от: PR 7.
- Зачем: `generate-incremental` + `etl` извлекает только изменённое. Версии товара читаются через `argMax` по `(product_nk, version)`, не через сырой `is_current`. У 15 товаров две версии, старые факты держат суррогат по `event_ts`, пять цен на факте выросли на 1.00, логических строк по-прежнему по одной на `source_movement_id`. Смена `warehouse_id` уходит в карантин и не вычитается из сумм сверки, потому что id уже есть в `loaded_movement`.

### PR 9 — Витрины

- Затрагивает: `V003__marts.sql` (обе витрины и stage), `MartRefresher`.
- Зависит от: PR 8.
- Зачем: оборот пересобирает только затронутые месяцы, остаток — с первого дня месяца `Dmin` до as-of, по всем парам, с нулевыми мерами в пустые дни. Повторный `etl` без новых данных витрины не переписывает. Повтор после вставки факта заменяет те же партиции и не удваивает суммы. Ручная проверка одного дня: сумма факта равна строке оборота, цепочка остатка сходится с проигрышем.

### PR 10 — Аналитический пакет и сверка

- Затрагивает: `src/main/resources/analytics/01`–`13`, `deduped.sql`, `AnalyticsRunner`, `ReconciliationChecker`, команда `reconcile`.
- Зависит от: PR 9.
- Зачем: `analytics` печатает все запросы, три из них минимум с окнами (фактически шесть). `reconcile` требует точного равенства OLTP, факта и обеих витрин на чистом интервале.

### PR 11 — Бенчмарк

- Затрагивает: `src/main/resources/bench/**`, `BenchRunner`, команда `bench`.
- Зависит от: PR 10.
- Зачем: три пары на сыром факте и на OLTP, прогрев + пять прогонов, min/median/max, `use_query_cache = 0`, результат в `target/bench/results.csv`. Отчётных индексов в PostgreSQL не добавлено.

### PR 12 — Сценарии Testcontainers

- Затрагивает: `src/test/java/.../MandatoryScenarioTest.java`, тестовый `FailureInjection`.
- Зависит от: PR 11 (сверка и аналитика должны уже быть, иначе сценарии 7–8 нечем проверять; бенч в этот класс не входит).
- Зачем: упорядоченный тест проходит восемь обязательных сценариев на профиле 30 дней / 4000 движений. Полный профиль остаётся ручной командой `@Tag("manual")` и в обычный `./mvnw test` не входит.

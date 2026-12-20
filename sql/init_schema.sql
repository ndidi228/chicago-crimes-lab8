-- Лабораторная работа №8
-- Chicago Crime Dataset
-- Создание баз данных
CREATE DATABASE IF NOT EXISTS staging;

CREATE DATABASE IF NOT EXISTS storage;

CREATE DATABASE IF NOT EXISTS data_marts;

-- staging.chicago_crimes_queue
-- Таблица для чтения сообщений из кафки
CREATE TABLE staging.chicago_crimes_queue
(
    `id` Nullable(String),
    `case_number` Nullable(String),
    `event_time` Nullable(String),
    `block` Nullable(String),
    `iucr` Nullable(String),
    `primary_type` Nullable(String),
    `description` Nullable(String),
    `location_description` Nullable(String),
    `arrest` Nullable(String),
    `domestic` Nullable(String),
    `beat` Nullable(String),
    `district` Nullable(String),
    `ward` Nullable(String),
    `community_area` Nullable(String),
    `fbi_code` Nullable(String),
    `x_coordinate` Nullable(String),
    `y_coordinate` Nullable(String),
    `year` Nullable(String),
    `updated_on` Nullable(String),
    `latitude` Nullable(String),
    `longitude` Nullable(String),
    `location` Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'chicago_crimes_stream',
    kafka_group_name = 'clickhouse_chicago_crimes_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';

-- staging.chicago_crimes_raw
-- Хранение исходных сообщений и метаданных кафки
CREATE TABLE staging.chicago_crimes_raw
(
    `id` Nullable(String),
    `case_number` Nullable(String),
    `event_time` Nullable(String),
    `block` Nullable(String),
    `iucr` Nullable(String),
    `primary_type` Nullable(String),
    `description` Nullable(String),
    `location_description` Nullable(String),
    `arrest` Nullable(String),
    `domestic` Nullable(String),
    `beat` Nullable(String),
    `district` Nullable(String),
    `ward` Nullable(String),
    `community_area` Nullable(String),
    `fbi_code` Nullable(String),
    `x_coordinate` Nullable(String),
    `y_coordinate` Nullable(String),
    `year` Nullable(String),
    `updated_on` Nullable(String),
    `latitude` Nullable(String),
    `longitude` Nullable(String),
    `location` Nullable(String),
    `_message_timestamp` Nullable(DateTime64(3, 'Europe/Moscow')),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + toIntervalDay(30)
SETTINGS index_granularity = 8192
;

-- staging.chicago_crimes_errors
CREATE TABLE staging.chicago_crimes_errors
(
    `id` Nullable(String),
    `case_number` Nullable(String),
    `event_time` Nullable(String),
    `block` Nullable(String),
    `iucr` Nullable(String),
    `primary_type` Nullable(String),
    `description` Nullable(String),
    `location_description` Nullable(String),
    `arrest` Nullable(String),
    `domestic` Nullable(String),
    `beat` Nullable(String),
    `district` Nullable(String),
    `ward` Nullable(String),
    `community_area` Nullable(String),
    `fbi_code` Nullable(String),
    `x_coordinate` Nullable(String),
    `y_coordinate` Nullable(String),
    `year` Nullable(String),
    `updated_on` Nullable(String),
    `latitude` Nullable(String),
    `longitude` Nullable(String),
    `location` Nullable(String),
    `_message_timestamp` Nullable(DateTime64(3, 'Europe/Moscow')),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String),
    `raw_record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    `error_reason` LowCardinality(String),
-- Индексы для поиска ошибок по причине
-- и времени поступления исходной записи
    INDEX idx_error_reason error_reason TYPE set(100) GRANULARITY 1,
    INDEX idx_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (raw_record_inserted_at, _partition, _offset)
SETTINGS index_granularity = 8192
;

-- storage.chicago_crimes_clean
-- Основная таблица очищенных данных
-- Партиционирование по году совершения преступления
CREATE TABLE storage.chicago_crimes_clean
(
    `id` UInt64,
    `case_number` String,
    `event_time` DateTime('America/Chicago'),
    `block` String,
    `iucr` LowCardinality(String),
    `primary_type` LowCardinality(String),
    `description` LowCardinality(String),
    `location_description` LowCardinality(Nullable(String)),
    `arrest` Bool,
    `domestic` Bool,
    `beat` UInt16,
    `district` Nullable(UInt8),
    `ward` Nullable(UInt8),
    `community_area` Nullable(UInt8),
    `fbi_code` LowCardinality(String),
    `x_coordinate` Nullable(Float64),
    `y_coordinate` Nullable(Float64),
    `year` UInt16,
    `updated_on` DateTime('America/Chicago'),
    `latitude` Nullable(Float64),
    `longitude` Nullable(Float64),
    `location` Nullable(String),
    `raw_record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_community_area community_area TYPE set(100) GRANULARITY 1,
    INDEX idx_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1,
    PROJECTION prj_district_event_time
    (
        SELECT *
        ORDER BY 
            district,
            event_time
    )
)
ENGINE = MergeTree
PARTITION BY toYear(event_time)
ORDER BY (primary_type, district, event_time)
SETTINGS allow_nullable_key = 1, index_granularity = 8192
;

-- staging.chicago_crimes_quality_view
-- Вспомогательное представление. Вынесено отдельно, чтобы не дублировать условия в других представлениях. Возвращает первую найденную причину ошибки
CREATE VIEW staging.chicago_crimes_quality_view
AS WITH
    accurateCastOrNull(id, 'UInt64') AS parsed_id,
    parseDateTimeOrNull(event_time, '%m/%d/%Y %h:%i:%s %p', 'America/Chicago') AS parsed_event_time,
    parseDateTimeOrNull(updated_on, '%m/%d/%Y %h:%i:%s %p', 'America/Chicago') AS parsed_updated_on,
    accurateCastOrNull(beat, 'UInt16') AS parsed_beat,
    accurateCastOrNull(district, 'UInt8') AS parsed_district,
    accurateCastOrNull(ward, 'UInt8') AS parsed_ward,
    accurateCastOrNull(community_area, 'UInt8') AS parsed_community_area,
    accurateCastOrNull(year, 'UInt16') AS parsed_year,
    toFloat64OrNull(x_coordinate) AS parsed_x_coordinate,
    toFloat64OrNull(y_coordinate) AS parsed_y_coordinate,
    toFloat64OrNull(latitude) AS parsed_latitude,
    toFloat64OrNull(longitude) AS parsed_longitude
    -- Безопасное приведение исходных строк к нужным типам
SELECT
    *,
    parsed_id AS typed_id,
    parsed_event_time AS typed_event_time,
    parsed_updated_on AS typed_updated_on,
    parsed_beat AS typed_beat,
    parsed_district AS typed_district,
    parsed_ward AS typed_ward,
    parsed_community_area AS typed_community_area,
    parsed_year AS typed_year,
    parsed_x_coordinate AS typed_x_coordinate,
    parsed_y_coordinate AS typed_y_coordinate,
    parsed_latitude AS typed_latitude,
    parsed_longitude AS typed_longitude,
        multiIf(
        -- Ошибки парсинга JSON
        _error IS NOT NULL,
        'kafka_json_parse_error',

        -- Проверка идентификатора
        (parsed_id IS NULL)
            OR ifNull(parsed_id = 0, 0)
            OR (NOT match(ifNull(id, ''), '^[0-9]+$')),
        'invalid_id',

        -- Проверка обязательных полей
        empty(trimBoth(ifNull(case_number, ''))),
        'invalid_case_number',

        parsed_event_time IS NULL,
        'invalid_event_time',

        empty(trimBoth(ifNull(block, ''))),
        'invalid_block',

        empty(trimBoth(ifNull(iucr, ''))),
        'invalid_iucr',

        empty(trimBoth(ifNull(primary_type, ''))),
        'invalid_primary_type',

        empty(trimBoth(ifNull(description, ''))),
        'invalid_description',

        -- Проверка логических значений
        ifNull(arrest, '') NOT IN ('true', 'false'),
        'invalid_arrest',

        ifNull(domestic, '') NOT IN ('true', 'false'),
        'invalid_domestic',

        -- Проверка территориальных кодов
        (parsed_beat IS NULL)
            OR ifNull(parsed_beat = 0, 0)
            OR (NOT match(ifNull(beat, ''), '^[0-9]+$')),
        'invalid_beat',

        notEmpty(ifNull(district, '')) AND (
            (parsed_district IS NULL)
            OR (NOT match(ifNull(district, ''), '^[0-9]+$'))
            OR ifNull((parsed_district < 1) OR (parsed_district > 31), 0)
        ),
        'invalid_district',

        notEmpty(ifNull(ward, '')) AND (
            (parsed_ward IS NULL)
            OR (NOT match(ifNull(ward, ''), '^[0-9]+$'))
            OR ifNull((parsed_ward < 1) OR (parsed_ward > 50), 0)
        ),
        'invalid_ward',

        notEmpty(ifNull(community_area, '')) AND (
            (parsed_community_area IS NULL)
            OR (NOT match(ifNull(community_area, ''), '^[0-9]+$'))
            OR ifNull(parsed_community_area > 77, 0)
        ),
        'invalid_community_area',

        empty(trimBoth(ifNull(fbi_code, ''))),
        'invalid_fbi_code',

        -- Проверка координат
        notEmpty(ifNull(x_coordinate, '')) AND (
            (parsed_x_coordinate IS NULL)
            OR ifNull(NOT isFinite(parsed_x_coordinate), 0)
            OR ifNull(parsed_x_coordinate < 0, 0)
        ),
        'invalid_x_coordinate',

        notEmpty(ifNull(y_coordinate, '')) AND (
            (parsed_y_coordinate IS NULL)
            OR ifNull(NOT isFinite(parsed_y_coordinate), 0)
            OR ifNull(parsed_y_coordinate < 0, 0)
        ),
        'invalid_y_coordinate',

        -- Проверка соответствия года дате события
        (parsed_year IS NULL)
            OR (NOT match(ifNull(year, ''), '^[0-9]+$'))
            OR ifNull(parsed_year != toYear(parsed_event_time), 0),
        'invalid_year',

        -- Проверка даты обновления записи
        parsed_updated_on IS NULL,
        'invalid_updated_on',

        ifNull(parsed_updated_on < parsed_event_time, 0),
        'invalid_update_delay',

        -- Проверка географических координат
        notEmpty(ifNull(latitude, '')) AND (
            (parsed_latitude IS NULL)
            OR ifNull(NOT isFinite(parsed_latitude), 0)
            OR ifNull((parsed_latitude < -90) OR (parsed_latitude > 90), 0)
        ),
        'invalid_latitude',

        notEmpty(ifNull(longitude, '')) AND (
            (parsed_longitude IS NULL)
            OR ifNull(NOT isFinite(parsed_longitude), 0)
            OR ifNull((parsed_longitude < -180) OR (parsed_longitude > 180), 0)
        ),
        'invalid_longitude',

        -- Запись прошла все проверки
        'valid'
    ) AS error_reason
FROM staging.chicago_crimes_raw
WHERE (record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}) AND (record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')})
;

-- staging.chicago_crimes_valid_view
-- Представление для выборки валидных записей
CREATE VIEW staging.chicago_crimes_valid_view
AS SELECT
    assumeNotNull(typed_id) AS id,
    assumeNotNull(case_number) AS case_number,
    assumeNotNull(typed_event_time) AS event_time,
    assumeNotNull(block) AS block,
    toLowCardinality(assumeNotNull(iucr)) AS iucr,
    toLowCardinality(assumeNotNull(primary_type)) AS primary_type,
    toLowCardinality(assumeNotNull(description)) AS description,
    toLowCardinality(nullIf(location_description, '')) AS location_description,
    toBool(ifNull(arrest, '') = 'true') AS arrest,
    toBool(ifNull(domestic, '') = 'true') AS domestic,
    assumeNotNull(typed_beat) AS beat,
    typed_district AS district,
    typed_ward AS ward,
    typed_community_area AS community_area,
    toLowCardinality(assumeNotNull(fbi_code)) AS fbi_code,
    typed_x_coordinate AS x_coordinate,
    typed_y_coordinate AS y_coordinate,
    assumeNotNull(typed_year) AS year,
    assumeNotNull(typed_updated_on) AS updated_on,
    typed_latitude AS latitude,
    typed_longitude AS longitude,
    nullIf(location, '') AS location,
    record_inserted_at AS raw_record_inserted_at
FROM staging.chicago_crimes_quality_view(inserted_at_start = {inserted_at_start:DateTime64(3, 'Europe/Moscow')}, inserted_at_end = {inserted_at_end:DateTime64(3, 'Europe/Moscow')})
WHERE error_reason = 'valid'
;

-- staging.chicago_crimes_errors_view
-- Представление для выборки ошибочных записей

CREATE VIEW staging.chicago_crimes_errors_view
AS SELECT
    id,
    case_number,
    event_time,
    block,
    iucr,
    primary_type,
    description,
    location_description,
    arrest,
    domestic,
    beat,
    district,
    ward,
    community_area,
    fbi_code,
    x_coordinate,
    y_coordinate,
    year,
    updated_on,
    latitude,
    longitude,
    location,
    _message_timestamp,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,
    record_inserted_at AS raw_record_inserted_at,
    error_reason
FROM staging.chicago_crimes_quality_view(inserted_at_start = {inserted_at_start:DateTime64(3, 'Europe/Moscow')}, inserted_at_end = {inserted_at_end:DateTime64(3, 'Europe/Moscow')})
WHERE error_reason != 'valid'
;

-- data_marts.chicago_crimes_daily_stats
-- Витрина суточной статистики преступлений. По дате и типу преступления: количество преступлений, арестов и бытовых преступлений.
CREATE TABLE data_marts.chicago_crimes_daily_stats
(
    `event_date` Date,
    `primary_type` LowCardinality(String),
    `crimes_count` AggregateFunction(count),
    `arrests_count` AggregateFunction(sum, UInt64),
    `domestic_count` AggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (primary_type, event_date)
SETTINGS index_granularity = 8192
;

-- data_marts.chicago_crimes_update_stats
-- Витрина статистики времени обновления записей. Анализируется интервал между датой преступления и датой последнего обновления записи.Дополнительно рассчитывается 95-й перцентиль.
CREATE TABLE data_marts.chicago_crimes_update_stats
(
    `event_date` Date,
    `primary_type` LowCardinality(String),
    `crimes_count` AggregateFunction(count),
    `update_delay_sum` AggregateFunction(sum, Float64),
    `update_delay_avg` AggregateFunction(avg, Float64),
    `update_delay_min` AggregateFunction(min, Float64),
    `update_delay_max` AggregateFunction(max, Float64),
    `update_delay_p95` AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (primary_type, event_date)
SETTINGS index_granularity = 8192
;

-- data_marts.mv_chicago_crimes_daily_stats
-- Автоматическое обновление суточной статистики при поступлении новых записей в таблицу clean
CREATE MATERIALIZED VIEW data_marts.mv_chicago_crimes_daily_stats TO data_marts.chicago_crimes_daily_stats
(
    `event_date` Date,
    `primary_type` LowCardinality(String),
    `crimes_count` AggregateFunction(count),
    `arrests_count` AggregateFunction(sum, UInt64),
    `domestic_count` AggregateFunction(sum, UInt64)
)
AS SELECT
    toDate(event_time) AS event_date,
    primary_type,
    countState() AS crimes_count,
    sumState(toUInt64(arrest)) AS arrests_count,
    sumState(toUInt64(domestic)) AS domestic_count
FROM storage.chicago_crimes_clean
GROUP BY
    event_date,
    primary_type
;

-- data_marts.mv_chicago_crimes_update_stats
-- Автоматическое обновление статистики времени между событием и обновлением записи. Разница дат рассчитывается в часах
CREATE MATERIALIZED VIEW data_marts.mv_chicago_crimes_update_stats TO data_marts.chicago_crimes_update_stats
(
    `event_date` Date,
    `primary_type` LowCardinality(String),
    `crimes_count` AggregateFunction(count),
    `update_delay_sum` AggregateFunction(sum, Float64),
    `update_delay_avg` AggregateFunction(avg, Float64),
    `update_delay_min` AggregateFunction(min, Float64),
    `update_delay_max` AggregateFunction(max, Float64),
    `update_delay_p95` AggregateFunction(quantileTDigest(0.95), Float64)
)
AS WITH toFloat64(dateDiff('second', event_time, updated_on)) / 3600. AS update_delay_hours
SELECT
    toDate(event_time) AS event_date,
    primary_type,
    countState() AS crimes_count,
    sumState(update_delay_hours) AS update_delay_sum,
    avgState(update_delay_hours) AS update_delay_avg,
    minState(update_delay_hours) AS update_delay_min,
    maxState(update_delay_hours) AS update_delay_max,
    quantileTDigestState(0.95)(update_delay_hours) AS update_delay_p95
FROM storage.chicago_crimes_clean
GROUP BY
    event_date,
    primary_type
;

-- data_marts.chicago_crimes_daily_stats_view
-- Получение итоговых значений из агрегатных состояний. Дополнительно рассчитывается доля арестов и доля бытовых преступлений
CREATE VIEW data_marts.chicago_crimes_daily_stats_view
(
    `event_date` Date,
    `primary_type` LowCardinality(String),
    `total_crimes` UInt64,
    `total_arrests` UInt64,
    `total_domestic` UInt64,
    `arrest_rate_percent` Nullable(Float64),
    `domestic_rate_percent` Nullable(Float64)
)
AS SELECT
    event_date,
    primary_type,
    countMerge(crimes_count) AS total_crimes,
    sumMerge(arrests_count) AS total_arrests,
    sumMerge(domestic_count) AS total_domestic,
    round((100. * total_arrests) / nullIf(total_crimes, 0), 2) AS arrest_rate_percent,
    round((100. * total_domestic) / nullIf(total_crimes, 0), 2) AS domestic_rate_percent
FROM data_marts.chicago_crimes_daily_stats
GROUP BY
    event_date,
    primary_type
;

-- data_marts.chicago_crimes_update_stats_view
-- Получение итоговой статистики времени обновления: сумма, среднее, минимум, максимум и 95-й перцентиль.
CREATE VIEW data_marts.chicago_crimes_update_stats_view
(
    `event_date` Date,
    `primary_type` LowCardinality(String),
    `total_crimes` UInt64,
    `sum_update_hours` Float64,
    `avg_update_hours` Float64,
    `min_update_hours` Float64,
    `max_update_hours` Float64,
    `p95_update_hours` Float32
)
AS SELECT
    event_date,
    primary_type,
    countMerge(crimes_count) AS total_crimes,
    round(sumMerge(update_delay_sum), 2) AS sum_update_hours,
    round(avgMerge(update_delay_avg), 2) AS avg_update_hours,
    round(minMerge(update_delay_min), 2) AS min_update_hours,
    round(maxMerge(update_delay_max), 2) AS max_update_hours,
    round(quantileTDigestMerge(0.95)(update_delay_p95), 2) AS p95_update_hours
FROM data_marts.chicago_crimes_update_stats
GROUP BY
    event_date,
    primary_type
;

-- staging.mv_chicago_crimes_kafka
-- Перенос сообщений из Kafka в таблицу raw. Вместе с данными сохраняются партиция, offset, время сообщения и информация об ошибках парсинга. Пустые значения _error преобразуются в NULL.

CREATE MATERIALIZED VIEW staging.mv_chicago_crimes_kafka TO staging.chicago_crimes_raw
(
    `id` Nullable(String),
    `case_number` Nullable(String),
    `event_time` Nullable(String),
    `block` Nullable(String),
    `iucr` Nullable(String),
    `primary_type` Nullable(String),
    `description` Nullable(String),
    `location_description` Nullable(String),
    `arrest` Nullable(String),
    `domestic` Nullable(String),
    `beat` Nullable(String),
    `district` Nullable(String),
    `ward` Nullable(String),
    `community_area` Nullable(String),
    `fbi_code` Nullable(String),
    `x_coordinate` Nullable(String),
    `y_coordinate` Nullable(String),
    `year` Nullable(String),
    `updated_on` Nullable(String),
    `latitude` Nullable(String),
    `longitude` Nullable(String),
    `location` Nullable(String),
    `_message_timestamp` Nullable(DateTime64(3)),
    `record_inserted_at` DateTime64(3, 'Europe/Moscow'),
    `_topic` LowCardinality(String),
    `_partition` UInt64,
    `_offset` UInt64,
    `_error` Nullable(String),
    `_raw_message` Nullable(String)
)
AS SELECT
    id,
    case_number,
    event_time,
    block,
    iucr,
    primary_type,
    description,
    location_description,
    arrest,
    domestic,
    beat,
    district,
    ward,
    community_area,
    fbi_code,
    x_coordinate,
    y_coordinate,
    year,
    updated_on,
    latitude,
    longitude,
    location,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message
FROM staging.chicago_crimes_queue
;


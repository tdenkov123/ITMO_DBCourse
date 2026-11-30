INSERT INTO dwh.dim_movement_type VALUES
    (1, 'receipt',    'Поступление'),
    (2, 'shipment',   'Отгрузка'),
    (3, 'transfer',   'Перемещение'),
    (4, 'adjustment', 'Корректировка');


INSERT INTO dwh.dim_date
SELECT
    toYYYYMMDD(d)                           AS date_key,
    d                                       AS full_date,
    toYear(d)                               AS year,
    toQuarter(d)                            AS quarter,
    toMonth(d)                              AS month,
    dateName('month', d)                    AS month_name,
    toISOWeek(d)                            AS week,
    toDayOfMonth(d)                         AS day_of_month,
    toDayOfWeek(d)                          AS day_of_week,
    dateName('weekday', d)                  AS day_name,
    if(toDayOfWeek(d) IN (6, 7), 1, 0)      AS is_weekend
FROM
(
    SELECT toDate('2023-01-01') + number AS d
    FROM system.numbers
    LIMIT 365 * 4 + 2   -- ~4 года
);

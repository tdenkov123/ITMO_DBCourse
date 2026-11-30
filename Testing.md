# Сценарии испытаний (пункт 14)

## Первичная генерация данных и Initial Load

- генерация данных: `python -m generator.main --mode primary`
- инициация заполнения: `python main.py --mode initial`
- проверка заполнения: `SELECT count() FROM dwh.fact_stock_movements;`

## Повторный запуск ETL без изменений в источнике

- запуск заполнения без изменений по данным: `python main.py --mode incremental`
- `SELECT count() FROM dwh.fact_stock_movements;` - должно совпасть с пунктом 1

## Новая порция операций и incremental Load

- запуск генератора в моде incremental: `python -m generator.main --mode incremental --days 7`
- запуск отправки в двх: `python main.py --mode incremental`

В логе должно быть `modified_at > <watermark>`, ненулевой rows только по новым данным

Watermark должен обновиться в `staging.etl_watermarks`

## Изменение существующих данных

- `UPDATE products SET name = 'Тестовое имя', modified_at = now() WHERE product_id = 1;`
- запуск отправки в двх: `python main.py --mode incremental` 

Изменение должно попасть в staging и отразиться в dim

## Некорректные данные и quarantine

- `INSERT INTO stock_movements … quantity = 0 …`
- запуск отправки в двх: `python main.py --mode incremental` 
- проверка: `SELECT * FROM staging.quarantine ORDER BY created_at DESC LIMIT 10;`

По итогу `reason_code` должен быть заполнен, в `fact_stock_movements` этой записи нет

## Частичный сбой ETL и повтор

- Прервать ETL (Ctrl+C) на середине **или** временно сломать доступ к CH/PG
- Повторно запустить incremental/initial 

Статус в `etl_batch_log` должен быть failed, затем success

## Отсутствие дублей после повторного запуска

- Два раза выполнить подряд incremental load на одних и тех же данных
- Выполнить сверку: count фактов / sum(quantity) не удваиваются без причины

## Сверка агрегатов источник ↔ DWH ↔ витрины

```sql
-- PostgreSQL
SELECT count(*), sum(quantity) FROM stock_movements;

-- ClickHouse DWH
SELECT count(), sum(quantity) FROM dwh.fact_stock_movements;

-- витрина
SELECT sum(ops_count), sum(qty_net) FROM marts.mart_product_turnover;
```

| Метрика | PostgreSQL | DWH | Витрина | Комментарий |
|---------|------------|-----|---------|-------------|
| count движений |  |  |  |  |
| sum(quantity) |  |  |  |  |
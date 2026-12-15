-- Выделенная staging-таблица черновика поставки TypeQL Sync (ClickHouse).
-- Это НЕ таблица истории TypeQL: одна строка на одну физическую строку блока.
-- Таблица создаётся заранее; загрузчик DDL не выполняет.

CREATE TABLE IF NOT EXISTS staging.blocks
(
    entry          String,
    generation     UInt64,
    attempt_id     String,
    version        Int64,
    schema_version Int64,
    part_table     String,
    block_seq      UInt64,
    row_no         UInt64,
    `_batch_id`    String,
    -- JSON-литералы с типом: 7 и "7" различимы.
    id             String,
    revision       String,
    -- Объект JSON с физическими именами колонок ветви, NULL сохраняются.
    row_json       String
)
ENGINE = MergeTree
ORDER BY (entry, attempt_id, version, block_seq, row_no);

-- Как пишет загрузчик (POST к HTTP-интерфейсу):
--   query=INSERT INTO staging.blocks (`entry`, ...) FORMAT JSONEachRow
--   &wait_end_of_query=1&async_insert=0, тело — построчный JSON.
--   async_insert=0 нужен явно: профиль с async_insert=1 и
--   wait_for_async_insert=0 подтвердил бы запрос до записи.

-- Выборка одной попытки.
SELECT entry, version, part_table, block_seq, row_no, id, revision, row_json
FROM staging.blocks
WHERE attempt_id = {attempt:String}
ORDER BY version, block_seq, row_no;

-- Состав попытки по ветвям.
SELECT version, schema_version, part_table,
       count() AS rows, uniqExact(block_seq) AS blocks
FROM staging.blocks
WHERE attempt_id = {attempt:String}
GROUP BY version, schema_version, part_table
ORDER BY version;

-- Непрерывность row_no внутри блока: без пропусков, без повторов, с нуля
-- (ожидается пусто).
SELECT version, block_seq,
       count() AS rows, uniqExact(row_no) AS distinct_rows,
       min(row_no) AS lo, max(row_no) AS hi
FROM staging.blocks
WHERE attempt_id = {attempt:String}
GROUP BY version, block_seq
HAVING distinct_rows != rows OR lo != 0 OR hi + 1 != rows;

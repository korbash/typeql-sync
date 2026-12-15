-- Выделенная staging-таблица черновика поставки TypeQL Sync (Snowflake).
-- Это НЕ таблица истории TypeQL: одна строка на одну физическую строку блока.
-- Имена колонок в кавычках и нижнем регистре — ровно как их пишет загрузчик.

CREATE TABLE IF NOT EXISTS STAGING.BLOCKS
(
    "entry"          VARCHAR,
    "generation"     NUMBER,
    "attempt_id"     VARCHAR,
    "version"        NUMBER,
    "schema_version" NUMBER,
    "part_table"     VARCHAR,
    "block_seq"      NUMBER,
    "row_no"         NUMBER,
    "_batch_id"      VARCHAR,
    -- JSON-литералы с типом: 7 и "7" различимы.
    "id"             VARCHAR,
    "revision"       VARCHAR,
    -- Объект JSON с физическими именами колонок ветви, NULL сохраняются.
    "row_json"       VARCHAR
);

-- Как пишет загрузчик (SQL API v2, данные — один TEXT binding без интерполяции):
--   INSERT INTO STAGING.BLOCKS ("entry", ...)
--   SELECT f.value:"entry"::VARCHAR, ... f.value:"generation"::NUMBER, ...
--   FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(?))) f;

-- Выборка одной попытки.
SELECT "entry", "version", "part_table", "block_seq", "row_no",
       "id", "revision", "row_json"
FROM STAGING.BLOCKS
WHERE "attempt_id" = ?
ORDER BY "version", "block_seq", "row_no";

-- Состав попытки по ветвям.
SELECT "version", "schema_version", "part_table",
       COUNT(*) AS ROWS_, COUNT(DISTINCT "block_seq") AS BLOCKS_
FROM STAGING.BLOCKS
WHERE "attempt_id" = ?
GROUP BY "version", "schema_version", "part_table"
ORDER BY "version";

-- Непрерывность row_no внутри блока: без пропусков, без повторов, с нуля
-- (ожидается пусто).
SELECT "version", "block_seq",
       COUNT(*) AS ROWS_, COUNT(DISTINCT "row_no") AS DISTINCT_ROWS_,
       MIN("row_no") AS LO_, MAX("row_no") AS HI_
FROM STAGING.BLOCKS
WHERE "attempt_id" = ?
GROUP BY "version", "block_seq"
HAVING COUNT(DISTINCT "row_no") <> COUNT(*)
    OR MIN("row_no") <> 0
    OR MAX("row_no") + 1 <> COUNT(*);

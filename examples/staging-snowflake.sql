-- Владелец заранее создаёт отдельную таблицу загрузчика.
-- Имена без кавычек, таблица доступна между сессиями SQL API.
-- Загрузчик переносит дельту через INSERT … SELECT в таблицы своего входа.
-- Права роли загрузчика для этого входа и его staging-таблицы.
-- GRANT USAGE ON WAREHOUSE <warehouse> TO ROLE <role>
-- GRANT USAGE ON DATABASE <database> TO ROLE <role>
-- GRANT USAGE ON SCHEMA <schema> TO ROLE <role>  (для каждой схемы)
-- GRANT SELECT ON TABLE <registry> TO ROLE <role>  (BATCHES и SCHEMAS или их представления)
-- GRANT SELECT ON TABLE <input> TO ROLE <role>  (все раскладки своего входа)
-- GRANT INSERT ON TABLE <input> TO ROLE <role>  (текущие раскладки своего входа)
-- GRANT SELECT, INSERT, DELETE ON TABLE STAGING.BLOCKS TO ROLE <role>
-- C — кандидаты, A — после сверки, L — последние состояния,
-- S — типизированный срез, D — дельта, E — защита пустой публикации.
-- Не удалять брошенные попытки по возрасту, особенно E.
CREATE TABLE IF NOT EXISTS STAGING.BLOCKS (
    entry VARCHAR NOT NULL,
    generation NUMBER(38,0) NOT NULL,
    attempt_id VARCHAR NOT NULL,
    phase VARCHAR NOT NULL,
    seq NUMBER(38,0) NOT NULL,
    k VARCHAR NOT NULL,        -- JSON-литерал id
    r VARCHAR NOT NULL,        -- целое или время UTC до наносекунд
    v NUMBER(38,0),            -- NULL для уже принятой пары
    sv NUMBER(38,0),
    p VARCHAR                  -- данные фазы, в S и D ячейки и строка для хеша
);

-- Проверка состава одной попытки до её очистки.
SELECT phase, v, sv, COUNT(*), COUNT(DISTINCT seq)
FROM STAGING.BLOCKS
WHERE entry = ? AND generation = ? AND attempt_id = ?
GROUP BY phase, v, sv;

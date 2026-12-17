-- Декларативный пролог конфигурации TypeQL Sync (README §1).
-- Строит только описания заданий: ни файлов, ни сети, ни доступа к ОС.
-- Неизвестные ключи и неверные сочетания параметров — ошибка, а не умолчание.

-- Все функции живут в закрытой таблице; наружу отдаётся только прокси,
-- который нельзя ни дополнить, ни подменить.
local sync = {}

local UNIT = "sync.unit"
local JOB = "sync.job"
local CONN = "sync.connection"
local TARGET = "sync.target"

local builder = {}
local BUILDER_MT = { __index = builder, __name = JOB, __metatable = JOB }

local function fail(fmt, ...)
    -- level 0: без позиции внутри этого пролога; текст самодостаточен,
    -- строку пользовательского файла добавляет traceback mlua.
    error(string.format(fmt, ...), 0)
end

local function is_int(v)
    return type(v) == "number" and v == v and v ~= math.huge and v ~= -math.huge
        and v == math.floor(v)
end

-- откуда растёт цепочка — для понятной диагностики без номеров строк
local function origin(b)
    local s = rawget(b, "source")
    if s == "postgres" then
        local what = rawget(b, "table") and ('table "' .. rawget(b, "table") .. '"')
            or "query"
        return string.format('postgres("%s"):%s', rawget(b, "connection"), what)
    elseif s == "kafka" then
        return string.format('kafka("%s"):topic("%s")',
            rawget(b, "connection"), rawget(b, "topic"))
    elseif s == "mongo" then
        return string.format('mongo("%s"):collection("%s", "%s")',
            rawget(b, "connection"), rawget(b, "database"), rawget(b, "collection"))
    elseif s == "connector" then
        return string.format('connector("%s")', rawget(b, "connection"))
    end
    return string.format('json("%s")', tostring(rawget(b, "path")))
end

local function check_name(what, v)
    if type(v) ~= "string" then
        fail("%s: ожидается строка, получено %s", what, type(v))
    end
    if v == "" or v:match("^%s*$") then
        fail("%s: пустое имя", what)
    end
    return v
end

local function check_opts(what, opts, allowed)
    if opts == nil then
        return {}
    end
    if type(opts) ~= "table" then
        fail("%s: ожидается таблица параметров, получено %s", what, type(opts))
    end
    local names = {}
    for n in pairs(allowed) do names[#names + 1] = n end
    table.sort(names)
    for k in pairs(opts) do
        if type(k) ~= "string" or not allowed[k] then
            fail("%s: неизвестный параметр %s, допустимы: %s",
                what, tostring(k), table.concat(names, ", "))
        end
    end
    return opts
end

-- единицы перекрытия ---------------------------------------------------------

local function unit(kind, n, what)
    if not is_int(n) or n < 0 then
        fail("%s: ожидается целое неотрицательное число, получено %s",
            what, tostring(n))
    end
    return setmetatable({ unit = kind, value = n }, { __name = UNIT, __metatable = UNIT })
end

function sync.seconds(n)
    return unit("seconds", n, "sync.seconds")
end

function sync.rows(n)
    return unit("rows", n, "sync.rows")
end

-- Час — та же временная шкала, что и секунды: sync.hours(1) == sync.seconds(3600).
-- Умножение проверяем до его выполнения, чтобы не получить тихое переполнение.
local HOUR = 3600
function sync.hours(n)
    if not is_int(n) or n < 0 then
        fail("sync.hours: ожидается целое неотрицательное число, получено %s", tostring(n))
    end
    if n > math.maxinteger // HOUR then
        fail("sync.hours: %s слишком велико", tostring(n))
    end
    return unit("seconds", n * HOUR, "sync.hours")
end

-- Размер в байтах: sync.mib(16) = 16 * 1024 * 1024. Без переполнения.
local MIB = 1024 * 1024
function sync.mib(n)
    if not is_int(n) or n <= 0 then
        fail("sync.mib: ожидается целое положительное число, получено %s", tostring(n))
    end
    if n > math.maxinteger // MIB then
        fail("sync.mib: %s слишком велико", tostring(n))
    end
    return n * MIB
end

local function check_overlap(what, v)
    if v == nil then
        return { unit = "number", value = 0 }
    end
    if type(v) == "number" then
        if not is_int(v) or v < 0 then
            fail("%s: overlap = %s, ожидается целое неотрицательное число "
                .. "или sync.seconds(n) / sync.rows(n)", what, tostring(v))
        end
        return { unit = "number", value = v }
    end
    if getmetatable(v) == UNIT then
        return { unit = rawget(v, "unit"), value = rawget(v, "value") }
    end
    fail("%s: overlap — число, sync.seconds(n), sync.hours(n) или sync.rows(n), получено %s",
        what, type(v))
end

-- параметры входа: поле чтения и режим ревизии ------------------------------

-- Новые параметры относятся к курсору и к генерации ревизии. Их поддерживают
-- только источники с произвольной выборкой полей: PostgreSQL и JSON Lines.
-- Для Kafka диапазон задают смещения, у MongoDB и своего API выборка иная.
local INPUT_SOURCES = { postgres = true, json = true }

local function check_input_source(b, name, what)
    if not INPUT_SOURCES[rawget(b, "source")] then
        fail("%s: %s поддержан только для PostgreSQL и JSON Lines (%s)",
            name, what, origin(b))
    end
end

-- `by` — имя одного выходного поля запроса, по умолчанию "revision".
local function check_by(b, name, v)
    if v == nil then
        return nil
    end
    if type(v) ~= "string" then
        fail("%s: by = %s, ожидается имя выходного поля строкой (%s)",
            name, type(v), origin(b))
    end
    check_name(name .. ": by", v)
    check_input_source(b, name, "by")
    return v
end

-- `revision = "batch"` — единственное допустимое значение: режим генерации
-- одной ревизии на поставку. Готовую ревизию задаёт сам запрос.
local function check_revision(b, name, v)
    if v == nil then
        return false
    end
    if v ~= "batch" then
        fail('%s: revision = %s, допустимо только "batch" — режим генерации '
            .. "ревизии поставки; готовую ревизию выбирает сам запрос (%s)",
            name, tostring(v), origin(b))
    end
    check_input_source(b, name, 'revision = "batch"')
    return true
end

-- цепочка задания ------------------------------------------------------------

local function new_job(spec)
    spec.kind = "job"
    return setmetatable(spec, BUILDER_MT)
end

-- каждый шаг возвращает копию: общий `pg:table("t")` можно безопасно переиспользовать
local function step(self, name)
    if getmetatable(self) ~= JOB then
        fail("%s: вызов не на задании; нужен метод через двоеточие, например "
            .. 'sync.postgres("shop"):table("orders"):%s()', name, name)
    end
    local t = {}
    for k, v in pairs(self) do t[k] = v end
    return setmetatable(t, BUILDER_MT)
end

-- Настройки, одноимённые с методами, хранятся под служебными ключами:
-- поле `batch` в самом задании перекрыло бы метод `batch` из __index.
local STORE = {
    batch = "_batch",
    versions = "_versions",
    to = "_to",
}

local function slot(field)
    return STORE[field] or field
end

local function once(b, field, name)
    if rawget(b, slot(field)) ~= nil then
        fail("%s: %s уже задан для %s", name, field, origin(b))
    end
end

-- Полное чтение: перекрытия и курсора нет, но режим ревизии применим.
function builder:full(opts)
    local b = step(self, "full")
    once(b, "mode", "full")
    opts = check_opts("full", opts, { revision = true, missing = true, max_missing_percent = true })
    b.mode = "full"
    b.batch_revision = check_revision(b, "full", opts.revision)
    local limit = opts.max_missing_percent
    if limit ~= nil then
        if not b.batch_revision or not is_int(limit) or limit < 0 or limit > 100 then
            error("full: max_missing_percent требует revision = 'batch' и целое число от 0 до 100", 2)
        end
        b.max_missing_percent = limit
    end
    if opts.missing ~= nil then
        if b.batch_revision or opts.missing ~= "keep" then
            error("full: missing = 'keep' допустимо только с готовой ревизией", 2)
        end
        b.keep_missing = true
    end
    return b
end

function builder:incremental(opts)
    local b = step(self, "incremental")
    once(b, "mode", "incremental")
    opts = check_opts("incremental", opts,
        { overlap = true, upper = true, by = true, revision = true })
    local upper = opts.upper
    if upper == nil then
        upper = "max"
    elseif upper ~= "max" and upper ~= "now" then
        fail('incremental: upper = %s, допустимы "max" и "now" (%s)',
            tostring(upper), origin(b))
    end
    local by = check_by(b, "incremental", opts.by)
    local batch_revision = check_revision(b, "incremental", opts.revision)
    -- В режиме генерации колонки revision на входе нет: читать по ней нельзя,
    -- а умолчание by = "revision" здесь неприменимо.
    if batch_revision then
        if by == nil then
            fail('incremental: revision = "batch" требует явный by из входных '
                .. "данных, например by = \"id\": колонки revision в источнике нет (%s)",
                origin(b))
        elseif by == "revision" then
            fail('incremental: by = "revision" несовместим с revision = "batch": '
                .. "ревизию назначает загрузчик (%s)", origin(b))
        end
    end
    b.mode = "incremental"
    b.overlap = check_overlap("incremental", opts.overlap)
    b.upper = upper
    b.by = by
    b.batch_revision = batch_revision
    return b
end

function builder:batch(opts)
    local b = step(self, "batch")
    once(b, "batch", "batch")
    if opts == nil then
        fail("batch: нужны read, write и/или bytes, например :batch{ read = 1000, "
            .. "write = 100000 } (%s)", origin(b))
    end
    opts = check_opts("batch", opts, { read = true, write = true, bytes = true })
    local out = {}
    for _, k in ipairs({ "read", "write", "bytes" }) do
        local v = opts[k]
        if v ~= nil then
            if not is_int(v) or v <= 0 then
                fail("batch: %s = %s, ожидается целое положительное число (%s)",
                    k, tostring(v), origin(b))
            end
            out[k] = v
        end
    end
    if out.read == nil and out.write == nil and out.bytes == nil then
        fail("batch: нужен хотя бы один из read, write и bytes (%s)", origin(b))
    end
    b._batch = out
    return b
end

-- назначение записи -----------------------------------------------------------

local function target(kind, conn, name)
    check_name("sync." .. kind, conn)
    check_name("sync." .. kind .. ": таблица", name)
    return setmetatable({ target = kind, connection = conn, table = name },
        { __name = TARGET, __metatable = TARGET })
end

function sync.snowflake(conn, name)
    return target("snowflake", conn, name)
end

function sync.clickhouse(conn, name)
    return target("clickhouse", conn, name)
end

function builder:to(dst)
    local b = step(self, "to")
    once(b, "to", "to")
    if getmetatable(dst) ~= TARGET then
        fail('to: ожидается sync.snowflake("conn", "SCHEMA.TABLE") или '
            .. 'sync.clickhouse("conn", "schema.table"), получено %s (%s)',
            type(dst), origin(b))
    end
    b._to = {
        target = rawget(dst, "target"),
        connection = rawget(dst, "connection"),
        table = rawget(dst, "table"),
    }
    return b
end

function builder:versions(opts)
    local b = step(self, "versions")
    once(b, "versions", "versions")
    if opts == nil then
        fail("versions: нужны match и/или unknown (%s)", origin(b))
    end
    opts = check_opts("versions", opts, { match = true, unknown = true })
    local m, u = opts.match, opts.unknown
    if m ~= nil and m ~= "latest" and m ~= "strict" then
        fail('versions: match = %s, допустимы "latest" и "strict" (%s)',
            tostring(m), origin(b))
    end
    if u ~= nil and u ~= "create" and u ~= "stop" then
        fail('versions: unknown = %s, допустимы "create" и "stop" (%s)',
            tostring(u), origin(b))
    end
    if m == nil and u == nil then
        fail("versions: нужен хотя бы один из match и unknown (%s)", origin(b))
    end
    b._versions = { match = m, unknown = u }
    return b
end

-- источники ------------------------------------------------------------------

local methods = { postgres = {}, kafka = {}, mongo = {} }

local function connection(kind, name)
    check_name("sync." .. kind, name)
    return setmetatable({ connection = name, kind = kind },
        { __index = methods[kind], __name = CONN, __metatable = CONN })
end

local function conn_of(self, kind, name)
    if getmetatable(self) ~= CONN or rawget(self, "kind") ~= kind then
        fail('%s: вызов не на подключении %s; нужно sync.%s("имя"):%s(...)',
            name, kind, kind, name)
    end
    return rawget(self, "connection")
end

function sync.postgres(name)
    return connection("postgres", name)
end

function sync.kafka(name)
    return connection("kafka", name)
end

function methods.postgres:table(name)
    local conn = conn_of(self, "postgres", "table")
    check_name("table", name)
    return new_job { source = "postgres", connection = conn, table = name }
end

function methods.postgres:query(sql)
    local conn = conn_of(self, "postgres", "query")
    check_name("query", sql)
    return new_job { source = "postgres", connection = conn, query = sql }
end

function methods.kafka:topic(name)
    local conn = conn_of(self, "kafka", "topic")
    check_name("topic", name)
    return new_job { source = "kafka", connection = conn, topic = name }
end

function sync.mongo(name)
    return connection("mongo", name)
end

function methods.mongo:collection(database, name)
    local conn = conn_of(self, "mongo", "collection")
    check_name("collection: база", database)
    check_name("collection", name)
    return new_job { source = "mongo", connection = conn, database = database, collection = name }
end

-- Произвольный API: тело читателя остаётся функцией Lua и вызывается
-- источником, а не при разборе конфигурации.
function sync.connector(name, fn)
    check_name("sync.connector", name)
    if type(fn) ~= "function" then
        fail("sync.connector: вторым параметром нужна функция function(api) ... end, "
            .. "получено %s", type(fn))
    end
    return new_job { source = "connector", connection = name, _callback = fn }
end

function sync.json(path)
    check_name("sync.json", path)
    return new_job { source = "json", path = path }
end

-- Неизвестное имя в `sync` — ошибка, а не тихий nil. Таблица только для чтения.
return setmetatable({}, {
    __index = function(_, k)
        local v = sync[k]
        if v == nil then
            fail("sync.%s: неизвестно; поддержаны postgres, kafka, mongo, connector, json, "
                .. "snowflake, clickhouse, seconds, hours, rows, mib",
                tostring(k))
        end
        return v
    end,
    __newindex = function()
        fail("таблица sync доступна только для чтения")
    end,
    __metatable = "sync",
})

-- Произвольный HTTP API как источник входа истории TypeQL.
--
--   TYPEQL_SYNC_SHOP=https://api.example.test/v1 \
--   TYPEQL_SYNC_SHOP_TOKEN=... \
--   cargo run --locked -- examples/api.lua raw.ORDERS --state ./api-state
--
-- Адрес и токен берутся из окружения по имени подключения `shop`.
-- В конфиге секретов нет. Тело читателя — обычная функция Lua: загрузчик
-- вызывает её при чтении, а не при разборе конфигурации.
--
-- Записи должны содержать `id` и `revision` с этими именами. Форму ветвей
-- задаёт api.contracts.json рядом с этим файлом (те же V1, V2 и Deleted,
-- что в sync.contracts.json).
--
-- Для произвольного API доступен только полный режим: :full() на каждом
-- запуске читает весь источник, а известные пары (id, revision) пропускаются
-- до выбора ветви. На ID допустимо одно состояние. Для фильтрованной
-- выгрузки с явными удалениями используйте :full { missing = "keep" }.

local function orders(api)
    local page = 1
    while true do
        -- api.read — размер страницы из :batch{ read = ... }.
        local rows = api:get("/orders", { page = page, limit = api.read })
        if #rows == 0 then break end
        -- Отсутствие свойства, api.null и ноль различаются при выборе ветви:
        -- чтобы передать явный null, присвойте полю api.null, а не nil.
        for _, row in ipairs(rows) do api:emit(row) end
        page = page + 1
    end
end

return {
    ["raw.ORDERS"] = sync.connector("shop", orders)
        :full()
        -- Блок закрывается по объёму: строки произвольного API бывают разными.
        :batch { read = 500, bytes = sync.mib(4) },
}

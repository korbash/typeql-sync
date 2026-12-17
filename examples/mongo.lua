-- Коллекция MongoDB как источник входа истории TypeQL.
--
--   TYPEQL_SYNC_SHOP='mongodb://127.0.0.1:27017/?replicaSet=rs0' \
--   cargo run --locked -- examples/mongo.lua raw.ORDERS --state ./mongo-state
--
-- Для согласованного снимка нужен replica set. Строка подключения берётся
-- из окружения по имени `shop`. Документы должны содержать поля `id` и
-- `revision` с этими именами. Остальная форма описана в mongo.contracts.json
-- (те же V1, V2 и Deleted, что в sync.contracts.json).

local shop = sync.mongo("shop")

return {
    -- Инкремент по `revision`: перекрытие в 2 секунды применимо к временно́му
    -- курсору. Для числовой ревизии берите расстояние числом, например 100.
    ["raw.ORDERS"] = shop:collection("shop", "orders")
        :incremental { overlap = sync.seconds(2) }
        :batch { read = 1000, write = 100000 },

    -- Один документ на ID. Удаление приходит явно с новой ревизией.
    ["raw.COUNTRIES"] = shop:collection("shop", "countries"):full(),
}

-- Синтетический полный снимок без исходной ревизии.
-- Если исчезло более 10% живых ID, опрос остановится до публикации.
-- Для намеренной очистки всех ключей требуется max_missing_percent = 100.
return {
    ["raw.PRICES"] = sync.json("prices.jsonl")
        :full { revision = "batch" }
        :batch { read = 2, write = 2 },
}

-- Синтетический полный снимок без исходной ревизии.
return {
    ["raw.PRICES"] = sync.json("prices.jsonl")
        :full { revision = "batch" }
        :batch { read = 2, write = 2 },
}

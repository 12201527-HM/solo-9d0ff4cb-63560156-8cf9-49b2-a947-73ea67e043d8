CREATE TABLE IF NOT EXISTS items (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10, 2) NOT NULL
);

INSERT INTO items (name, price)
SELECT 'item-' || g, round((random() * 100)::numeric, 2)
FROM generate_series(1, 20) AS g
WHERE NOT EXISTS (SELECT 1 FROM items);

-- 本表演示“手工常规 VACUUM”：关闭自动清理，旧行版本由 /items/vacuum
-- 入口回收（否则 autovacuum 会自动清掉，无法观察“旧版本为什么还留着”）。
ALTER TABLE items SET (autovacuum_enabled = false);

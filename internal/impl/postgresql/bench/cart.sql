-- PostgreSQL Benchmark - Cart Data: narrow rows, small payloads.
-- Run with psql variables, for example:
--   psql "$PG_DSN" -v rows=10000000 -v row_bytes=520 -f cart.sql
-- rows is the number of rows, row_bytes the size of the info column.
-- Prerequisites: Run create.sql first

INSERT INTO public.cart (user_id, product_id, quantity, price, info)
SELECT
    (n % 10000) + 1,
    (n % 1000) + 1,
    (n % 10) + 1,
    ((n % 1000) + 0.99)::decimal(10,2),
    rpad('', :row_bytes, 'cart ' || n || ' ')
FROM generate_series(1, :rows) AS n;

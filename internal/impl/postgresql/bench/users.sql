-- PostgreSQL Benchmark - Users Data: wide rows, one large text column.
-- Run with psql variables, for example:
--   psql "$PG_DSN" -v rows=150000 -v row_bytes=650000 -f users.sql
-- rows is the number of rows, row_bytes the size of the about column.
-- Prerequisites: Run create.sql first

INSERT INTO public.users (name, surname, about, email, date_of_birth, join_date, created_at, is_active, login_count, balance)
SELECT
    'user-' || n,
    'surname-' || n,
    rpad('', :row_bytes, 'This is about user ' || n || '. '),
    'user' || n || '@example.com',
    NOW() - (n % 10000 || ' days')::interval,
    NOW(),
    NOW(),
    (n % 2 = 0),
    n % 100,
    ((n % 1000) + (n % 100) / 100.0)::decimal(10,2)
FROM generate_series(1, :rows) AS n;

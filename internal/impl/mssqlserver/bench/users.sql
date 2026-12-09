-- MSSQL Server Benchmark - Users Data
-- Run by task bench:load, which passes the sqlcmd variables:
--   ROWS       rows to insert
--   ROW_BYTES  length of the about column, in characters
-- Prerequisites: create.sql

SET NOCOUNT ON;
USE testdb;
GO

DECLARE @total INT = $(ROWS);
DECLARE @bytes INT = $(ROW_BYTES);
DECLARE @batch INT = 10000;
DECLARE @current INT = 0;
PRINT CONCAT('Inserting ', @total, ' rows of ', @bytes, ' characters into dbo.users...');

WHILE @current < @total
BEGIN
    DECLARE @batch_end INT = @current + @batch;
    IF @batch_end > @total
        SET @batch_end = @total;

    WITH Numbers AS (
        SELECT TOP (@batch_end - @current)
            ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) + @current AS n
        FROM sys.all_objects a
        CROSS JOIN sys.all_objects b
    )
    INSERT INTO dbo.users WITH (TABLOCK) (name, surname, about, email, date_of_birth, join_date, created_at, is_active, login_count, balance)
    SELECT
        CONCAT('user-', n),                                        -- name
        CONCAT('surname-', n),                                     -- surname
        -- about: the sentence repeated to exactly @bytes characters. The cast
        -- to NVARCHAR(MAX) matters: REPLICATE of a shorter type stops at
        -- 8000 bytes.
        LEFT(REPLICATE(CAST(CONCAT('This is about user ', n, '. ') AS NVARCHAR(MAX)), @bytes / 20 + 1), @bytes),
        CONCAT('user', n, '@example.com'),                         -- email
        DATEADD(DAY, -n % 10000, GETDATE()),                       -- date_of_birth, spread over ~27 years
        SYSUTCDATETIME(),                                          -- join_date
        SYSUTCDATETIME(),                                          -- created_at
        CASE WHEN n % 2 = 0 THEN 1 ELSE 0 END,                     -- is_active alternating 1/0
        n % 100,                                                   -- login_count between 0-99
        CAST((n % 1000) + (n % 100) / 100.0 AS DECIMAL(10,2))      -- balance
    FROM Numbers;

    SET @current = @batch_end;
END

PRINT CONCAT('Inserted ', @current, ' rows into dbo.users');
GO

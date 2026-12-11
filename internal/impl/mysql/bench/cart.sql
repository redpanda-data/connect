-- MySQL Benchmark - Cart Data
-- Run by task bench:load, which then calls:
--   CALL _bench_insert_cart(<ROWS>, <ROW_BYTES>);
-- ROW_BYTES is the length of the info column, in characters (TEXT holds up
-- to 65,535 bytes).

DROP PROCEDURE IF EXISTS _bench_insert_cart;

DELIMITER //
CREATE PROCEDURE _bench_insert_cart(IN total INT, IN info_bytes INT)
BEGIN
  DECLARE done INT DEFAULT 0;
  DECLARE batch INT DEFAULT 10000;
  -- Each batch is one INSERT ... SELECT over a recursive CTE of batch rows.
  SET SESSION cte_max_recursion_depth = 10000;
  WHILE done < total DO
    SET batch = LEAST(10000, total - done);
    INSERT INTO cart (user_id, product_id, quantity, price, info)
    WITH RECURSIVE seq (n) AS (
      SELECT done + 1
      UNION ALL
      SELECT n + 1 FROM seq WHERE n < done + batch
    )
    SELECT
      (n % 10000) + 1,
      (n % 1000) + 1,
      (n % 10) + 1,
      ROUND((n % 1000) + 0.99, 2),
      -- The sentence repeated to exactly info_bytes characters.
      LEFT(REPEAT(CONCAT('cart ', n, ' '), CEIL(info_bytes / 7) + 1), info_bytes)
    FROM seq;
    SET done = done + batch;
  END WHILE;
END //
DELIMITER ;

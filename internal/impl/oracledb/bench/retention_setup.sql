-- Archive log retention setup for local CDC development.
-- Keeps archive logs available so LogMiner can read them.
-- Equivalent to: CONFIGURE RETENTION POLICY TO RECOVERY WINDOW OF 1 DAYS;
-- 20 GB holds the archived redo of one load at a bench scenario's default
-- size: 3M cart rows of 1 KB write about 9.4 GB of it.
ALTER SYSTEM SET DB_RECOVERY_FILE_DEST_SIZE = 20G SCOPE=BOTH;
ALTER SYSTEM SET ARCHIVE_LAG_TARGET = 60 SCOPE=BOTH;
EXIT;

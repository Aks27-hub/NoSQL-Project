-- =====================================================================
-- Hive pipeline, MALFORMED step: list WHICH records of one batch were
-- malformed (their record number in the whole input and their text).
-- runner.py runs it only for a batch whose malformed_count (from
-- ingest.hql) is > 0, so a batch without malformed records costs nothing
-- extra and ingest.hql stays a single pass.
--
-- Placeholders (runner.py fills them in):
--   __RAW_TABLE__        the batch file through regex 1, exactly as in ingest.hql
--   __LINES_TABLE__      the same batch file as whole lines
--   __INPUT_DIR__        directory holding the untouched batch file
--   __FIRST_RECORD_NO__  record number of the batch's first line
--   __MALFORMED_OUT__    local directory for the result (read by runner.py)
--   __LINE_REGEX__       regex 1 (common/access_line.regex), escaped for HiveQL
-- =====================================================================

USE __DB__;
SET hive.compute.query.using.stats=false;
SET hive.query.results.cache.enabled=false;

DROP TABLE IF EXISTS __RAW_TABLE__;
DROP TABLE IF EXISTS __LINES_TABLE__;

-- The SAME definition as in ingest.hql: same SerDe, same regex 1, same
-- file. So a line is malformed here exactly when ingest.hql counted it as
-- malformed (all columns NULL, host IS NULL).
CREATE EXTERNAL TABLE __RAW_TABLE__ (
    host      STRING,
    ts_raw    STRING,
    dd        STRING,
    mon       STRING,
    yyyy      STRING,
    hh        STRING,
    mi        STRING,
    ss        STRING,
    tz        STRING,
    request   STRING,
    status    STRING,
    bytes     STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex' = '__LINE_REGEX__')
STORED AS TEXTFILE
LOCATION '__INPUT_DIR__';

-- The same file read as whole lines. (?s)(.*) matches every line,
-- including empty ones, so there is one row per line.
CREATE EXTERNAL TABLE __LINES_TABLE__ (line STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex' = '(?s)(.*)')
STORED AS TEXTFILE
LOCATION '__INPUT_DIR__';

-- Number the lines in file order (byte position order) and keep those at
-- the byte positions where regex 1 did not match. Both tables read the
-- same file, so BLOCK__OFFSET__INSIDE__FILE (the byte position at which a
-- line starts) identifies the same line in both.
-- The text is written base64-encoded (UTF-8): a malformed line may hold
-- tabs or control characters that would break the tab-separated output.
INSERT OVERWRITE LOCAL DIRECTORY '__MALFORMED_OUT__'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT
    __FIRST_RECORD_NO__ + n.line_in_batch - 1   AS record_no,
    base64(encode(n.line, 'UTF-8'))            AS line_b64
FROM (
    SELECT
        BLOCK__OFFSET__INSIDE__FILE AS line_offset,
        line,
        ROW_NUMBER() OVER (ORDER BY BLOCK__OFFSET__INSIDE__FILE) AS line_in_batch
    FROM __LINES_TABLE__
) n
JOIN (
    SELECT BLOCK__OFFSET__INSIDE__FILE AS line_offset
    FROM __RAW_TABLE__
    WHERE host IS NULL
) bad
  ON bad.line_offset = n.line_offset;

DROP TABLE __RAW_TABLE__;
DROP TABLE __LINES_TABLE__;

-- =====================================================================
-- Pig pipeline, MALFORMED step: list WHICH records of one batch were
-- malformed (their record number in the whole input and their text).
-- runner.py runs it only for a batch whose malformed_count (from
-- ingest.pig) is > 0, so a batch without malformed records costs nothing
-- extra and ingest.pig stays unchanged.
--
-- Parameters (runner.py passes them in a -param_file):
--   BATCH_FILE        the raw batch file, exactly as in ingest.pig
--   FIRST_RECORD_NO   record number of the batch's first line
--   OUTPUT_DIR        where the list is written for runner.py to read
-- Placeholder (runner.py fills it from common/access_line.regex):
--   __LINE_REGEX__    regex 1, the whole log line
-- =====================================================================

-- The SAME load and the SAME regex test as ingest.pig, so a line is
-- listed here exactly when ingest.pig counted it as malformed.
raw = LOAD '$BATCH_FILE' USING TextLoader() AS (line:chararray);

-- RANK without a BY field numbers the lines 1, 2, 3, ... in input (file)
-- order, so rank_raw is the line's position in the batch.
ranked = RANK raw;

bad = FILTER ranked BY REGEX_EXTRACT_ALL(line, '__LINE_REGEX__') IS NULL;

listed = FOREACH bad GENERATE
    (long)'$FIRST_RECORD_NO' + rank_raw - 1L AS record_no,
    line                                     AS line;

-- JSON escapes tabs, quotes and control characters inside the line
STORE listed INTO '$OUTPUT_DIR/malformed' USING JsonStorage();

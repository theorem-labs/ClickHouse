#!/usr/bin/env bash
# Tags: no-parallel-replicas
# Tag no-parallel-replicas: the replicas read the table with their own snapshots.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# With `enable_shared_storage_snapshot_in_query`, the two reads of `events` in one query use one snapshot also
# when they run in the body of a `SQL SECURITY DEFINER` view, in a refresh of a refreshable materialized view
# and in the query of a materialized view. `SharedStorageSnapshotReused` counts the reads that get the
# snapshot that the query already took.

condition="(_part, _part_offset) IN (SELECT _part, _part_offset FROM events WHERE user_id = 2)"
definer_user="u_definer_${CLICKHOUSE_DATABASE}"
reader_user="u_reader_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -nm --query "
DROP USER IF EXISTS $definer_user, $reader_user;
CREATE TABLE events (user_id UInt32, value UInt32) ENGINE = MergeTree ORDER BY user_id;
INSERT INTO events VALUES (1, 100);
INSERT INTO events VALUES (2, 200);

CREATE USER $definer_user IDENTIFIED WITH no_password;
CREATE USER $reader_user IDENTIFIED WITH no_password;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.events TO $definer_user;
-- The definer sees only the rows of user 2: the shared snapshot must not lift its row policy.
CREATE ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events USING user_id = 2 TO $definer_user;
CREATE ROW POLICY p_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events USING 1 TO ALL EXCEPT $definer_user;

CREATE VIEW v_definer DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT count() FROM events WHERE $condition;
CREATE VIEW v_definer_all DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT count() FROM events;
CREATE VIEW v_definer_rows DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT _part, _part_offset FROM events;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.v_definer TO $definer_user;
CREATE VIEW v_invoker_over_definer SQL SECURITY INVOKER AS SELECT * FROM v_definer;
CREATE VIEW v_definer_over_definer DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT * FROM v_definer;
-- The reader may read only this view, not the table under it.
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.v_definer_over_definer TO $reader_user;
"

# One snapshot, two identities: the invoker reads both rows, the definer only the row its policy allows.
echo "Rows the invoker and the definer see in one query: $($CLICKHOUSE_CLIENT --enable_shared_storage_snapshot_in_query 1 --query "SELECT (SELECT count() FROM events), (SELECT * FROM v_definer_all)")"
echo "The reader reads the table: $($CLICKHOUSE_CLIENT --user "$reader_user" --query "SELECT count() FROM events" 2>&1 | grep -q ACCESS_DENIED && echo ACCESS_DENIED)"

# read_view <log_comment> <sharing> <query> [client arguments...]
function read_view()
{
    local log_comment=$1 sharing=$2 query=$3
    shift 3
    echo "$log_comment: $($CLICKHOUSE_CLIENT "$@" --log_comment "$log_comment" --enable_shared_storage_snapshot_in_query "$sharing" --query "$query")"
}

read_view definer_shared 1 "SELECT * FROM v_definer"
read_view definer_not_shared 0 "SELECT * FROM v_definer"
read_view invoker_over_definer_shared 1 "SELECT * FROM v_invoker_over_definer"
read_view definer_over_definer_shared 1 "SELECT * FROM v_definer_over_definer"
read_view reader_shared 1 "SELECT * FROM v_definer_over_definer" --user "$reader_user"
read_view reader_not_shared 0 "SELECT * FROM v_definer_over_definer" --user "$reader_user"
read_view around_definer_shared 1 "SELECT count() FROM events WHERE (_part, _part_offset) IN (SELECT * FROM v_definer_rows)"
read_view around_definer_not_shared 0 "SELECT count() FROM events WHERE (_part, _part_offset) IN (SELECT * FROM v_definer_rows)"

# Two refreshes of each view. The second refresh must take a new snapshot and see the new row.
$CLICKHOUSE_CLIENT -nm --query "
CREATE TABLE rmv_dst (sharing UInt8, c UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW rmv_shared REFRESH AFTER 1 YEAR APPEND TO rmv_dst
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT 1 AS sharing, count() AS c FROM events WHERE $condition SETTINGS enable_shared_storage_snapshot_in_query = 1;
CREATE MATERIALIZED VIEW rmv_not_shared REFRESH AFTER 1 YEAR APPEND TO rmv_dst
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT 0 AS sharing, count() AS c FROM events WHERE $condition SETTINGS enable_shared_storage_snapshot_in_query = 0;
SYSTEM WAIT VIEW rmv_shared;
SYSTEM WAIT VIEW rmv_not_shared;
INSERT INTO events VALUES (2, 300);
SYSTEM REFRESH VIEW rmv_shared;
SYSTEM WAIT VIEW rmv_shared;
SYSTEM REFRESH VIEW rmv_not_shared;
SYSTEM WAIT VIEW rmv_not_shared;
SELECT 'Refreshes', sharing, groupArray(c) FROM (SELECT * FROM rmv_dst ORDER BY c) GROUP BY sharing ORDER BY sharing DESC;
"

# The query of a materialized view runs for the inserted block.
$CLICKHOUSE_CLIENT -nm --query "
CREATE TABLE src (x UInt8) ENGINE = Null;
CREATE TABLE mv_dst (c UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE MATERIALIZED VIEW mv TO mv_dst DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT (SELECT count() FROM events WHERE $condition) AS c FROM src;
"
# Not an asynchronous insert: its flush would run the view in a query of its own, logged in another database.
$CLICKHOUSE_CLIENT --log_comment insert_triggered_shared --async_insert 0 --enable_shared_storage_snapshot_in_query 1 --query "INSERT INTO src VALUES (1)"
$CLICKHOUSE_CLIENT --log_comment insert_triggered_not_shared --async_insert 0 --enable_shared_storage_snapshot_in_query 0 --query "INSERT INTO src VALUES (1)"
$CLICKHOUSE_CLIENT --query "SELECT 'Insert-triggered', groupArray(c) FROM mv_dst"

$CLICKHOUSE_CLIENT -nm --query "
SYSTEM FLUSH LOGS query_log;

-- A definer view logs its inner query as its own row with the same log_comment, so take the maximum over the rows.
SELECT log_comment, max(ProfileEvents['SharedStorageSnapshotReused'] > 0)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('definer_shared', 'definer_not_shared', 'invoker_over_definer_shared', 'definer_over_definer_shared',
                        'reader_shared', 'reader_not_shared', 'around_definer_shared', 'around_definer_not_shared',
                        'insert_triggered_shared', 'insert_triggered_not_shared')
GROUP BY log_comment
ORDER BY log_comment;

-- The refreshes are logged as internal INSERT queries into the target table.
SELECT 'Refreshes reusing a snapshot', countIf(ProfileEvents['SharedStorageSnapshotReused'] > 0), count()
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND is_internal = 1 AND type = 'QueryFinish'
    AND query LIKE '%INSERT INTO ${CLICKHOUSE_DATABASE}.rmv_dst%';
"

# SYNC: a view dropped without it still names its definer until the server removes it, and DROP USER would fail.
$CLICKHOUSE_CLIENT -nm --query "
DROP VIEW mv SYNC;
DROP TABLE mv_dst SYNC;
DROP TABLE src SYNC;
DROP VIEW rmv_shared SYNC;
DROP VIEW rmv_not_shared SYNC;
DROP TABLE rmv_dst SYNC;
DROP VIEW v_definer_over_definer SYNC;
DROP VIEW v_invoker_over_definer SYNC;
DROP VIEW v_definer_rows SYNC;
DROP VIEW v_definer_all SYNC;
DROP VIEW v_definer SYNC;
DROP ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events;
DROP ROW POLICY p_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events;
DROP USER $definer_user, $reader_user;
DROP TABLE events SYNC;
"

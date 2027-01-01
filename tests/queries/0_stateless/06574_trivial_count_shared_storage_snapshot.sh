#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-parallel-replicas
# no-parallel: uses a server-wide failpoint that pauses the next lookup of column defaultness stats in the server.
# no-fasttest: tests that enable a fail point run alone, and they are kept out of the fast test.
# no-parallel-replicas: the replicas read the table with their own snapshots.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `enable_shared_storage_snapshot_in_query`, the two scalar subqueries read one storage snapshot of the table.
# The first one answers `count() WHERE x != 0` from the defaultness stats of the parts of the snapshot, and pauses in
# their lookup while a row is inserted. The second one answers `count()` by the trivial count, which must count the
# parts of the same snapshot, not the active parts, also through an `Alias` of the table. Without sharing, the second
# subquery takes a snapshot of its own, after the insert.

FAILPOINT="mt_column_defaultness_stats_pause_after_parts_snapshot"
TABLE="t_trivial_count_shared_storage_snapshot"
ALIAS="t_trivial_count_shared_storage_snapshot_alias"
OUTPUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_${TABLE}.out"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $ALIAS SYNC" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE SYNC" 2>/dev/null || true
    rm -f "$OUTPUT"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS $ALIAS SYNC;
    DROP TABLE IF EXISTS $TABLE SYNC;
    CREATE TABLE $TABLE (x UInt32) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS ratio_of_defaults_for_sparse_serialization = 0.9, compute_exact_num_defaults_for_sparse_columns = 1;
    CREATE TABLE $ALIAS ENGINE = Alias('$TABLE');
"

# count_around_insert <sharing> <table of the trivial count>
function count_around_insert()
{
    local sharing=$1 counted=$2

    $CLICKHOUSE_CLIENT --query "
        TRUNCATE TABLE $TABLE;
        INSERT INTO $TABLE VALUES (1), (2);
        SYSTEM ENABLE FAILPOINT $FAILPOINT;
    "

    $CLICKHOUSE_CLIENT --query "
        SELECT (SELECT count() FROM $TABLE WHERE x != 0), (SELECT count() FROM $counted)
        SETTINGS enable_shared_storage_snapshot_in_query = $sharing, optimize_trivial_count_query = 1,
            optimize_trivial_count_with_sparsity_filter = 1, enable_analyzer = 1, enable_parallel_replicas = 0,
            make_distributed_plan = 0, empty_result_for_aggregation_by_empty_set = 0
    " > "$OUTPUT" &

    # The settings above make the query reach the lookup of the defaultness stats, the timeout only turns
    # a regression of that into a failure instead of a hang.
    timeout 120 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"
    $CLICKHOUSE_CLIENT --query "INSERT INTO $TABLE VALUES (3)"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT"
    wait

    local name=table
    [ "$counted" = "$ALIAS" ] && name=alias
    echo "snapshot sharing $sharing, count of the $name: $(cat "$OUTPUT")"
}

count_around_insert 1 "$TABLE"
count_around_insert 1 "$ALIAS"
count_around_insert 0 "$TABLE"
count_around_insert 0 "$ALIAS"

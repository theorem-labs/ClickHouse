#!/usr/bin/env bash
# Tags: long, no-parallel, no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The last snapshot of `events` that a query takes waits in the artificial delay while `$change` changes
# `events`. All reads of `events` in the query use one snapshot only if it is shared: then the query returns 1,
# otherwise 0.
condition="(_part, _part_offset) IN (SELECT _part, _part_offset FROM events WHERE user_id = 2)"

# What changes `events` in the delay of the last snapshot: a merge of its parts. A test function can set it with `local`.
change="OPTIMIZE TABLE events FINAL"

# The artificial delay before each snapshot of `events`, in seconds. The change must finish inside one delay.
delay=3
injecting='Injecting {}ms artificial delay before taking storage snapshot'
finished='Finished {}ms artificial delay before taking storage snapshot'
out="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_race.out"

definer_user="u_definer_${CLICKHOUSE_DATABASE}"
reader_user="u_reader_${CLICKHOUSE_DATABASE}"

# Two parts in `events`. The table itself stays: views read it, and the grants and the row policy name it.
function create_events()
{
    $CLICKHOUSE_CLIENT -nm --query "
    CREATE TABLE IF NOT EXISTS events
    (
        user_id UInt32,
        value UInt32
    ) ENGINE = MergeTree()
    ORDER BY user_id
    -- The exact number of defaults of each column in each part, for a count with a sparsity filter.
    SETTINGS ratio_of_defaults_for_sparse_serialization = 0.9, compute_exact_num_defaults_for_sparse_columns = 1;

    TRUNCATE TABLE events;
    INSERT INTO events VALUES (1, 100);
    INSERT INTO events VALUES (2, 200);
    "
}

function now()
{
    $CLICKHOUSE_CLIENT --query "SELECT now64(6)"
}

# count_log <start> <message format string>
# Prints the number of messages with this format string that the logger of `events` wrote since <start>.
function count_log()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SYSTEM FLUSH LOGS text_log"
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time_microseconds >= '$1' AND logger_name LIKE '${CLICKHOUSE_DATABASE}.events (%' AND message_format_string = '$2' SETTINGS max_rows_to_read = 0"
}

# count_snapshots <query> [client arguments...]
# Prints the number of snapshots of `events` that the query takes.
function count_snapshots()
{
    local query=$1 && shift
    local start
    start=$(now)
    $CLICKHOUSE_CLIENT -nm "$@" --merge_tree_storage_snapshot_sleep_ms=1 --query "$query" > /dev/null
    count_log "$start" "$injecting"
}

# race <snapshots> <query> [client arguments...]
# Runs the query with the artificial delay before each snapshot of `events`. While its last snapshot, number
# <snapshots>, waits in the delay, runs `$change`. Prints what the query printed, or "missed" if the change
# did not finish inside that delay: then the result does not show whether the snapshot is shared.
function race()
{
    local snapshots=$1 && shift
    local query=$1 && shift
    local start
    start=$(now)

    $CLICKHOUSE_CLIENT -nm "$@" --merge_tree_storage_snapshot_sleep_ms=$((delay * 1000)) --query "$query" > "$out" 2>&1 &
    local pid=$!

    local in_window=0
    for _ in $(seq 1 $(((snapshots + 1) * delay * 10))); do
        if [ "$(count_log "$start" "$injecting")" -ge "$snapshots" ]; then
            in_window=1
            break
        fi
        sleep 0.1
    done

    if [ $in_window -eq 1 ]; then
        $CLICKHOUSE_CLIENT --query "$change"
        # The last snapshot is taken after its delay: the change is in the window only if that delay did not finish.
        if [ "$(count_log "$start" "$finished")" -ge "$snapshots" ]; then
            in_window=0
        fi
    fi

    wait $pid
    if [ $in_window -eq 1 ]; then
        cat "$out"
    else
        echo "missed"
    fi
}

# expect <name> <query> [client arguments...]
# Prints the result of the query from the first run in which the change lands in the delay of its last snapshot.
function expect()
{
    local name=$1 && shift
    local snapshots result
    create_events
    snapshots=$(count_snapshots "$@")
    for _ in {1..10}; do
        create_events
        result=$(race "$snapshots" "$@")
        if [ "$result" != "missed" ]; then
            echo "$name: $result"
            return
        fi
    done
    echo "$name: the change missed the delay in all 10 runs ($snapshots snapshots)"
}

function test_direct()
{
    expect "With snapshot sharing enabled" "SELECT count() FROM events WHERE $condition" --enable_shared_storage_snapshot_in_query=1
    expect "With snapshot sharing disabled" "SELECT count() FROM events WHERE $condition" --enable_shared_storage_snapshot_in_query=0
}

function setup_views()
{
    create_events
    $CLICKHOUSE_CLIENT -nm --query "
    DROP USER IF EXISTS $definer_user, $reader_user;
    CREATE USER $definer_user IDENTIFIED WITH no_password;
    CREATE USER $reader_user IDENTIFIED WITH no_password;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.events TO $definer_user;
    -- The definer sees only the rows of user 2: the shared snapshot must not lift its row policy.
    CREATE ROW POLICY OR REPLACE p_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events USING user_id = 2 TO $definer_user;
    -- Every other user sees all rows (and does not hit throw_on_unmatched_row_policies).
    CREATE ROW POLICY OR REPLACE p_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events USING 1 TO ALL EXCEPT $definer_user;

    CREATE VIEW v_definer DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT count() FROM events WHERE $condition;
    CREATE VIEW v_definer_all DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT count() FROM events;
    CREATE VIEW v_definer_rows DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT _part, _part_offset FROM events;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.v_definer TO $definer_user;
    CREATE VIEW v_invoker_over_definer SQL SECURITY INVOKER AS SELECT * FROM v_definer;
    CREATE VIEW v_definer_over_definer DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT * FROM v_definer;
    -- The reader may read only this view, not the table under it.
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.v_definer_over_definer TO $reader_user;
    "
}

function test_views()
{
    setup_views

    # One snapshot, two identities: the query reads both rows, the definer reads only the row its policy allows.
    echo "Rows the invoker and the definer see in one query: $($CLICKHOUSE_CLIENT --enable_shared_storage_snapshot_in_query=1 --query "SELECT (SELECT count() FROM events), (SELECT * FROM v_definer_all)")"
    echo "The reader reads the table: $($CLICKHOUSE_CLIENT --user "$reader_user" --query "SELECT count() FROM events" 2>&1 | grep -q ACCESS_DENIED && echo ACCESS_DENIED)"

    expect "DEFINER view, snapshot sharing enabled" "SELECT * FROM v_definer" --enable_shared_storage_snapshot_in_query=1
    expect "DEFINER view, snapshot sharing disabled" "SELECT * FROM v_definer" --enable_shared_storage_snapshot_in_query=0
    local sharing state
    for sharing in 1 0; do
        state=$([ "$sharing" -eq 1 ] && echo enabled || echo disabled)
        expect "INVOKER view over a DEFINER view, snapshot sharing $state" "SELECT * FROM v_invoker_over_definer" --enable_shared_storage_snapshot_in_query=$sharing
        expect "DEFINER view over a DEFINER view, snapshot sharing $state" "SELECT * FROM v_definer_over_definer" --enable_shared_storage_snapshot_in_query=$sharing
        expect "Restricted reader of a DEFINER view, snapshot sharing $state" "SELECT * FROM v_definer_over_definer" --user "$reader_user" --enable_shared_storage_snapshot_in_query=$sharing
    done

    # One read of `events` in the query, the other in the body of a DEFINER view.
    local around="SELECT count() FROM events WHERE (_part, _part_offset) IN (SELECT * FROM v_definer_rows)"
    expect "A read in the query and a read in a DEFINER view, snapshot sharing enabled" "$around" --enable_shared_storage_snapshot_in_query=1
    expect "A read in the query and a read in a DEFINER view, snapshot sharing disabled" "$around" --enable_shared_storage_snapshot_in_query=0

    # SYNC: a view dropped without it still names its definer until the server removes it, and DROP USER would fail.
    $CLICKHOUSE_CLIENT -nm --query "
    DROP VIEW v_definer_over_definer SYNC;
    DROP VIEW v_invoker_over_definer SYNC;
    DROP VIEW v_definer_rows SYNC;
    DROP VIEW v_definer_all SYNC;
    DROP VIEW v_definer SYNC;
    DROP ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events;
    DROP ROW POLICY p_all_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events;
    DROP USER $definer_user, $reader_user;
    "
}

# refresh_twice <sharing>
# Two refreshes of one view, each while `events` merges. The second one must see the row inserted after the first.
function refresh_twice()
{
    local sharing=$1

    $CLICKHOUSE_CLIENT -nm --query "
    DROP VIEW IF EXISTS rmv;
    CREATE MATERIALIZED VIEW rmv REFRESH AFTER 1 YEAR APPEND (t DateTime64(6), c UInt64) ENGINE = MergeTree ORDER BY t EMPTY
    DEFINER = CURRENT_USER SQL SECURITY DEFINER
    AS SELECT now64(6) AS t, count() AS c FROM events WHERE $condition
    SETTINGS enable_shared_storage_snapshot_in_query = $sharing, merge_tree_storage_snapshot_sleep_ms = $((delay * 1000));
    "

    local refresh="SYSTEM REFRESH VIEW rmv; SYSTEM WAIT VIEW rmv; SELECT argMax(c, t) FROM rmv"
    local snapshots first second
    snapshots=$(count_snapshots "$refresh")
    first=$(race "$snapshots" "$refresh")
    $CLICKHOUSE_CLIENT --query "INSERT INTO events VALUES (2, 300)"
    second=$(race "$snapshots" "$refresh")
    echo "$first $second"
}

function test_refresh()
{
    local sharing name result
    for sharing in 1 0; do
        name="Two refreshes, snapshot sharing $([ "$sharing" -eq 1 ] && echo enabled || echo disabled)"
        for _ in {1..10}; do
            create_events
            result=$(refresh_twice "$sharing")
            if [[ "$result" != *missed* ]]; then
                break
            fi
        done
        echo "$name: $result"
    done

    $CLICKHOUSE_CLIENT --query "DROP VIEW rmv"
}

function test_insert_triggered_view()
{
    $CLICKHOUSE_CLIENT -nm --query "
    DROP TABLE IF EXISTS src;
    DROP TABLE IF EXISTS dst;
    CREATE TABLE src (x UInt8) ENGINE = Null;
    CREATE TABLE dst (t DateTime64(6), c UInt64) ENGINE = MergeTree ORDER BY t;
    CREATE MATERIALIZED VIEW mv TO dst DEFINER = CURRENT_USER SQL SECURITY DEFINER
    AS SELECT now64(6) AS t, (SELECT count() FROM events WHERE $condition) AS c FROM src;
    "

    local insert="INSERT INTO src VALUES (1); SELECT argMax(c, t) FROM dst"
    expect "Insert-triggered DEFINER view, snapshot sharing enabled" "$insert" --enable_shared_storage_snapshot_in_query=1
    expect "Insert-triggered DEFINER view, snapshot sharing disabled" "$insert" --enable_shared_storage_snapshot_in_query=0

    $CLICKHOUSE_CLIENT -nm --query "
    DROP VIEW mv;
    DROP TABLE dst;
    DROP TABLE src;
    "
}

# Counts answered from the metadata of the parts must count the rows of the same snapshot as the other reads:
# `count()` without a filter (the trivial count), and `count()` with a filter that splits the rows of a column
# into defaults and non-defaults (from `num_defaults`). The first scalar subquery reads the rows, then a row is
# inserted in the delay of the last snapshot, which the count takes: a check of a read against a count has this order.
function test_counts()
{
    local change="INSERT INTO events VALUES (3, 300)"
    local counts=(--optimize_trivial_count_query=1 --optimize_trivial_count_with_sparsity_filter=1)
    local read="(SELECT count() FROM events WHERE value >= 100)"
    # Named, because a view's column name must not depend on how its subqueries are numbered.
    local trivial="SELECT $read = (SELECT count() FROM events) AS same"
    local sparsity="SELECT $read = (SELECT count() FROM events WHERE value != 0) AS same"

    $CLICKHOUSE_CLIENT --query "CREATE VIEW v_count DEFINER = CURRENT_USER SQL SECURITY DEFINER AS $trivial"

    local sharing state
    for sharing in 1 0; do
        state=$([ "$sharing" -eq 1 ] && echo enabled || echo disabled)
        expect "Trivial count, snapshot sharing $state" "$trivial" --enable_shared_storage_snapshot_in_query=$sharing "${counts[@]}"
        expect "Trivial count in a DEFINER view, snapshot sharing $state" "SELECT * FROM v_count" --enable_shared_storage_snapshot_in_query=$sharing "${counts[@]}"
        expect "Count with a sparsity filter, snapshot sharing $state" "$sparsity" --enable_shared_storage_snapshot_in_query=$sharing "${counts[@]}"
    done

    $CLICKHOUSE_CLIENT --query "DROP VIEW v_count SYNC"
}

test_direct
test_views
test_refresh
test_insert_triggered_view
test_counts

$CLICKHOUSE_CLIENT --query "DROP TABLE events"
rm -f "$out"

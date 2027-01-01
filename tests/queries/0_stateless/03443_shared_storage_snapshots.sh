#!/usr/bin/env bash
# Tags: long, no-parallel, no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The second read of `events` waits in the artificial delay while `OPTIMIZE` merges its two parts.
# Both reads take the same snapshot only if it is shared: then the query returns 1, otherwise 0.
condition="(_part, _part_offset) IN (SELECT _part, _part_offset FROM events WHERE user_id = 2)"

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
    ORDER BY user_id;

    TRUNCATE TABLE events;
    INSERT INTO events VALUES (1, 100);
    INSERT INTO events VALUES (2, 200);
    "
}

# race <delay> <query> [client arguments...]
# Runs the query in the background, merges the parts of `events` while its second read of `events` waits
# in the artificial delay, and prints what the query printed.
function race()
{
    local delay=$1 && shift
    local query=$1 && shift

    local client_args=( "$@" )
    client_args+=( "--merge_tree_storage_snapshot_sleep_ms=$((delay*1000))" )

    local start
    start=$($CLICKHOUSE_CLIENT --query "SELECT now64(6)")

    $CLICKHOUSE_CLIENT -nm "${client_args[@]}" --query "$query" &
    PID=$!

    local found_delay=0
    for _ in $( seq 1 $(((delay+1)*10)) ); do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SYSTEM FLUSH LOGS text_log"
        # We need to wait until the second read will enter MergeTreeData::getStorageSnapshot(), and then before the artificial delay finishes inject OPTIMIZE
        if [[ $(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time_microseconds >= '$start' AND logger_name LIKE '${CLICKHOUSE_DATABASE}.events (%' AND message_format_string = 'Injecting {}ms artificial delay before taking storage snapshot' SETTINGS max_rows_to_read = 0") -ge 2 ]]; then
            found_delay=1
            break
        fi
        sleep 0.1
    done
    if [ $found_delay -eq 0 ]; then
        wait $PID
        echo "No delay has been injected"
        return
    fi

    $CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE events FINAL"

    # This will print the result of the query (depends on whether snapshot had been shared or not)
    wait $PID
}

# expect <name> <expected> <delay> <query> [client arguments...]
function expect()
{
    local name=$1 && shift
    local expected=$1 && shift
    local delay=$1 && shift

    local result
    for _ in {1..10}; do
        create_events
        result=$(race "$delay" "$@")
        if [ "$result" = "$expected" ]; then
            echo "$name: $result"
            return
        fi
    done

    echo "$name: all iterations has been failed. Last result: $result"
}

function test_snapshot_shared()
{
    expect "With snapshot sharing enabled" 1 1 "SELECT count() FROM events WHERE $condition" --enable_shared_storage_snapshot_in_query=1
}

function test_snapshot_not_shared()
{
    # NOTE: when snapshot should not be shared, the test is sensitive to the merge_tree_storage_snapshot_sleep_ms
    expect "With snapshot sharing disabled" 0 7 "SELECT count() FROM events WHERE $condition" --enable_shared_storage_snapshot_in_query=0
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

    CREATE VIEW v_definer DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT count() FROM events WHERE $condition;
    CREATE VIEW v_definer_all DEFINER = $definer_user SQL SECURITY DEFINER AS SELECT count() FROM events;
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

    echo "Rows the definer sees: $($CLICKHOUSE_CLIENT --query "SELECT * FROM v_definer_all")"
    echo "The reader reads the table: $($CLICKHOUSE_CLIENT --user "$reader_user" --query "SELECT count() FROM events" 2>&1 | grep -c ACCESS_DENIED) ACCESS_DENIED"

    expect "DEFINER view, snapshot sharing enabled" 1 1 "SELECT * FROM v_definer" --enable_shared_storage_snapshot_in_query=1
    expect "DEFINER view, snapshot sharing disabled" 0 7 "SELECT * FROM v_definer" --enable_shared_storage_snapshot_in_query=0
    expect "INVOKER view over a DEFINER view, snapshot sharing enabled" 1 1 "SELECT * FROM v_invoker_over_definer" --enable_shared_storage_snapshot_in_query=1
    expect "DEFINER view over a DEFINER view, snapshot sharing enabled" 1 1 "SELECT * FROM v_definer_over_definer" --enable_shared_storage_snapshot_in_query=1
    expect "Restricted reader of a DEFINER view, snapshot sharing enabled" 1 1 "SELECT * FROM v_definer_over_definer" --user "$reader_user" --enable_shared_storage_snapshot_in_query=1

    $CLICKHOUSE_CLIENT -nm --query "
    DROP VIEW v_definer_over_definer;
    DROP VIEW v_invoker_over_definer;
    DROP VIEW v_definer_all;
    DROP VIEW v_definer;
    DROP ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${CLICKHOUSE_DATABASE}.events;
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
    SETTINGS enable_shared_storage_snapshot_in_query = $sharing, merge_tree_storage_snapshot_sleep_ms = $((sharing ? 1000 : 7000));
    "

    local delay=$((sharing ? 1 : 7))
    local refresh="SYSTEM REFRESH VIEW rmv; SYSTEM WAIT VIEW rmv; SELECT argMax(c, t) FROM rmv"
    local first second
    first=$(race "$delay" "$refresh")
    $CLICKHOUSE_CLIENT --query "INSERT INTO events VALUES (2, 300)"
    second=$(race "$delay" "$refresh")
    echo "$first $second"
}

function test_refresh()
{
    local result
    for _ in {1..10}; do
        create_events
        result=$(refresh_twice 1)
        if [ "$result" = "1 2" ]; then
            echo "Two refreshes, snapshot sharing enabled: $result"
            break
        fi
    done
    if [ "$result" != "1 2" ]; then
        echo "Two refreshes, snapshot sharing enabled: all iterations has been failed. Last result: $result"
    fi

    for _ in {1..10}; do
        create_events
        result=$(refresh_twice 0)
        if [ "$result" = "0 0" ]; then
            echo "Two refreshes, snapshot sharing disabled: $result"
            break
        fi
    done
    if [ "$result" != "0 0" ]; then
        echo "Two refreshes, snapshot sharing disabled: all iterations has been failed. Last result: $result"
    fi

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
    expect "Insert-triggered DEFINER view, snapshot sharing enabled" 1 1 "$insert" --enable_shared_storage_snapshot_in_query=1
    expect "Insert-triggered DEFINER view, snapshot sharing disabled" 0 7 "$insert" --enable_shared_storage_snapshot_in_query=0

    $CLICKHOUSE_CLIENT -nm --query "
    DROP VIEW mv;
    DROP TABLE dst;
    DROP TABLE src;
    "
}

test_snapshot_shared
test_snapshot_not_shared
test_views
test_refresh
test_insert_triggered_view

$CLICKHOUSE_CLIENT --query "DROP TABLE events"

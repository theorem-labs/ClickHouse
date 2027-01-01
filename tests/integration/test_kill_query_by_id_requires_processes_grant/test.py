import time
import uuid
from contextlib import contextmanager

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

# Every instance gets a copy of the production `config.xml`, which sets the element explicitly, so
# `node_off` removes it to run at the compatibility default an upgraded deployment has.
node_on = cluster.add_instance(
    "node_on", main_configs=["configs/kill_query_by_id_requires_processes_grant.xml"]
)
node_off = cluster.add_instance(
    "node_off",
    main_configs=["configs/kill_query_by_id_requires_processes_grant_absent.xml"],
)

# Runs until it is cancelled: `sleep` is called once per one-row block.
LONG_QUERY = "SELECT sleep(0.1) FROM numbers(100000) SETTINGS max_block_size = 1, max_rows_to_read = 0"

# The statements `KILL QUERY` answers without reading `system.processes` when the setting is off.
CONDITIONS = ["query_id = '{}'", "'{}' = query_id"]


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()

        for node in (node_on, node_off):
            node.query(
                # No `SELECT` on `system.processes`.
                "CREATE USER probe IDENTIFIED WITH plaintext_password BY 'x';"
                "GRANT SELECT ON system.numbers TO probe;"
                # `SELECT` on some columns of `system.processes`, but not on the ones `KILL QUERY` reads.
                "CREATE USER partial IDENTIFIED WITH plaintext_password BY 'x';"
                "GRANT SELECT ON system.numbers, SELECT(user, elapsed) ON system.processes TO partial;"
                # `SELECT` on `system.processes`, so `KILL QUERY` takes the ordinary path either way.
                "CREATE USER reader IDENTIFIED WITH plaintext_password BY 'x';"
                "GRANT SELECT ON system.numbers, SELECT ON system.processes TO reader;"
            )

        yield cluster

    finally:
        cluster.shutdown()


# Read as `default`, which can read `system.processes` whatever the users under test can.
def running(node, query_id):
    return int(
        node.query(
            f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'"
        )
    )


def wait_running(node, query_id):
    for _ in range(150):
        if running(node, query_id) == 1:
            return True
        time.sleep(0.2)
    return False


@contextmanager
def victim(node, user):
    """A query of `user` in a client of its own, as another client logged in as the same user runs it."""
    query_id = f"victim_{uuid.uuid4().hex}"
    request = node.get_query_request(
        LONG_QUERY,
        user=user,
        password="x",
        query_id=query_id,
        timeout=300,
        ignore_error=True,
    )
    try:
        assert wait_running(node, query_id), f"{query_id} never started"
        yield query_id
    finally:
        try:
            if running(node, query_id):
                node.query(f"KILL QUERY WHERE query_id = '{query_id}' SYNC")
        finally:
            request.get_answer_and_error()


def kill_as(node, user, condition, query_id):
    # `SYNC`: a `KILL` that cancels the victim returns only after it has stopped.
    sql = f"KILL QUERY WHERE {condition.format(query_id)} SYNC"
    return node.query_and_get_answer_with_error(sql, user=user, password="x")


@pytest.mark.parametrize("condition", CONDITIONS)
@pytest.mark.parametrize("user", ["probe", "partial"])
def test_query_by_id_not_cancelled_without_grant_when_enabled(user, condition):
    with victim(node_on, user) as query_id:
        answer, error = kill_as(node_on, user, condition, query_id)
        assert answer == ""
        assert "ACCESS_DENIED" in error
        assert "SELECT ON system.processes" in error
        assert running(node_on, query_id) == 1


@pytest.mark.parametrize("condition", CONDITIONS)
@pytest.mark.parametrize("user", ["probe", "partial"])
def test_query_by_id_cancelled_without_grant_at_default_settings(user, condition):
    with victim(node_off, user) as query_id:
        answer, error = kill_as(node_off, user, condition, query_id)
        assert error == ""
        assert answer.split("\t")[0] == "finished"
        assert running(node_off, query_id) == 0


@pytest.mark.parametrize("node", [node_on, node_off], ids=lambda node: node.name)
def test_query_by_id_cancelled_with_grant(node):
    with victim(node, "reader") as query_id:
        answer, error = kill_as(node, "reader", CONDITIONS[0], query_id)
        assert error == ""
        assert answer.split("\t")[0] == "finished"
        assert running(node, query_id) == 0

import sys

import pytest
from fastapi.testclient import TestClient

from conftest import make_line, send, wait_until
from dashboard.server import BrokerProcesses, create_app


def sleeper(broker_id):
    """Stands in for a broker process in tests."""
    return [sys.executable, "-c", "import time; time.sleep(60)"]


@pytest.fixture
def processes(tmp_path):
    procs = BrokerProcesses(command=sleeper, log_dir=tmp_path)
    yield procs
    procs.kill_all()


def test_cluster_reports_every_broker_and_null_for_a_dead_one(cluster):
    send(cluster.client(), make_line(0))
    cluster.stop(3)
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        data = client.get("/cluster").json()
    assert data["partitions"] == ["login", "search", "upload"]
    assert data["controls"] is False
    assert data["brokers"]["3"] is None
    login = data["brokers"]["1"]["partitions"]["login"]
    assert (login["role"], login["length"], login["commit_index"]) == ("leader", 1, 0)


def test_page_is_served():
    with TestClient(create_app(brokers={})) as client:
        reply = client.get("/")
    assert reply.status_code == 200
    assert "<title>Distributed Log Pipeline</title>" in reply.text


def test_buttons_need_brokers_started_by_the_dashboard():
    with TestClient(create_app(brokers={1: "http://127.0.0.1:1"})) as client:
        assert client.post("/brokers/1/kill").status_code == 409


def test_dashboard_starts_kills_and_restarts_brokers(processes):
    with TestClient(create_app(brokers={1: "http://127.0.0.1:1", 2: "http://127.0.0.1:2", 3: "http://127.0.0.1:3"},
                               processes=processes)) as client:
        assert all(processes.is_running(b) for b in (1, 2, 3))
        assert client.get("/cluster").json()["controls"] is True
        assert client.post("/brokers/2/kill").json() == {"broker": 2, "running": False}
        assert not processes.is_running(2)
        assert client.post("/brokers/2/restart").json() == {"broker": 2, "running": True}
        assert processes.is_running(2)
        assert processes.processes[2].args[-1] == "--rejoin"  # it lost its log, and must say so
        assert processes.processes[1].args[-1] != "--rejoin"
        assert client.post("/brokers/9/kill").status_code == 404
    assert not any(processes.is_running(b) for b in (1, 2, 3))


def test_restart_of_a_running_broker_keeps_it(processes):
    processes.start(1)
    first = processes.processes[1]
    processes.start(1)
    assert processes.processes[1] is first
    wait_until(lambda: processes.is_running(1))


def chaos_of(cluster):
    return {b: cluster.apps[b].state.chaos.settings() for b in cluster.brokers}


def test_cut_off_blocks_both_directions_and_heal_undoes_it(cluster):
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        reply = client.post("/chaos/cut-off/2").json()
        assert reply["brokers"]["2"] == {"blocked": [1, 3], "drop_rate": 0.0, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []}
        assert chaos_of(cluster) == {
            1: {"blocked": [2], "drop_rate": 0.0, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []},
            2: {"blocked": [1, 3], "drop_rate": 0.0, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []},
            3: {"blocked": [2], "drop_rate": 0.0, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []},
        }
        client.post("/chaos/cut-off/3")  # adds to what broker 1 already blocks
        assert chaos_of(cluster)[1] == {"blocked": [2, 3], "drop_rate": 0.0, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []}
        client.post("/chaos/heal")
        assert all(c == {"blocked": [], "drop_rate": 0.0, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []} for c in chaos_of(cluster).values())


def test_drop_rate_is_set_on_every_broker_and_skips_dead_ones(cluster):
    cluster.stop(3)
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        reply = client.post("/chaos/drop", json={"rate": 0.3}).json()
        assert reply["brokers"]["3"] is None
        assert client.post("/chaos/drop", json={"rate": 2}).status_code == 422
        assert client.post("/chaos/cut-off/9").status_code == 404
    assert [cluster.apps[b].state.chaos.drop_rate for b in (1, 2)] == [0.3, 0.3]


def test_delay_is_set_on_every_broker(cluster):
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        reply = client.post("/chaos/delay", json={"rate": 0.3, "max_delay": 60}).json()
        assert reply["brokers"]["1"]["delay_rate"] == 0.3
        assert client.post("/chaos/delay", json={"rate": 0.3, "max_delay": 9999}).status_code == 422
        assert all((c["delay_rate"], c["max_delay"]) == (0.3, 60) for c in chaos_of(cluster).values())
        client.post("/chaos/heal")
    assert all(c["delay_rate"] == 0 for c in chaos_of(cluster).values())


def test_chaos_test_needs_the_brokers_started_by_the_dashboard():
    with TestClient(create_app(brokers={1: "http://127.0.0.1:1"})) as client:
        assert client.get("/cluster").json()["storm"]["phase"] == "idle"
        assert client.post("/chaos/storm/start").status_code == 409
        assert client.post("/chaos/storm/stop").status_code == 409


def test_chaos_test_starts_once_and_stops_on_request(processes):
    brokers = {1: "http://127.0.0.1:1", 2: "http://127.0.0.1:2", 3: "http://127.0.0.1:3"}
    with TestClient(create_app(brokers=brokers, processes=processes)) as client:
        assert client.post("/chaos/storm/start").json()["phase"] == "chaos"
        assert client.post("/chaos/storm/start").status_code == 409
        assert client.post("/chaos/storm/stop").json()["phase"] == "stopped"
        assert client.get("/cluster").json()["storm"]["result"].startswith("Stopped early")


def test_cluster_reports_whether_each_process_runs(processes):
    with TestClient(create_app(brokers={1: "http://127.0.0.1:1", 2: "http://127.0.0.1:2", 3: "http://127.0.0.1:3"},
                               processes=processes)) as client:
        client.post("/brokers/3/kill")
        data = client.get("/cluster").json()
    # No broker answers here, so 1 and 2 are running but unreachable, and 3 is stopped.
    assert data["processes"] == {"1": "running", "2": "running", "3": "stopped"}
    assert data["brokers"] == {"1": None, "2": None, "3": None}


def test_processes_are_unknown_without_controls(cluster):
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        assert client.get("/cluster").json()["processes"] is None


def test_reconnect_undoes_one_cut_off_and_keeps_the_rest(cluster):
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        client.post("/chaos/cut-off/2")
        client.post("/chaos/cut-off/3")
        assert client.get("/cluster").json()["cut_off"] == [2, 3]
        client.post("/chaos/drop", json={"rate": 0.1})
        reply = client.post("/chaos/reconnect/2").json()
        assert reply["brokers"]["2"] == {"blocked": [3], "drop_rate": 0.1, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []}  # 3 is still cut off
        assert client.get("/cluster").json()["cut_off"] == [3]
        assert client.post("/chaos/reconnect/9").status_code == 404
    assert chaos_of(cluster) == {
        1: {"blocked": [3], "drop_rate": 0.1, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []},
        2: {"blocked": [3], "drop_rate": 0.1, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []},
        3: {"blocked": [1, 2], "drop_rate": 0.1, "delay_rate": 0.0, "max_delay": 0.0, "no_reply": []},
    }


def test_producers_come_from_their_status_files(tmp_path):
    from producer.producer import ProducerFiles

    ProducerFiles(tmp_path / "producers", "login").write_status({"service": "login", "acked": 7, "waiting": 2})
    with TestClient(create_app(brokers={}, data_dir=tmp_path)) as client:
        data = client.get("/cluster").json()
    assert data["producers"]["login"]["acked"] == 7
    assert data["producers"]["login"]["stale"] is False
    assert data["producers"]["search"] is None


def test_pause_and_resume_write_the_producers_command_file(tmp_path):
    from producer.producer import ProducerFiles

    with TestClient(create_app(brokers={}, data_dir=tmp_path)) as client:
        assert client.post("/producers/login/pause").json() == {"service": "login", "paused": True}
        assert ProducerFiles(tmp_path / "producers", "login").read_control() == {"paused": True}
        assert client.post("/producers/login/resume").json() == {"service": "login", "paused": False}
        assert client.post("/producers/billing/pause").status_code == 404
    assert ProducerFiles(tmp_path / "producers", "login").read_control() == {"paused": False}


def test_events_endpoint_has_more_than_the_latest_30(tmp_path):
    with TestClient(create_app(brokers={}, data_dir=tmp_path)) as client:
        for _ in range(40):
            client.post("/producers/login/pause")
        assert len(client.get("/cluster").json()["events"]) == 30
        events = client.get("/events").json()
        assert len(events) == 40
        assert [e["id"] for e in events] == list(range(40, 0, -1))  # newest first, IDs only go up


def test_button_presses_show_in_the_timeline(cluster, tmp_path):
    with TestClient(create_app(brokers=cluster.brokers, data_dir=tmp_path)) as client:
        client.post("/chaos/cut-off/2")
        client.post("/chaos/heal")
        client.post("/producers/login/pause")
        actions = [e["text"] for e in client.get("/cluster").json()["events"] if e["kind"] == "action"]
    assert actions == ["paused the login producer", "healed the network", "cut off broker 2"]


def test_timeline_notices_a_crash_and_the_takeover(cluster, tmp_path):
    with TestClient(create_app(brokers=cluster.brokers, data_dir=tmp_path, watch_every=0.05)) as client:
        def texts():
            return [e["text"] for e in client.get("/cluster").json()["events"]]

        wait_until(lambda: "broker 1 became login leader (epoch 1)" in texts(), message="the first look")
        cluster.stop(1)
        wait_until(lambda: "broker 1 stopped" in texts(), message="the crash to be noticed")
        wait_until(lambda: any(t.startswith("broker 2 became login leader") for t in texts()),
                   message="the takeover to be noticed")
        assert len(client.get("/cluster").json()["events"]) <= 30


def links_of(cluster):
    return {b: (c["blocked"], c["no_reply"]) for b, c in chaos_of(cluster).items()}


def test_one_way_breaks_and_cut_links_set_each_brokers_side(cluster):
    with TestClient(create_app(brokers=cluster.brokers)) as client:
        # Deaf: what broker 2 sends arrives but the replies are lost, and nothing reaches it.
        assert client.post("/chaos/one-way/2", json={"direction": "deaf"}).status_code == 200
        assert links_of(cluster) == {1: ([2], []), 2: ([], [1, 3]), 3: ([2], [])}
        assert client.get("/cluster").json()["one_way"] == {"2": "deaf"}
        # Mute: broker 2 hears everything, but nothing it sends (replies included) gets out.
        client.post("/chaos/one-way/2", json={"direction": "mute"})
        assert links_of(cluster) == {1: ([], [2]), 2: ([1, 3], []), 3: ([], [2])}
        client.post("/chaos/reconnect/2")
        # A cut link: brokers 1 and 3 can't reach each other; both still reach broker 2.
        assert client.post("/chaos/cut-link", json={"brokers": [1, 3]}).status_code == 200
        assert links_of(cluster) == {1: ([3], []), 2: ([], []), 3: ([1], [])}
        assert client.get("/cluster").json()["cut_links"] == [[1, 3]]
        assert client.post("/chaos/cut-link", json={"brokers": [1, 1]}).status_code == 400
        assert client.post("/chaos/one-way/2", json={"direction": "sideways"}).status_code == 422
        client.post("/chaos/heal")
        assert links_of(cluster) == {1: ([], []), 2: ([], []), 3: ([], [])}


def test_unknown_chaos_test_is_404(processes):
    brokers = {1: "http://127.0.0.1:1", 2: "http://127.0.0.1:2", 3: "http://127.0.0.1:3"}
    with TestClient(create_app(brokers=brokers, processes=processes)) as client:
        assert client.post("/chaos/storm/start", json={"scenario": "meteor"}).status_code == 404
        assert client.post("/chaos/storm/start", json={"scenario": "partitions"}).json()["title"] == "Shifting partitions"
        client.post("/chaos/storm/stop")


def test_archive_check_compares_the_archive_files_with_the_cluster(cluster, tmp_path):
    from consumers.archive import Archive
    from producer.producer import Producer

    producer = Producer("login", cluster.client())
    producer.add([make_line(n) for n in range(5)])
    assert producer.flush() is True
    with TestClient(create_app(brokers=cluster.brokers, data_dir=tmp_path)) as client:
        check = client.app.state.storm.ops.check_archive
        assert client.portal.call(check) is None  # no archive yet
        archive = Archive(cluster.client(), tmp_path / "archive")
        def archived_all():
            archive.poll()
            return archive.consumer.offsets["login"] == 5
        wait_until(archived_all, message="the archive to read every line")
        assert client.portal.call(check) == []
        with archive.path("login").open("a") as f:  # the same line written again
            f.write(archive.path("login").read_text().splitlines()[-1] + "\n")
        assert client.portal.call(check) == ["the login archive holds line login-4 twice"]

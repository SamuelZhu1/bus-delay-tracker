import urllib.request

from busdelay import metrics


def test_healthz_follows_the_loop_heartbeat(monkeypatch):
    metrics.serve(port=19100)
    monkeypatch.setattr(metrics, "_last_beat", 0.0)
    try:
        urllib.request.urlopen("http://127.0.0.1:19100/healthz")
        assert False, "expected 503 before the first beat"
    except urllib.error.HTTPError as e:
        assert e.code == 503
    metrics.beat()
    assert urllib.request.urlopen("http://127.0.0.1:19100/healthz").status == 200
    body = urllib.request.urlopen("http://127.0.0.1:19100/metrics").read().decode()
    assert "positions_ingested_total" in body


def test_stalled_loop_is_unhealthy(monkeypatch):
    monkeypatch.setattr(metrics, "_last_beat", 1.0)
    assert not metrics.healthy()

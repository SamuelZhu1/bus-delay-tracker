"""dbt models on a simulated lake (pytest -m analytics; needs the analytics extras).

The SQL in fct_prediction_error must give the same answer as the streaming code it replaces:
for every arrival, the arrival writer's Redis lookup of what TransLink predicted 5 and 10
minutes earlier."""
import os
import subprocess
import sys
from pathlib import Path

import fakeredis
import pytest

from busdelay.batch import ground_truth
from busdelay.feed import parse_predictions, read_recording
from busdelay.messages import Prediction
from busdelay.predictions import prediction_made_before, record

pytestmark = pytest.mark.analytics
duckdb = pytest.importorskip("duckdb")
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def built(sim_day, tmp_path_factory):
    work = tmp_path_factory.mktemp("dbt")
    lake = work / "lake"
    subprocess.run([sys.executable, str(ROOT / "scripts" / "make_lake_fixture.py"), str(Path(sim_day["recording"]).parent),
                    "--out", str(lake)], check=True)
    env = dict(os.environ, LAKE_DIR=str(lake), DUCKDB_PATH=str(work / "t.duckdb"))
    proc = subprocess.run(["dbt", "build", "--profiles-dir", ".", "--target-path", str(work / "target")],
                          cwd=ROOT / "analytics", env=env, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stdout[-4000:]
    return work / "t.duckdb"


def test_prediction_error_matches_the_arrival_writer(sim_day, built):
    r = fakeredis.FakeRedis()
    for _, _, trips_pb in read_recording(sim_day["recording"]):
        for d in parse_predictions(trips_pb) if trips_pb else []:
            d.pop("v")
            record(r, Prediction(**d))
    expected = {}
    for a in ground_truth(sim_day["recording"], sim_day["gtfs"])["arrivals"].values():
        errs = []
        for lead in (300, 600):
            p = prediction_made_before(r, a.trip_id, a.stop_seq, a.actual_ts - lead)
            errs.append(None if p is None else a.actual_ts - p)
        expected[a.arrival_id] = tuple(errs)

    con = duckdb.connect(str(built), read_only=True)
    got = {aid: (e5, e10) for aid, e5, e10 in con.execute("select arrival_id, error_5m_s, error_10m_s from fct_prediction_error").fetchall()}
    assert len(got) == len(expected)
    assert got == expected
    assert sum(1 for e5, _ in got.values() if e5 is not None) > 0.5 * len(got)


def test_incremental_run_matches_full_refresh(built, tmp_path):
    # A second, incremental build over the same lake must not change any row.
    con = duckdb.connect(str(built), read_only=True)
    before = con.execute("select count(*), sum(error_5m_s), sum(delay_s) from fct_prediction_error").fetchone()
    con.close()
    env = dict(os.environ, DUCKDB_PATH=str(built), LAKE_DIR=str(built.parent / "lake"))
    proc = subprocess.run(["dbt", "build", "--profiles-dir", ".", "--target-path", str(tmp_path / "target")],
                          cwd=ROOT / "analytics", env=env, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stdout[-4000:]
    con = duckdb.connect(str(built), read_only=True)
    assert con.execute("select count(*), sum(error_5m_s), sum(delay_s) from fct_prediction_error").fetchone() == before

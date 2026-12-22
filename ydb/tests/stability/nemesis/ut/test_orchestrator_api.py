from unittest.mock import Mock

from flask import Flask

from ydb.tests.stability.nemesis.routers import orchestrator_router as router


def test_stability_client_can_start_stop_and_collect_problems(monkeypatch):
    scheduler = Mock()
    scheduler.status.side_effect = [{"running": True}, {"running": False}]
    scheduler.running.return_value = False
    monkeypatch.setattr(router, "nemesis_scheduler", scheduler)
    problem = {"kind": "stuck_fault", "target": "node:1:h1"}
    store = Mock(dropped=0)
    store.snapshot.return_value = [problem]
    store.counts_by_kind.return_value = {"stuck_fault": 1}
    monkeypatch.setattr(router, "chaos_problems", store)
    app = Flask(__name__)
    app.register_blueprint(router.blueprint)
    client = app.test_client()

    for action, running in (("start", True), ("stop", False)):
        response = client.post(f"/api/scheduler/{action}", json={})
        assert response.status_code == 200
        assert response.json["status"] == "ok" and response.json["scheduler"]["running"] is running
    scheduler.start.assert_called_once_with()
    scheduler.stop.assert_called_once_with()
    scheduler.set_profile.assert_not_called()
    report = client.get("/api/problems")
    assert report.status_code == 200
    assert report.json["count"] == 1 and report.json["problems"] == [problem]

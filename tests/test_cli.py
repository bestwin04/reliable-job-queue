import json
import sys
from jobqueue.cli import main


def test_enqueue_stats_roundtrip(tmp_path, capsys):
    db = str(tmp_path / "j.db")
    assert main(["--db", db, "enqueue", "email", '{"a":1}', "--priority", "2"]) == 0
    capsys.readouterr()
    assert main(["--db", db, "stats"]) == 0
    assert json.loads(capsys.readouterr().out)["pending"] == 1

def test_bad_json_payload(tmp_path):
    assert main(["--db", str(tmp_path / "j.db"), "enqueue", "x", "{bad"]) == 2

def test_work_with_handler_module(tmp_path, capsys, monkeypatch):
    (tmp_path / "myhandlers.py").write_text("HANDLERS = {'echo': lambda p: p}\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    db = str(tmp_path / "j.db")
    main(["--db", db, "enqueue", "echo", "5"])
    capsys.readouterr()
    assert main(["--db", db, "work", "myhandlers:HANDLERS"]) == 0
    assert "processed 1" in capsys.readouterr().out

def test_work_bad_module(tmp_path):
    assert main(["--db", str(tmp_path / "j.db"), "work", "nope_mod:H"]) == 2

def test_requeue_non_dead(tmp_path):
    db = str(tmp_path / "j.db")
    main(["--db", db, "enqueue", "x"])
    assert main(["--db", db, "requeue", "1"]) == 2

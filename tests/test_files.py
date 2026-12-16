"""Report files are replaced whole or not at all."""

import json

import pytest

from kloudkart.files import write_json_atomic, write_text_atomic


def test_writes_and_creates_folder(tmp_path):
    p = write_text_atomic(tmp_path / "a" / "b.md", "hello\n")
    assert p.read_text(encoding="utf-8") == "hello\n"


def test_failed_write_keeps_old_file_and_leaves_no_temp(tmp_path):
    target = tmp_path / "report.json"
    write_json_atomic(target, {"total": 1})

    class Unserialisable:
        def __str__(self):
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        write_json_atomic(target, {"total": Unserialisable()})
    assert json.loads(target.read_text()) == {"total": 1}
    assert [p.name for p in tmp_path.iterdir()] == ["report.json"]


def test_failure_during_write_leaves_no_temp(tmp_path, monkeypatch):
    target = tmp_path / "report.md"
    target.write_text("old")
    monkeypatch.setattr("os.replace", lambda *a: (_ for _ in ()).throw(OSError("disk")))
    with pytest.raises(OSError):
        write_text_atomic(target, "new")
    assert target.read_text() == "old"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["report.md"]

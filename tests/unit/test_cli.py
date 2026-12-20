"""The CLI exposes every planned subcommand; unbuilt ones say which phase adds them."""

import pytest

from ingest.cli import main


def test_help_lists_every_subcommand(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0
    out = capsys.readouterr().out
    for name in ("db", "blobs", "index", "corpus", "inbox", "replay", "demo"):
        assert name in out


def test_unbuilt_command_names_its_phase(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["demo"])
    assert exc.value.code == 2
    assert "phase 9" in capsys.readouterr().err

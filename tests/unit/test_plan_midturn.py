"""작업 중에 써 넣은 말과 백그라운드 알림 턴에서는 계획을 새로 세우지 않는다.

UserPromptSubmit 이 그 메시지마다 다시 발동한다. 그때 계획 파일을 지우면 첫 요청의 계획이 턴 중간에 사라진다.
"""

from __future__ import annotations

import io
import json
from pathlib import Path

import pytest

from slack_cli_agent.guard import plan_start as ps
from slack_cli_agent.prompt.sections import MIDTURN_MESSAGE_TITLE

MIDTURN = MIDTURN_MESSAGE_TITLE + "\n[13:52:28 태일 김]\n끝에 표도 붙여 줘"
NOTIFICATION = "<task-notification>\n<task-id>a1</task-id>\n</task-notification>"


@pytest.fixture
def 계획_켬(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ps.PLAN_GATE_ENV, "1")
    monkeypatch.delenv(ps.PLAN_SYNC_ENV, raising=False)


@pytest.mark.usefixtures("계획_켬")
@pytest.mark.parametrize("prompt", [MIDTURN, NOTIFICATION])
def test_계획_파일을_지우지_않고_계획을_띄우지_않는다(tmp_path: Path, prompt: str) -> None:
    transcript = str(tmp_path / "s.jsonl")
    ps.plan_path(transcript).write_text('{"status": "done"}', encoding="utf-8")
    spawned: list[object] = []
    data = {"transcript_path": transcript, "prompt": prompt}
    assert ps.start(data, spawn=lambda *a, **k: spawned.append(a)) == "midturn"
    assert spawned == []
    assert ps.plan_path(transcript).read_text(encoding="utf-8") == '{"status": "done"}'


@pytest.mark.usefixtures("계획_켬")
def test_보통_요청은_계획을_띄운다(tmp_path: Path) -> None:
    transcript = str(tmp_path / "s.jsonl")
    assert ps.start({"transcript_path": transcript, "prompt": "보통 요청"}, spawn=lambda *a, **k: None) == "started"


@pytest.mark.usefixtures("계획_켬")
def test_훅은_작업_중_말에_안내를_다시_내지_않는다(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    monkeypatch.setattr(ps, "_ledger_context", lambda data: "장부 안내")
    data = {"transcript_path": str(tmp_path / "s.jsonl"), "prompt": MIDTURN}
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(data)))
    ps.main(["plan_start"])
    assert capsys.readouterr().out == ""


def test_복사한_작업_중_말_제목이_원본과_같다() -> None:
    assert ps.MIDTURN_MESSAGE_TITLE == MIDTURN_MESSAGE_TITLE

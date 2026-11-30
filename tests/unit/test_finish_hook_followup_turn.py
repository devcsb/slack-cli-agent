"""백그라운드 작업 알림으로 CLI 가 연 후속 턴에서 Stop 훅이 무엇을 보고 무엇을 건너뛰는지."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any, ClassVar

import pytest

from slack_cli_agent.guard import finish_hook
from slack_cli_agent.guard.finish_review import StopDecision, task_notification_row

NOTICE = "<task-notification>\n<task-id>b1</task-id>\n<status>completed</status>\n</task-notification>"


def _user(text: str, uuid: str, **extra: object) -> dict:
    return {"type": "user", "uuid": uuid, "message": {"role": "user", "content": text}, **extra}


def _assistant(text: str, uuid: str) -> dict:
    return {
        "type": "assistant", "uuid": uuid,
        "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
    }


def _notice(uuid: str = "n1", **extra: object) -> dict:
    return _user(NOTICE, uuid, origin={"kind": "task-notification"}, **extra)


class Test알림_턴_감지:
    def test_알림이_마지막_입력이면_그_행을_낸다(self) -> None:
        rows = [_user("질문", "q1"), _assistant("착수", "a1"), _notice(), _assistant("결과", "a2")]
        assert task_notification_row(rows) is rows[2]

    def test_알림_뒤에_훅_피드백이_끼어도_알림_턴이다(self) -> None:
        rows = [_user("질문", "q1"), _notice(), _assistant("결과", "a2"), _user("Stop hook feedback:\n고쳐라", "f1")]
        assert task_notification_row(rows) is rows[1]

    def test_메타로_기록된_알림도_알림_턴이다(self) -> None:
        rows = [_user("질문", "q1"), _notice(isMeta=True), _assistant("결과", "a2")]
        assert task_notification_row(rows) is rows[1]

    def test_origin_만_있어도_알림_턴이다(self) -> None:
        rows = [_user("질문", "q1"), _user("완료", "n1", origin={"kind": "task-notification"})]
        assert task_notification_row(rows) is rows[1]

    def test_알림_뒤_사람_입력이면_보통_턴이다(self) -> None:
        rows = [_user("질문", "q1"), _notice(), _assistant("결과", "a2"), _user("다음", "q2")]
        assert task_notification_row(rows) is None

    def test_보통_턴은_알림_턴이_아니다(self) -> None:
        assert task_notification_row([_user("질문", "q1"), _assistant("답", "a1")]) is None


class _Verifier:
    made: ClassVar[list[dict[str, Any]]] = []

    def __init__(self, **kwargs: Any) -> None:
        _Verifier.made.append(kwargs)
        self.status = "not_run"
        self.elapsed = 0.0


def _run(monkeypatch, tmp_path: Path, rows: list[dict]) -> dict[str, Any]:
    transcript = tmp_path / "t.jsonl"
    transcript.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    seen: dict[str, Any] = {"calls": []}

    def decide(turn, **kwargs):
        seen["turn"] = turn
        seen.update(kwargs)
        return StopDecision(action="allow")

    def called(name: str):
        def record(*_a: Any, **_k: Any) -> None:
            seen["calls"].append(name)
        return record

    monkeypatch.setenv("TURN_TIER", "owner")
    monkeypatch.setenv("SCA_FINISH_VERIFY", "1")
    monkeypatch.setenv("TURN_DEADLINE", "1")
    _Verifier.made = []
    monkeypatch.setattr(finish_hook, "ModelClaimVerifier", _Verifier)
    monkeypatch.setattr(finish_hook, "decide", decide)
    monkeypatch.setattr(finish_hook.Precompute, "start", classmethod(lambda cls, *_a, **_k: None))
    for name in ("_run_plan_check", "_run_plan_output_check", "_spawn_left_judge", "_record_ledger"):
        monkeypatch.setattr(finish_hook, name, called(name))
    monkeypatch.setattr(finish_hook.pending_ledger, "read", lambda *_a: ("이전 항목",))
    payload = {"session_id": "s", "transcript_path": str(transcript), "last_assistant_message": "결과"}
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    finish_hook.main(["x"])
    return seen


FOLLOWUP = [_user("질문", "q1"), _assistant("착수", "a1"), _notice("n1"), _assistant("결과", "a2")]
NORMAL = [_user("질문", "q1"), _assistant("답", "a1")]


class Test후속_턴의_판정:
    def test_계획_대조와_남은_일_판정과_장부를_건너뛴다(self, monkeypatch, tmp_path) -> None:
        seen = _run(monkeypatch, tmp_path, FOLLOWUP)
        assert seen["calls"] == []
        assert seen["turn"].pending_ledger == ()
        assert _Verifier.made[-1]["ask_left"] is False

    def test_근거_검증은_기한_없이_돈다(self, monkeypatch, tmp_path) -> None:
        seen = _run(monkeypatch, tmp_path, FOLLOWUP)
        assert _Verifier.made
        assert seen["seconds_left"] is None

    def test_첫_턴의_차단_횟수를_물려받지_않는다(self, monkeypatch, tmp_path) -> None:
        first = finish_hook._turn_key("s", FOLLOWUP[:1])
        finish_hook._write_count(finish_hook._count_path(tmp_path, first), 2)
        seen = _run(monkeypatch, tmp_path, FOLLOWUP)
        assert seen["block_count"] == 0

    @pytest.mark.parametrize("rows", [NORMAL])
    def test_보통_턴은_그대로_판정한다(self, monkeypatch, tmp_path, rows) -> None:
        seen = _run(monkeypatch, tmp_path, rows)
        assert {"_run_plan_check", "_record_ledger", "_spawn_left_judge"} <= set(seen["calls"])
        assert seen["turn"].pending_ledger == ("이전 항목",)
        assert _Verifier.made[-1]["ask_left"] is True
        assert seen["seconds_left"] is not None

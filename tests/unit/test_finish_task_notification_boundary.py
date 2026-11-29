"""백그라운드 작업 알림으로 CLI 가 연 턴은 사람 입력 경계로 보지 않는다."""

from __future__ import annotations

from slack_cli_agent.guard.finish_review import rows_since_last_human_input


def _user(text: str, **extra: object) -> dict:
    return {"type": "user", "message": {"role": "user", "content": text}, **extra}


def _assistant(text: str) -> dict:
    return {"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": text}]}}


def _notification() -> dict:
    text = "<task-notification>\n<task-id>b1</task-id>\n<status>completed</status>\n</task-notification>"
    return _user(text, origin={"kind": "task-notification"})


def test_알림_행은_경계가_아니라_원래_질문부터_본다() -> None:
    rows = [_user("이전 질문"), _assistant("이전 답"), _user("질문"), _assistant("착수"), _notification(), _assistant("결과")]
    assert rows_since_last_human_input(rows) == rows[2:]


def test_origin_이_없어도_알림_본문이면_경계가_아니다() -> None:
    rows = [_user("질문"), _assistant("착수"), _user("<task-notification>\n</task-notification>"), _assistant("결과")]
    assert rows_since_last_human_input(rows) == rows


def test_알림_뒤의_사람_입력은_경계다() -> None:
    rows = [_user("질문"), _notification(), _assistant("결과"), _user("다음 질문"), _assistant("답")]
    assert rows_since_last_human_input(rows) == rows[3:]

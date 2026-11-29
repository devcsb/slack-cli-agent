"""실행 중인 턴과 같은 스레드에 새로 온 요청을 그 턴에 넘기는 등록부."""

from __future__ import annotations

import json

from slack_cli_agent.core.context import RequestContext
from slack_cli_agent.core.turn_injection import TurnInjection
from slack_cli_agent.engine.turn_feed import TurnFeed


def ctx(ts: str, user: str = "U1") -> RequestContext:
    return RequestContext(channel="C1", user=user, ts=ts, thread_ts="1.0", text="말 " + ts)


def _open_feed() -> tuple[TurnFeed, list[str]]:
    feed, lines = TurnFeed(), []
    feed.attach("첫 질문", lines.append, lambda: None)
    return feed, lines


def _echo(feed: TurnFeed, text: str) -> None:
    feed.on_line(json.dumps({"type": "user", "isReplay": True,
                             "message": {"content": [{"type": "text", "text": text}]}}))


def _render(c: RequestContext) -> str:
    return "[새 말] " + c.text


def _same_user(c: RequestContext) -> bool:
    return c.user == "U1"


def test_열린_턴이_없으면_넘기지_않는다() -> None:
    assert TurnInjection().offer(ctx("1.2")) is False


def test_열린_턴에는_서식을_입혀_넘긴다() -> None:
    injection = TurnInjection()
    feed, lines = _open_feed()
    injection.open("C1", "1.0", feed, _same_user, _render)
    assert injection.offer(ctx("1.2")) is True
    assert "[새 말] 말 1.2" in lines[-1]


def test_받지_않는_요청은_넘기지_않는다() -> None:
    injection = TurnInjection()
    feed, lines = _open_feed()
    injection.open("C1", "1.0", feed, _same_user, _render)
    assert injection.offer(ctx("1.2", user="U2")) is False
    assert len(lines) == 1


def test_닫으면_소비된_요청을_내고_워커가_한_번_가져간다() -> None:
    injection = TurnInjection()
    feed, _ = _open_feed()
    injection.open("C1", "1.0", feed, _same_user, _render)
    injection.offer(ctx("1.2"))
    injection.offer(ctx("1.3"))
    _echo(feed, "[새 말] 말 1.2")
    closed = injection.close("C1", "1.0")
    assert [c.ts for c in closed] == ["1.2"]
    assert injection.offer(ctx("1.4")) is False
    assert [c.ts for c in injection.take_consumed("C1", "1.0")] == ["1.2"]
    assert injection.take_consumed("C1", "1.0") == []


def test_실패한_턴의_소비는_남기지_않는다() -> None:
    injection = TurnInjection()
    feed, _ = _open_feed()
    injection.open("C1", "1.0", feed, _same_user, _render)
    injection.offer(ctx("1.2"))
    _echo(feed, "[새 말] 말 1.2")
    feed.discard()
    assert injection.close("C1", "1.0") == []
    assert injection.take_consumed("C1", "1.0") == []

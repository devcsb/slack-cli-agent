"""실행 중인 엔진 턴에 써 넣은 메시지의 소비 판정과 입력 닫기."""

from __future__ import annotations

import json

import pytest

from slack_cli_agent.engine.turn_feed import TurnFeed, user_message_line


def _echo(text: str) -> str:
    return json.dumps({"type": "user", "isReplay": True,
                       "message": {"role": "user", "content": [{"type": "text", "text": text}]}})


def _result(text: str, origin: dict | None = None) -> str:
    event: dict = {"type": "result", "result": text}
    if origin is not None:
        event["origin"] = origin
    return json.dumps(event)


class _Pipe:
    def __init__(self) -> None:
        self.lines: list[str] = []
        self.closed = 0

    def write(self, line: str) -> None:
        if self.closed:
            raise BrokenPipeError
        self.lines.append(line)

    def close(self) -> None:
        self.closed += 1


@pytest.fixture
def 창구() -> tuple[TurnFeed, _Pipe]:
    feed, pipe = TurnFeed(), _Pipe()
    feed.attach("첫 질문", pipe.write, pipe.close)
    return feed, pipe


def test_붙을_때_첫_질문을_입력_첫_줄로_쓴다(창구) -> None:
    _, pipe = 창구
    assert pipe.lines == [user_message_line("첫 질문")]


def test_붙기_전에는_주입을_받지_않는다() -> None:
    assert TurnFeed().offer("t1", "추가") is False


def test_echo_가_와야_소비로_친다(창구) -> None:
    feed, pipe = 창구
    assert feed.offer("t1", "추가 지시") is True
    assert pipe.lines[-1] == user_message_line("추가 지시")
    assert feed.consumed == ()
    feed.on_line(_echo("추가 지시"))
    assert feed.consumed == ("t1",)


def test_첫_질문의_echo_는_소비로_치지_않는다(창구) -> None:
    feed, _ = 창구
    feed.offer("t1", "첫 질문")
    feed.on_line(_echo("첫 질문"))
    assert feed.consumed == ()


def test_미소비가_없는_result_에서_입력을_닫는다() -> None:
    feed, lines, closed = TurnFeed(), [], []
    feed.attach("첫 질문", lines.append, lambda: closed.append(1))
    feed.on_line(_result("답"))
    assert closed == [1]
    assert feed.offer("t1", "늦은 말") is False
    assert len(lines) == 1


def test_미소비가_있으면_result_뒤에도_열어_두고_다음_result_에서_닫는다(창구) -> None:
    feed, pipe = 창구
    feed.offer("t1", "추가")
    feed.on_line(_result("앞 답"))
    assert pipe.closed == 0
    feed.on_line(_echo("추가"))
    feed.on_line(_result("다시 쓴 답"))
    assert pipe.closed == 1
    assert feed.consumed == ("t1",)
    assert feed.unconsumed_at_results() == (1, 0)


def test_닫힌_뒤_쓰기가_실패하면_주입하지_않은_것으로_본다(창구) -> None:
    feed, pipe = 창구
    pipe.closed = 1
    assert feed.offer("t1", "추가") is False
    assert feed.offer("t2", "또") is False


def test_버리면_소비_기록이_사라진다(창구) -> None:
    feed, _ = 창구
    feed.offer("t1", "추가")
    feed.on_line(_echo("추가"))
    feed.discard()
    assert feed.consumed == ()
    assert feed.offer("t2", "또") is False


def test_한_창구는_프로세스_하나에만_붙는다(창구) -> None:
    feed, pipe = 창구
    with pytest.raises(RuntimeError):
        feed.attach("다시", pipe.write, pipe.close)


def test_백그라운드_작업_수는_마지막_목록을_따른다(창구) -> None:
    feed, _ = 창구
    feed.on_line(json.dumps({"type": "system", "subtype": "background_tasks_changed", "tasks": [{"task_id": "a"}]}))
    assert feed.background_running == 1
    feed.on_line(json.dumps({"type": "system", "subtype": "background_tasks_changed", "tasks": []}))
    assert feed.background_running == 0


def test_json_이_아닌_줄은_무시한다(창구) -> None:
    feed, pipe = 창구
    feed.on_line("not json")
    feed.on_line("[1, 2]")
    assert pipe.closed == 0

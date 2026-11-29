"""입력을 열어 둔 엔진 실행: 첫 질문을 입력으로 쓰고, 주입을 받고, 다 끝나면 입력을 닫는다."""

from __future__ import annotations

import subprocess
import sys
import time

import pytest

from slack_cli_agent.engine.stream import run_streaming_fed
from slack_cli_agent.engine.turn_feed import TurnFeed

# Echoes each input line as a replayed user event and answers after `ANSWER_AFTER`
# lines, then keeps reading until stdin closes -- the claude CLI's shape.
_FAKE = r"""
import json, sys, time
answer_after = int(sys.argv[1])
seen = 0
for line in sys.stdin:
    event = json.loads(line)
    event["isReplay"] = True
    print(json.dumps(event), flush=True)
    seen += 1
    if seen == 1 and answer_after > 1:
        time.sleep(float(sys.argv[2]))
    if seen == answer_after:
        print(json.dumps({"type": "result", "result": "답"}), flush=True)
print("bye", flush=True)
"""


def _run(tmp_path, feed: TurnFeed, *args: str, timeout: float = 20, on_line=None):
    return run_streaming_fed(
        [sys.executable, "-c", _FAKE, *args], str(tmp_path), timeout, None, feed, "첫 질문", on_line,
    )


def test_결과를_보고_입력을_닫아_프로세스가_끝난다(tmp_path) -> None:
    feed = TurnFeed()
    started = time.monotonic()
    done = _run(tmp_path, feed, "1", "0")
    assert done.returncode == 0
    assert '"result": "\\ub2f5"' in done.stdout or '"답"' in done.stdout
    assert done.stdout.rstrip().endswith("bye")
    assert time.monotonic() - started < 10


def test_실행_중_주입한_메시지를_소비로_기록한다(tmp_path) -> None:
    feed = TurnFeed()
    offered: list[bool] = []

    def on_line(line: str) -> None:
        if '"isReplay"' in line and not offered:
            offered.append(feed.offer("t1", "추가 지시"))

    done = _run(tmp_path, feed, "2", "0.5", on_line=on_line)
    assert offered == [True]
    assert done.returncode == 0
    assert feed.consumed == ("t1",)


def test_끝난_뒤에는_주입을_받지_않는다(tmp_path) -> None:
    feed = TurnFeed()
    _run(tmp_path, feed, "1", "0")
    assert feed.offer("t1", "늦은 말") is False


def test_기한을_넘기면_예외를_낸다(tmp_path) -> None:
    feed = TurnFeed()
    with pytest.raises(subprocess.TimeoutExpired):
        _run(tmp_path, feed, "99", "0", timeout=1.5)
    assert feed.offer("t1", "늦은 말") is False


# Answers at once with one background task left, then posts the task's
# notification-turn result `LATER` seconds after stdin closes.
_BACKGROUND_FAKE = r"""
import json, sys, time
later = float(sys.argv[1])
line = sys.stdin.readline()
event = json.loads(line); event["isReplay"] = True
print(json.dumps(event), flush=True)
print(json.dumps({"type": "system", "subtype": "background_tasks_changed", "tasks": [{"task_id": "a"}]}), flush=True)
print(json.dumps({"type": "result", "result": "착수"}, ensure_ascii=False), flush=True)
for _ in sys.stdin:
    pass
time.sleep(later)
print(json.dumps({"type": "system", "subtype": "background_tasks_changed", "tasks": []}), flush=True)
notice = {"type": "result", "result": "후속", "origin": {"kind": "task-notification"}}
print(json.dumps(notice, ensure_ascii=False), flush=True)
"""


def _run_background(tmp_path, feed: TurnFeed, later: str, timeout: float = 20):
    return run_streaming_fed(
        [sys.executable, "-c", _BACKGROUND_FAKE, later], str(tmp_path), timeout, None, feed, "첫 질문",
    )


def test_백그라운드가_남으면_첫_답에서_돌려주고_알림_결과는_나중에_꺼낸다(tmp_path) -> None:
    feed = TurnFeed(followup=True)
    started = time.monotonic()
    done = _run_background(tmp_path, feed, "1.5")
    assert time.monotonic() - started < 1.5
    assert "착수" in done.stdout and "후속" not in done.stdout
    assert feed.handed_over
    event, state = feed.wait_followup(10)
    assert state == "result" and event is not None and event["result"] == "후속"
    assert feed.wait_followup(10) == (None, "exited")


def test_꺼져_있으면_프로세스가_끝날_때까지_기다린다(tmp_path) -> None:
    feed = TurnFeed()
    done = _run_background(tmp_path, feed, "0.3")
    assert "후속" in done.stdout
    assert not feed.handed_over


def test_넘겨받은_프로세스를_죽이면_끝남으로_본다(tmp_path) -> None:
    feed = TurnFeed(followup=True)
    _run_background(tmp_path, feed, "30")
    feed.kill()
    assert feed.wait_followup(10) == (None, "exited")

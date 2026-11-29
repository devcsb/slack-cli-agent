"""실행 중인 스레드에 새로 들어온 대기 작업 조회와, 그 작업을 실행 중 턴에 흡수해 닫기."""

from __future__ import annotations

import pytest

from slack_cli_agent.core.context import RequestContext
from slack_cli_agent.jobs.ports import JobStatus, ThreadBacklog
from slack_cli_agent.jobs.queue import SqliteJobQueue


def ctx(ts: str, thread: str = "1.0", channel: str = "C1") -> RequestContext:
    return RequestContext(channel=channel, user="U1", ts=ts, thread_ts=thread, text="본문 " + ts)


@pytest.fixture
def queue(database) -> SqliteJobQueue:
    return SqliteJobQueue(database)


def test_구현이_계약을_만족한다(queue: SqliteJobQueue) -> None:
    assert isinstance(queue, ThreadBacklog)


def test_실행_중_스레드의_대기_작업만_오래된_순으로_낸다(queue: SqliteJobQueue) -> None:
    queue.enqueue(ctx("1.1"))
    running, _ = queue.claim_next_representative("w1")
    assert running is not None
    queue.enqueue(ctx("1.3"))
    queue.enqueue(ctx("1.2"))
    queue.enqueue(ctx("2.1", thread="2.0"))
    found = queue.queued_on_thread("C1", "1.0")
    assert [job.context.ts for job in found] == ["1.3", "1.2"]


def test_다른_채널의_같은_스레드값은_내지_않는다(queue: SqliteJobQueue) -> None:
    queue.enqueue(ctx("1.2", channel="C2"))
    assert queue.queued_on_thread("C1", "1.0") == []


def test_흡수하면_완료로_닫고_그_맥락을_낸다(queue: SqliteJobQueue) -> None:
    queue.enqueue(ctx("1.2"))
    queue.enqueue(ctx("1.3"))
    jobs = queue.queued_on_thread("C1", "1.0")
    absorbed = queue.absorb([jobs[0].id], "실행 중 턴에 흡수됨")
    assert [c.ts for c in absorbed] == ["1.2"]
    assert queue.counts() == {JobStatus.COMPLETED.value: 1, JobStatus.QUEUED.value: 1}
    assert [job.context.ts for job in queue.queued_on_thread("C1", "1.0")] == ["1.3"]


def test_이미_대기가_아닌_작업은_흡수하지_않는다(queue: SqliteJobQueue) -> None:
    queue.enqueue(ctx("1.2"))
    job = queue.claim_next("w1")
    assert job is not None
    assert queue.absorb([job.id], "흡수") == []
    assert queue.counts() == {JobStatus.RUNNING.value: 1}


def test_빈_목록은_아무것도_안_한다(queue: SqliteJobQueue) -> None:
    assert queue.absorb([], "흡수") == []

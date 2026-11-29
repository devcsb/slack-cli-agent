"""주입 창구가 달린 요청: claude 명령 형태, stream-json 출력 판독, runner 의 실행 경로 선택."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

from slack_cli_agent.auth.principal import TrustLevel
from slack_cli_agent.config.profile import Profile
from slack_cli_agent.config.settings import RuntimeSettings
from slack_cli_agent.engine.base import EngineRequest
from slack_cli_agent.engine.claude import ClaudeEngine
from slack_cli_agent.engine.codex import CodexEngine
from slack_cli_agent.engine.environment import CLAUDE_SYNC_TASKS_ENV, EngineEnvironmentPolicy
from slack_cli_agent.engine.runner import EngineRunner
from slack_cli_agent.engine.tool_selection import ToolSelection
from slack_cli_agent.engine.turn_feed import TurnFeed
from slack_cli_agent.guard.finish_review import KNOWLEDGE_FILE_ENV

SETTINGS = RuntimeSettings()


def _profile(tmp_path: Path, engine: dict[str, Any]) -> Profile:
    return Profile.from_dict({
        "name": "example", "primary_engine": engine, "owner_user_id": "U1",
        "troubleshoot_channel": "C1", "state_dir": str(tmp_path / "state"),
    })


def _claude(tmp_path: Path) -> ClaudeEngine:
    spec = {"type": "claude", "binary": "claude", "model": "claude-sonnet-5"}
    return ClaudeEngine(_profile(tmp_path, spec), SETTINGS)


def _request(**overrides: Any) -> EngineRequest:
    base: dict[str, Any] = {
        "prompt": "안녕", "system_prompt": "시스템 지침",
        "session_id": "11111111-1111-1111-1111-111111111111", "resume": False,
        "model": "claude-sonnet-5", "effort": "medium", "workdir": Path("/tmp/work"),
        "tools": ToolSelection.allow(["Read"]), "trust_level": TrustLevel.GENERAL,
    }
    base.update(overrides)
    return EngineRequest(**base)


def _lines(*events: Mapping[str, Any]) -> str:
    return "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events)


def _result(text: str, **extra: Any) -> dict[str, Any]:
    return {"type": "result", "subtype": "success", "is_error": False, "result": text,
            "session_id": "s1", "num_turns": 1, "duration_ms": 1000, **extra}


class _Pass(EngineEnvironmentPolicy):
    def __init__(self) -> None:
        super().__init__("test")

    def _base_env(self, source_env: Mapping[str, str]) -> dict[str, str]:
        return dict(source_env)


class Test명령:
    def test_창구가_없으면_기존_명령과_같다(self, tmp_path: Path) -> None:
        engine = _claude(tmp_path)
        cmd = engine.build_command(_request())
        assert cmd[1:4] == ["-p", "--output-format", "json"]
        assert cmd[-2:] == ["--", "안녕"]

    def test_창구가_있으면_stream_json_입출력이고_프롬프트는_인자가_아니다(self, tmp_path: Path) -> None:
        engine = _claude(tmp_path)
        cmd = engine.build_command(_request(turn_feed=TurnFeed()))
        for flag in ("--input-format", "--replay-user-messages", "--verbose"):
            assert flag in cmd
        assert cmd[cmd.index("--input-format") + 1] == "stream-json"
        assert cmd[cmd.index("--output-format") + 1] == "stream-json"
        assert "안녕" not in cmd
        assert "--" not in cmd


class Test판독:
    def test_stream_json_출력의_result_를_답으로_읽는다(self, tmp_path: Path) -> None:
        engine = _claude(tmp_path)
        stdout = _lines({"type": "system", "subtype": "init"}, _result("답"))
        response = engine.parse(stdout, "", 0)
        assert response.ok and response.body == "답"
        assert response.superseded_body is None

    def test_result_가_둘이면_마지막이_답이고_앞의_것은_대체된_답이다(self, tmp_path: Path) -> None:
        engine = _claude(tmp_path)
        stdout = _lines(_result("앞 답"), {"type": "user", "isReplay": True}, _result("다시 쓴 답"))
        response = engine.parse(stdout, "", 0)
        assert response.body == "다시 쓴 답"
        assert response.superseded_body == "앞 답"

    def test_백그라운드_알림_턴의_result_는_답을_대체하지_않는다(self, tmp_path: Path) -> None:
        engine = _claude(tmp_path)
        notified = _result("후속", origin={"kind": "task-notification"})
        response = engine.parse(_lines(_result("착수했다"), notified), "", 0)
        assert response.body == "착수했다"
        assert response.superseded_body is None


class Test실행경로:
    def _runner(self, plain: list[Any], fed: list[Any], stdout: str) -> EngineRunner:
        def run_plain(cmd, cwd, timeout, env=None, **_):
            plain.append(cmd)
            return type("C", (), {"stdout": json.dumps(_result("답")), "stderr": "", "returncode": 0})()

        def run_fed(cmd, cwd, timeout, env, feed, first_input, on_stdout_line=None):
            fed.append((cmd, first_input))
            feed.attach(first_input, lambda _l: None, lambda: None)
            return type("C", (), {"stdout": stdout, "stderr": "", "returncode": 0})()

        return EngineRunner(SETTINGS, subprocess_runner=run_plain, fed_runner=run_fed, environment_policy=_Pass())

    def test_창구가_달린_요청은_입력을_열어_두는_경로로_돈다(self, tmp_path: Path) -> None:
        plain: list[Any] = []
        fed: list[Any] = []
        runner = self._runner(plain, fed, _lines(_result("답")))
        response = runner.run(_claude(tmp_path), _request(turn_feed=TurnFeed()))
        assert response.ok
        assert plain == []
        assert fed[0][1] == "안녕"

    def test_창구를_못_받는_엔진은_기존_경로로_돈다(self, tmp_path: Path) -> None:
        plain: list[Any] = []
        fed: list[Any] = []
        runner = self._runner(plain, fed, "")
        codex = CodexEngine(_profile(tmp_path, {"type": "codex", "binary": "codex", "model": "gpt-5"}), SETTINGS)
        feed = TurnFeed()
        runner.run(codex, _request(model="gpt-5", turn_feed=feed))
        assert fed == []
        assert feed.offer("t1", "추가") is False

    def test_실패한_시도의_소비_기록은_버린다(self, tmp_path: Path) -> None:
        plain: list[Any] = []
        fed: list[Any] = []
        runner = self._runner(plain, fed, _lines({"type": "system"}))
        feed = TurnFeed()
        original_attach = feed.attach

        def attach(first, write, close):
            original_attach(first, write, close)
            feed.offer("t1", "추가")
            feed.on_line(json.dumps({"type": "user", "isReplay": True,
                                     "message": {"content": [{"type": "text", "text": "추가"}]}}))

        feed.attach = attach  # type: ignore[method-assign]
        response = runner.run(_claude(tmp_path), _request(turn_feed=feed))
        assert not response.ok
        assert feed.consumed == ()

    def test_창구는_재시도_요청에_따라가지_않는다(self, tmp_path: Path) -> None:
        feed = TurnFeed()
        feed.attach("이미 씀", lambda _l: None, lambda: None)
        plain: list[Any] = []
        fed: list[Any] = []
        runner = self._runner(plain, fed, "")
        runner.run(_claude(tmp_path), replace(_request(), turn_feed=feed))
        assert fed == []
        assert len(plain) == 1


class Test후속_실행:
    def _runner(self, stdout: str, handed_over: bool, removed: list[str]) -> EngineRunner:
        def run_fed(cmd, cwd, timeout, env, feed, first_input, on_stdout_line=None):
            feed.attach(first_input, lambda _l: None, lambda: None)
            removed.append(env.get(KNOWLEDGE_FILE_ENV, ""))
            if handed_over:
                feed.hand_over(lambda: feed.mark_exited())
            else:
                feed.mark_exited()
            return type("C", (), {"stdout": stdout, "stderr": "", "returncode": 0})()

        return EngineRunner(SETTINGS, fed_runner=run_fed, environment_policy=_Pass())

    def test_넘겨받은_프로세스의_알림_결과를_답으로_읽는다(self, tmp_path: Path) -> None:
        paths: list[str] = []
        runner = self._runner(_lines(_result("착수")), True, paths)
        feed = TurnFeed(followup=True)
        response = runner.run(_claude(tmp_path), _request(turn_feed=feed, review_knowledge="지식"))
        assert response.body == "착수"
        assert response.followups is not None
        assert Path(paths[0]).exists()
        feed.on_line(json.dumps(_result("후속", origin={"kind": "task-notification"})))
        followup = response.followups.next(1.0)
        assert followup is not None and followup.body == "후속"
        response.followups.close()
        assert not Path(paths[0]).exists()

    def test_끝난_프로세스면_후속이_없고_지식_파일을_바로_지운다(self, tmp_path: Path) -> None:
        paths: list[str] = []
        runner = self._runner(_lines(_result("답")), False, paths)
        response = runner.run(_claude(tmp_path), _request(turn_feed=TurnFeed(followup=True), review_knowledge="지식"))
        assert response.followups is None
        assert not Path(paths[0]).exists()

    def test_넘겨받았어도_실패한_답이면_프로세스를_끝낸다(self, tmp_path: Path) -> None:
        paths: list[str] = []
        runner = self._runner(_lines({"type": "system"}), True, paths)
        feed = TurnFeed(followup=True)
        response = runner.run(_claude(tmp_path), _request(turn_feed=feed))
        assert not response.ok and response.followups is None
        assert feed.exited


class _SyncTasks(_Pass):
    def _base_env(self, source_env: Mapping[str, str]) -> dict[str, str]:
        return {**source_env, **CLAUDE_SYNC_TASKS_ENV}


class Test백그라운드_허용:
    """With follow-up results on, the CLI must be allowed to run background
    tasks; otherwise there is nothing to follow up on."""

    def _env_seen(self, tmp_path: Path, feed: TurnFeed) -> dict[str, str]:
        seen: list[dict[str, str]] = []

        def run_fed(cmd, cwd, timeout, env, feed, first_input, on_stdout_line=None):
            feed.attach(first_input, lambda _l: None, lambda: None)
            seen.append(dict(env))
            feed.mark_exited()
            return type("C", (), {"stdout": _lines(_result("답")), "stderr": "", "returncode": 0})()

        runner = EngineRunner(SETTINGS, fed_runner=run_fed, environment_policy=_SyncTasks())
        runner.run(_claude(tmp_path), _request(turn_feed=feed))
        return seen[0]

    def test_후속_결과를_켜면_백그라운드_금지를_뺀다(self, tmp_path: Path) -> None:
        env = self._env_seen(tmp_path, TurnFeed(followup=True))
        assert "CLAUDE_CODE_DISABLE_BACKGROUND_TASKS" not in env

    def test_주입만_켜면_백그라운드_금지를_유지한다(self, tmp_path: Path) -> None:
        env = self._env_seen(tmp_path, TurnFeed())
        assert env["CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"] == "1"

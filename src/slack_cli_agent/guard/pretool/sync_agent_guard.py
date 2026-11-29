"""PreToolUse Agent guard: keep subagents synchronous when background tasks
are allowed.

The bot sets CLAUDE_CODE_DISABLE_BACKGROUND_TASKS on claude turns, which also
makes every Agent call wait for its result. A turn with follow-up results on
runs without it so Bash run_in_background works; there the CLI starts an
Agent call async unless the call says run_in_background false, and no switch
keeps only Agent synchronous. This denies such a call so the model makes it
again with run_in_background false.

Standalone and import-free beyond the standard library, like the other
guard/pretool scripts. Never fails the tool call on its own error.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

HOOK_SCRIPT = Path(__file__).resolve()

DISABLE_ENV = "CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"
AGENT_TOOLS = ("Agent", "Task")

REASON = (
    "[서브에이전트 동기 호출] 이 턴에서는 서브에이전트를 백그라운드로 띄우지 않는다. "
    "같은 호출을 run_in_background: false 로 다시 한다. 결과를 받은 뒤 답한다."
)


def main(argv: list[str]) -> int:
    try:
        if os.environ.get(DISABLE_ENV) == "1":
            return 0
        data = json.load(sys.stdin)
        if data.get("tool_name") not in AGENT_TOOLS:
            return 0
        if (data.get("tool_input") or {}).get("run_in_background") is False:
            return 0
    except Exception:  # noqa: BLE001 - never fail the tool call
        return 0
    print(json.dumps({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": REASON,
        },
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

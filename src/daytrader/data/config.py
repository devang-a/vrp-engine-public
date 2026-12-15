"""Read-only policy configuration loader for orchestration, recorder, and research tools."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Union


def load_policy(policy_path: Union[Path, str]) -> Dict[str, Any]:
    """Load and validate policy.json while enforcing the paper-only safety guard."""
    path = Path(policy_path)
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError(
            f"Policy file {path} must contain a JSON object, got {type(data).__name__}"
        )
    if data.get("mode") != "paper_only":
        raise RuntimeError(
            f"Safety guard: policy mode must be 'paper_only', got {data.get('mode')!r}."
        )
    if "live_execution_enabled" not in data:
        raise RuntimeError(
            "Safety guard: policy must explicitly declare live_execution_enabled=false."
        )
    live_flag = data["live_execution_enabled"]
    if not isinstance(live_flag, bool):
        raise RuntimeError(
            f"Safety guard: live_execution_enabled must be boolean false, got {live_flag!r}."
        )
    if live_flag:
        raise RuntimeError(
            "Safety guard: live_execution_enabled=true is blocked in paper mode."
        )
    return data

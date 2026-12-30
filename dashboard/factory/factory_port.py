from __future__ import annotations

import os
from pathlib import Path


UNIT = Path(__file__).resolve().parents[2] / "systemd" / "ci-factory-dashboard.service"


def unit_port(unit: Path = UNIT) -> int:
    port = next((line for line in unit.read_text(encoding="utf-8").splitlines() if line.startswith("Environment=PORT=")), None)
    if port is None:
        raise ValueError(f"PORT is missing from {unit}")
    return int(port.removeprefix("Environment=PORT="))


def listen_port(configured: str | None = None) -> int:
    port = os.environ.get("PORT", configured)
    return unit_port() if port is None else int(port)

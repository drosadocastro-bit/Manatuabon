"""AgentLog — append-only capped JSON activity log."""

import json
import logging
from datetime import datetime
from pathlib import Path

log = logging.getLogger("manatuabon")

MAX_LOG_ENTRIES = 200

class AgentLog:
    """Append-only capped JSON log of agent activities."""

    def __init__(self, path: Path, max_entries=MAX_LOG_ENTRIES):
        self.path = path
        self.max_entries = max_entries
        if not self.path.exists():
            self._write([])

    def _read(self) -> list:
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            return []

    def _write(self, entries: list):
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(entries[-self.max_entries :], f, indent=2, ensure_ascii=False)

    def add(self, action: str, details: str = "", extra: dict = None):
        entries = self._read()
        entry = {
            "timestamp": datetime.now().isoformat(),
            "action": action,
            "details": details,
        }
        if extra:
            entry.update(extra)
        entries.append(entry)
        self._write(entries)

    def recent(self, n=50) -> list:
        return self._read()[-n:]



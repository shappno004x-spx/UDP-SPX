"""Zero-dependency .env loader.

Usage (at startup, before anything reads os.environ):

    from envloader import load_env
    load_env(".env", "../.env")

Rules:
* real environment variables always win (nothing is overwritten)
* blank lines and lines starting with # are ignored
* KEY=VALUE, optional single/double quotes around the value
"""
from __future__ import annotations

import os
from pathlib import Path


def parse_env_text(text: str) -> dict:
    out = {}
    for line in (text or "").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key:
            out[key] = value
    return out


def load_env(*paths) -> list:
    """Load KEY=VALUE pairs from the given files. Returns loaded paths."""
    loaded = []
    for raw in paths or ():
        if not raw:
            continue
        path = Path(raw)
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            continue
        for key, value in parse_env_text(text).items():
            if key not in os.environ:
                os.environ[key] = value
        loaded.append(str(path))
    return loaded


def migrate_legacy_caps():
    """Migrate only the exact old .env.example bottleneck values.

    Earlier builds recommended JNL_LOGIN_CONCURRENCY=25, JNL_JOIN_CONCURRENCY=45
    and 0.02/0.04s pacing. Persisted Railway Variables or an old .env otherwise
    silently override the new high-concurrency code defaults. Set
    JNL_KEEP_LEGACY_CAPS=1 to opt out and retain those exact custom values.
    """
    if os.environ.get("JNL_KEEP_LEGACY_CAPS", "").strip() == "1":
        return []
    replacements = (
        ("JNL_LOGIN_CONCURRENCY", (25.0,), "512"),
        ("JNL_JOIN_CONCURRENCY", (45.0,), "100000"),
        ("JNL_LOGIN_MIN_INTERVAL", (0.02,), "0.005"),
        ("JNL_LOGIN_START_INTERVAL", (0.04,), "0.01"),
    )
    changed = []
    for key, old_values, new_value in replacements:
        raw = os.environ.get(key)
        if raw is None:
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if any(value == old for old in old_values):
            os.environ[key] = new_value
            changed.append(key)
    return changed

#!/usr/bin/env python3
"""SHAPPNO local web dashboard launcher."""
import os
from pathlib import Path
ROOT=Path(__file__).resolve().parent
from envloader import load_env, migrate_legacy_caps
load_env(ROOT / '.env')
_changed = migrate_legacy_caps()
if _changed:
    print('Migrated legacy login cap env values: ' + ', '.join(_changed), flush=True)
from webapp_server import serve

if __name__ == '__main__':
    serve()

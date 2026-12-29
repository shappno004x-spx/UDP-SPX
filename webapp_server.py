#!/usr/bin/env python3
"""SHAPPNO local dashboard API; stdlib HTTP server around the original runner."""
from __future__ import annotations

import json
import math
import os
import sqlite3
import sys
import threading
import time
import uuid
from email.parser import BytesParser
from email.policy import default
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent
WEB = ROOT
DATA_DIR = Path(os.environ.get('JNL_DATA_DIR', str(WEB / 'instance'))).expanduser()
DB_PATH = DATA_DIR / 'jnlnalso.db'
os.environ.setdefault('JNL_DATA_DIR', str(DATA_DIR))
for _k in ('JNL_EMBEDDED_WORKER', 'JNL_TG_BOT', 'JNL_POOL_MONITOR',
           'JNL_TG_BACKUP', 'JNL_ROTATION'):
    os.environ.setdefault(_k, '0')
sys.path.insert(0, str(ROOT))
from envloader import load_env, migrate_legacy_caps  # noqa: E402
load_env(ROOT / '.env')
migrate_legacy_caps()
import schema  # noqa: E402

MAX_ACCOUNTS = 100000
MAX_BODY = 24 * 1024 * 1024
SQL_CHUNK = 500
OWNER_ID = 1
LOCK = threading.RLock()

runner_module = None
manager = None
engine_import_error = None


class UnavailableManager:
    def __init__(self, error):
        self.error = error

    def handles_for(self, user_id):
        return []

    def start(self, **kwargs):
        raise RuntimeError(
            'Runner dependencies are unavailable. Install requirements.txt '
            'and restart. Details: ' + self.error)


def get_manager():
    global runner_module, manager, engine_import_error
    if manager is None:
        try:
            import runner as _runner
            runner_module = _runner
            manager = _runner.manager
        except Exception as exc:
            engine_import_error = str(exc)
            manager = UnavailableManager(engine_import_error)
    return manager


def parse_map_code(code):
    code = (code or '').strip()
    if code.startswith('#'):
        code = code[1:]
    if code.upper().startswith('FREEFIRE'):
        value = code[len('FREEFIRE'):].split('/', 1)[0]
        if len(value) != 36:
            raise ValueError('Craftland ID must contain 36 characters.')
        return value, True
    if len(code) == 36:
        return code, True
    if len(code) == 6:
        return code.upper(), False
    raise ValueError('Use a 6-character BR code or 36-character Craftland ID.')


def stamp():
    return time.strftime('%Y-%m-%d %H:%M:%S')


def _chunks(values, size=SQL_CHUNK):
    for i in range(0, len(values), size):
        yield values[i:i + size]


def _row_get(row, key, default=None):
    try:
        return row[key]
    except (KeyError, IndexError):
        return default


def dbconn():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute('PRAGMA foreign_keys=ON')
    c.execute('PRAGMA busy_timeout=30000')
    c.execute('PRAGMA journal_mode=WAL')
    c.execute('PRAGMA synchronous=NORMAL')
    return c


def raise_fd_limit(target=65535):
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        upper = target if hard == resource.RLIM_INFINITY else min(target, hard)
        if soft != resource.RLIM_INFINITY and soft < upper:
            resource.setrlimit(resource.RLIMIT_NOFILE, (upper, hard))
            soft = upper
        return soft
    except Exception:
        return 0


def init_db():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with dbconn() as db:
        schema.ensure_schema(db, stamp=stamp())
        db.execute(
            "INSERT OR IGNORE INTO users(id,username,password_hash,role,status,"
            "created_at,like_access) VALUES(1,'shappno-local','local-no-login',"
            "'admin','approved',?,1)", (stamp(),))
        db.execute('''CREATE TABLE IF NOT EXISTS shappno_batches(
            id TEXT PRIMARY KEY,title TEXT NOT NULL,map_code TEXT NOT NULL,
            code_type TEXT NOT NULL,account_ids TEXT NOT NULL,run_id INTEGER,
            status TEXT NOT NULL DEFAULT 'ready',created_at TEXT NOT NULL,
            deleted INTEGER NOT NULL DEFAULT 0)''')
        cols = {r[1] for r in db.execute('PRAGMA table_info(shappno_batches)').fetchall()}
        migrations = (
            ('auto_restart', 'INTEGER NOT NULL DEFAULT 0'),
            ('next_restart_at', 'REAL NOT NULL DEFAULT 0'),
            ('restart_interval_minutes', 'INTEGER NOT NULL DEFAULT 30'),
            # concurrency=0 means all accounts in the card.
            ('concurrency', 'INTEGER NOT NULL DEFAULT 0'),
            ('match_time', 'REAL NOT NULL DEFAULT 150'),
            ('delay', 'REAL NOT NULL DEFAULT 3'),
            ('rounds', 'INTEGER NOT NULL DEFAULT 1'),
        )
        for name, ddl in migrations:
            if name not in cols:
                db.execute(f'ALTER TABLE shappno_batches ADD COLUMN {name} {ddl}')
        db.execute(
            'CREATE INDEX IF NOT EXISTS idx_bot_logs_user_job '
            'ON bot_logs(user_id, job_id, id)')
        # All runners are in-process threads: after a process restart none of
        # the old active handles exist. Never display ghost-running cards.
        db.execute(
            "UPDATE match_runs SET status='stopped', stopped_at=COALESCE(stopped_at,?) "
            "WHERE status IN ('starting','running','stopping') AND worker_id IS NULL",
            (stamp(),))
        db.execute(
            "UPDATE bot_accounts SET status='idle', updated_at=? WHERE status='online'",
            (stamp(),))
        db.execute(
            "UPDATE shappno_batches SET status='ready' "
            "WHERE deleted=0 AND status IN ('starting','running','stopping')")
        db.commit()


def parse_accounts(text):
    rows, seen, errors = [], set(), []
    for n, raw in enumerate((text or '').replace('\r', '').split('\n'), 1):
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        if ':' not in line:
            errors.append(f'Line {n}: expected uid:password')
            continue
        uid, pw = line.split(':', 1)
        uid, pw = uid.strip(), pw.strip()
        if not uid or not pw:
            errors.append(f'Line {n}: UID or password is empty')
            continue
        if uid not in seen:
            seen.add(uid)
            rows.append((uid, pw))
    if errors:
        raise ValueError('; '.join(errors[:8]))
    if not rows:
        raise ValueError('No valid uid:password accounts found.')
    if len(rows) > MAX_ACCOUNTS:
        raise ValueError(f'Maximum {MAX_ACCOUNTS} accounts per card.')
    return rows


def _account_map(db, ids):
    found = {}
    for part in _chunks(ids):
        marks = ','.join('?' for _ in part)
        for a in db.execute(
                f'SELECT * FROM bot_accounts WHERE user_id=? AND id IN ({marks})',
                (OWNER_ID, *part)).fetchall():
            found[int(a['id'])] = dict(a)
    return found


def _account_preview(db, ids, limit=50):
    out = []
    by_id = _account_map(db, ids[:limit])
    for aid in ids[:limit]:
        if aid in by_id:
            a = by_id[aid]
            out.append({k: a.get(k) for k in
                        ('id', 'uid', 'status', 'matches_joined', 'last_error')})
    return out


def _live_handles(handles, bid):
    return [h for h in handles if h.runner.job_id == bid and h.thread.is_alive()]


def batch_json(db, row, handles=None):
    if handles is None:
        handles = get_manager().handles_for(OWNER_ID)
    ids = json.loads(row['account_ids'] or '[]')
    run = db.execute(
        'SELECT status,joined,total_bots,points,likes_sent,error,concurrency '
        'FROM match_runs WHERE id=?', (row['run_id'],)).fetchone() if row['run_id'] else None
    live_handles = _live_handles(handles, row['id'])
    total = len(ids)
    if live_handles:
        snaps = [h.runner.snapshot() for h in live_handles]
        online = sum(s['online'] for s in snaps)
        joined = sum(s['joined'] for s in snaps)
        points = sum(s['points'] for s in snaps)
        likes = sum(s['likes'] for s in snaps)
        skipped = sum(s['skipped'] for s in snaps)
        active_rounds = sum(s['active_rounds'] for s in snaps)
        login_active = sum(s['login_active'] for s in snaps)
        eff_conc = max(s['concurrency'] for s in snaps)
        status = ('stopping' if all(s['stopping'] for s in snaps) else 'running')
        stopping = status == 'stopping'
    else:
        online = 0
        joined = int(run['joined'] or 0) if run else 0
        points = int(run['points'] or 0) if run else 0
        likes = int(run['likes_sent'] or 0) if run else 0
        skipped = 0
        active_rounds = 0
        login_active = 0
        eff_conc = int(run['concurrency'] or 0) if run else 0
        status = run['status'] if run else row['status']
        stopping = False
    conc_pref = int(_row_get(row, 'concurrency', 0) or 0)
    if not eff_conc:
        eff_conc = total if conc_pref == 0 else min(conc_pref, total)
    progress = min(100.0, (joined / total * 100.0) if total else 0.0)
    return {
        'id': row['id'], 'title': row['title'], 'map_code': row['map_code'],
        'code_type': row['code_type'], 'status': status,
        'accounts_total': total, 'accounts': _account_preview(db, ids),
        'online': online, 'offline': max(0, total - online - skipped - active_rounds)
        if live_handles else max(0, total - joined),
        'skipped': skipped, 'active_rounds': active_rounds,
        'login_active': login_active, 'progress': round(progress, 1),
        'joined': joined, 'points': points, 'likes': likes,
        'run_id': row['run_id'], 'error': run['error'] if run else None,
        'created_at': row['created_at'],
        'concurrency': conc_pref, 'effective_concurrency': eff_conc,
        'match_time': float(_row_get(row, 'match_time', 150) or 150),
        'delay': float(_row_get(row, 'delay', 3) or 0),
        'rounds': int(_row_get(row, 'rounds', 1) or 1),
        'restart_interval_minutes': int(_row_get(row, 'restart_interval_minutes', 30) or 30),
        'auto_restart': bool(row['auto_restart']),
        'next_restart_at': float(row['next_restart_at'] or 0),
        'stopping': stopping,
    }


def runtime_info():
    get_manager()
    soft = raise_fd_limit(0)
    if runner_module is not None:
        return {
            'max_accounts': int(getattr(runner_module, 'MAX_ACCOUNTS', MAX_ACCOUNTS)),
            'login_concurrency': int(getattr(runner_module, 'LOGIN_CONCURRENCY', 512)),
            'join_concurrency': int(getattr(runner_module, 'JOIN_CONCURRENCY', 100000)),
            'login_start_interval': float(getattr(runner_module, 'LOGIN_START_INTERVAL', 0.01)),
            'login_min_interval': float(getattr(runner_module, 'LOGIN_MIN_INTERVAL', 0.005)),
            'fd_limit': soft, 'cpu_count': os.cpu_count() or 1,
            'engine_error': engine_import_error,
        }
    return {
        'max_accounts': MAX_ACCOUNTS,
        'login_concurrency': int(os.environ.get('JNL_LOGIN_CONCURRENCY', '512')),
        'join_concurrency': int(os.environ.get('JNL_JOIN_CONCURRENCY', '100000')),
        'login_start_interval': float(os.environ.get('JNL_LOGIN_START_INTERVAL', '0.01')),
        'login_min_interval': float(os.environ.get('JNL_LOGIN_MIN_INTERVAL', '0.005')),
        'fd_limit': soft, 'cpu_count': os.cpu_count() or 1,
        'engine_error': engine_import_error,
    }


def _clean_run_settings(data, row, account_count):
    if not account_count:
        raise ValueError('No accounts in this batch.')
    data = data or {}
    conc_raw = data.get('concurrency')
    if conc_raw is None or conc_raw == '':
        conc_raw = _row_get(row, 'concurrency', 0)
    mt_raw = data.get('match_time')
    if mt_raw is None or mt_raw == '':
        mt_raw = _row_get(row, 'match_time', 150)
    delay_raw = data.get('delay')
    if delay_raw is None or delay_raw == '':
        delay_raw = _row_get(row, 'delay', 3)
    rounds_raw = data.get('rounds')
    if rounds_raw is None or rounds_raw == '':
        rounds_raw = _row_get(row, 'rounds', 1)
    try:
        conc_pref = int(str(conc_raw).strip())
        mt = float(mt_raw)
        delay = float(delay_raw)
        rounds = int(str(rounds_raw).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError('Concurrency and rounds must be whole numbers; duration/delay must be numbers.') from exc
    if not (math.isfinite(mt) and math.isfinite(delay)):
        raise ValueError('Match duration and delay must be finite numbers.')
    if conc_pref < 0 or conc_pref > MAX_ACCOUNTS:
        raise ValueError(f'Concurrency must be 0 (All) to {MAX_ACCOUNTS}.')
    conc = account_count if conc_pref == 0 else min(conc_pref, account_count)
    return {
        'concurrency_pref': conc_pref,
        'concurrency': max(1, conc),
        'match_time': max(10.0, min(86400.0, mt)),
        'delay': max(0.0, min(86400.0, delay)),
        'rounds': max(1, min(999999, rounds)),
    }


def launch_batch(bid, settings_data=None, enable_auto_restart=False):
    get_manager()
    with LOCK:
        with dbconn() as db:
            row = db.execute(
                'SELECT * FROM shappno_batches WHERE id=? AND deleted=0', (bid,)).fetchone()
            if not row:
                raise RuntimeError('Batch not found.')
            if _live_handles(get_manager().handles_for(OWNER_ID), bid):
                raise RuntimeError('Batch is already running.')
            ids = json.loads(row['account_ids'] or '[]')
            by_id = _account_map(db, ids)
            accounts = [by_id[i] for i in ids if i in by_id]
            s = _clean_run_settings(settings_data, row, len(accounts))
            mt, delay, rounds, conc = (
                s['match_time'], s['delay'], s['rounds'], s['concurrency'])
            now_stamp = stamp()
            run_id = db.execute(
                "INSERT INTO match_runs(user_id,map_code,code_type,match_time,delay,"
                "rounds,concurrency,status,total_bots,started_at,job_id) "
                "VALUES(?,?,?,?,?,?,?,'starting',?,?,?)",
                (OWNER_ID, row['map_code'], row['code_type'], mt, delay, rounds,
                 conc, len(accounts), now_stamp, bid)).lastrowid
            for part in _chunks(ids):
                marks = ','.join('?' for _ in part)
                db.execute(
                    f"UPDATE bot_accounts SET status='idle',fail_streak=0,"
                    f"last_error=NULL WHERE user_id=? AND id IN ({marks})",
                    (OWNER_ID, *part))
            interval = max(1, min(1440, int(row['restart_interval_minutes'] or 30)))
            auto_value = 1 if enable_auto_restart else int(row['auto_restart'] or 0)
            db.execute(
                'UPDATE shappno_batches SET run_id=?,status=?,concurrency=?,'
                'match_time=?,delay=?,rounds=?,auto_restart=?,next_restart_at=? WHERE id=?',
                (run_id, 'starting', s['concurrency_pref'], mt, delay, rounds,
                 auto_value, time.time() + interval * 60, bid))
            db.commit()
        try:
            get_manager().start(
                run_id=run_id, user_id=OWNER_ID, accounts=accounts,
                map_code=row['map_code'], match_time=mt, delay=delay, rounds=rounds,
                concurrency=conc,
                like_api_url=os.environ.get(
                    'LIKE_API_URL',
                    'https://clientbp.freefireind.in/SendWorkshopLike').strip(),
                job_id=bid, allow_multiple=True, queue_owned=False)
        except Exception as exc:
            with dbconn() as db:
                db.execute(
                    "UPDATE match_runs SET status='failed',error=?,stopped_at=? WHERE id=?",
                    (str(exc), stamp(), run_id))
                db.execute(
                    "UPDATE shappno_batches SET status='ready' WHERE id=?", (bid,))
                db.commit()
            raise
        return run_id


def _upsert_accounts(db, parsed):
    ts = stamp()
    uid_to_id = {}
    uids = [uid for uid, _ in parsed]
    for part in _chunks(uids):
        marks = ','.join('?' for _ in part)
        for r in db.execute(
                f'SELECT id,uid FROM bot_accounts WHERE user_id=? AND uid IN ({marks})',
                (OWNER_ID, *part)).fetchall():
            uid_to_id[r['uid']] = int(r['id'])
    new_rows, old_rows = [], []
    for uid, pw in parsed:
        aid = uid_to_id.get(uid)
        if aid is None:
            new_rows.append((OWNER_ID, uid, pw, ts, ts))
        else:
            old_rows.append((pw, ts, aid))
    if new_rows:
        db.executemany(
            "INSERT INTO bot_accounts(user_id,uid,password,status,created_at,updated_at) "
            "VALUES(?,?,?,'idle',?,?)", new_rows)
    if old_rows:
        db.executemany(
            "UPDATE bot_accounts SET password=?,status='idle',fail_streak=0,"
            "last_error=NULL,updated_at=? WHERE id=?", old_rows)
    uid_to_id.clear()
    for part in _chunks(uids):
        marks = ','.join('?' for _ in part)
        for r in db.execute(
                f'SELECT id,uid FROM bot_accounts WHERE user_id=? AND uid IN ({marks})',
                (OWNER_ID, *part)).fetchall():
            uid_to_id[r['uid']] = int(r['id'])
    return [uid_to_id[uid] for uid in uids]


class Handler(BaseHTTPRequestHandler):
    server_version = 'SHAPPNO-Local/2.0'
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def send_json(self, data, status=200):
        raw = json.dumps(data, ensure_ascii=False, separators=(',', ':')).encode()
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    def _send_file(self, filename, content_type, cache='no-cache'):
        try:
            raw = (ROOT / filename).read_bytes()
        except OSError:
            self.send_error(404)
            return
        try:
            self.send_response(200)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Cache-Control', cache)
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    def read_body(self):
        try:
            n = int(self.headers.get('Content-Length', '0') or 0)
        except ValueError as exc:
            raise ValueError('Invalid Content-Length.') from exc
        if n < 0 or n > MAX_BODY:
            raise ValueError('Upload is too large (maximum 24 MB).')
        return self.rfile.read(n) if n else b''

    def parse_input(self, body):
        ctype = self.headers.get('Content-Type', '')
        if 'application/json' in ctype:
            try:
                return json.loads(body or b'{}'), ''
            except Exception:
                return {}, ''
        if 'multipart/form-data' in ctype:
            msg = BytesParser(policy=default).parsebytes(
                (f'Content-Type: {ctype}\r\nMIME-Version: 1.0\r\n\r\n').encode() + body)
            fields, filetext = {}, ''
            for part in msg.iter_parts():
                name = part.get_param('name', header='content-disposition')
                payload = part.get_payload(decode=True) or b''
                if name == 'file' and part.get_filename():
                    if not part.get_filename().lower().endswith('.txt'):
                        raise ValueError('Upload a .txt file.')
                    filetext = payload.decode('utf-8-sig', 'replace')
                elif name:
                    fields[name] = payload.decode('utf-8-sig', 'replace')
            if filetext:
                fields['accounts_text'] = filetext
            return fields, ''
        return {}, ''

    def do_GET(self):
        try:
            self._do_GET()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:
            self.send_json({'error': str(exc)}, 500)

    def _do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == '/health':
            try:
                with dbconn() as db:
                    db.execute('SELECT 1').fetchone()
                self.send_json({'status': 'ok', 'service': 'shappno-dashboard'})
            except Exception:
                self.send_json({'status': 'error', 'service': 'shappno-dashboard'}, 503)
            return
        if path == '/':
            self._send_file('index.html', 'text/html; charset=utf-8', 'no-cache')
            return
        if path == '/manifest.webmanifest':
            self._send_file('manifest.webmanifest', 'application/manifest+json', 'no-cache')
            return
        if path == '/sw.js':
            self._send_file('sw.js', 'application/javascript; charset=utf-8', 'no-cache')
            return
        if path == '/icon.svg':
            raw = (b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">'
                   b'<rect width="64" height="64" rx="14" fill="#0c1220"/>'
                   b'<path d="M16 20h32v7H24v5h20v7H24v5h24v7H16z" fill="#22d3ee"/></svg>')
            self.send_response(200)
            self.send_header('Content-Type', 'image/svg+xml')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        if path == '/api/batches':
            mgr = get_manager()
            handles = mgr.handles_for(OWNER_ID)
            with dbconn() as db:
                rows = db.execute(
                    'SELECT * FROM shappno_batches WHERE deleted=0 '
                    'ORDER BY created_at DESC').fetchall()
                batches = [batch_json(db, r, handles) for r in rows]
                total_points = int(db.execute(
                    'SELECT COALESCE(SUM(points),0) FROM match_runs WHERE user_id=?',
                    (OWNER_ID,)).fetchone()[0])
            summary = {
                'total_batches': len(batches),
                'running': sum(1 for b in batches if b['status'] == 'running'),
                'total_accounts': sum(b['accounts_total'] for b in batches),
                'online': sum(b['online'] for b in batches),
                'joined': sum(b['joined'] for b in batches),
                'likes': sum(b['likes'] for b in batches),
                'total_points': total_points,
            }
            self.send_json({'batches': batches, 'summary': summary,
                            'runtime': runtime_info()})
            return
        if path == '/api/stats':
            with dbconn() as db:
                rows = db.execute(
                    'SELECT * FROM shappno_batches WHERE deleted=0').fetchall()
                handles = get_manager().handles_for(OWNER_ID)
                active = sum(1 for r in rows if _live_handles(handles, r['id']))
                total = sum(len(json.loads(r['account_ids'])) for r in rows)
                points = db.execute(
                    'SELECT COALESCE(SUM(points),0) FROM match_runs WHERE user_id=?',
                    (OWNER_ID,)).fetchone()[0]
                online = sum(h.runner.snapshot()['online'] for h in handles
                             if h.thread.is_alive())
                self.send_json({'total_batches': len(rows), 'running': active,
                                'total_accounts': total, 'total_points': points,
                                'online': online})
            return
        if path.startswith('/api/batches/') and path.endswith('/logs'):
            bid = path.split('/')[3]
            q = parse_qs(parsed.query)
            try:
                after_id = max(0, int((q.get('after_id') or ['0'])[0]))
                limit = max(1, min(300, int((q.get('limit') or ['200'])[0])))
            except ValueError:
                self.send_json({'error': 'Invalid log cursor.'}, 400)
                return
            with dbconn() as db:
                if not db.execute('SELECT 1 FROM shappno_batches WHERE id=?',
                                  (bid,)).fetchone():
                    self.send_json({'error': 'Batch not found.'}, 404)
                    return
                if after_id > 0:
                    rows = db.execute(
                        'SELECT id,level,message,created_at FROM bot_logs '
                        'WHERE user_id=? AND job_id=? AND id>? ORDER BY id ASC LIMIT ?',
                        (OWNER_ID, bid, after_id, limit)).fetchall()
                else:
                    rows = db.execute(
                        'SELECT id,level,message,created_at FROM bot_logs '
                        'WHERE user_id=? AND job_id=? ORDER BY id DESC LIMIT ?',
                        (OWNER_ID, bid, limit)).fetchall()[::-1]
                logs = [dict(r) for r in rows]
                self.send_json({'logs': logs,
                                'last_id': logs[-1]['id'] if logs else after_id})
            return
        self.send_json({'error': 'Not found.'}, 404)

    def do_POST(self):
        try:
            path = urlparse(self.path).path
            body = self.read_body()
            data, _ = self.parse_input(body)
            self._do_POST(path, data)
        except ValueError as exc:
            self.send_json({'error': str(exc)}, 400)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:
            self.send_json({'error': str(exc)}, 500)

    def _do_POST(self, path, data):
        if path == '/api/batches':
            map_raw = (data.get('map_code') or data.get('map') or '').strip()
            if not map_raw:
                self.send_json({'error': 'Map code is required.'}, 400)
                return
            try:
                map_code, is_craftland = parse_map_code(map_raw)
                kind = 'CRAFTLAND' if is_craftland else 'BR'
                parsed = parse_accounts(data.get('accounts_text', ''))
            except Exception as exc:
                self.send_json({'error': str(exc)}, 400)
                return
            bid = uuid.uuid4().hex[:12]
            title = (data.get('title') or f'MAP {map_code}').strip()[:80] or f'MAP {map_code}'
            with LOCK, dbconn() as db:
                ids = _upsert_accounts(db, parsed)
                db.execute(
                    "INSERT INTO shappno_batches(id,title,map_code,code_type,"
                    "account_ids,status,created_at,concurrency) "
                    "VALUES(?,?,?,?,?,'ready',?,0)",
                    (bid, title, map_code, kind,
                     json.dumps(ids, separators=(',', ':')), stamp()))
                db.commit()
                row = db.execute('SELECT * FROM shappno_batches WHERE id=?',
                                 (bid,)).fetchone()
                self.send_json({'batch': batch_json(db, row), 'imported': len(ids)})
            return

        if path == '/api/system/start-all':
            with dbconn() as db:
                bids = [r['id'] for r in db.execute(
                    'SELECT id FROM shappno_batches WHERE deleted=0 '
                    'ORDER BY created_at ASC').fetchall()]
            started, skipped, errors = 0, 0, []
            for bid in bids:
                try:
                    launch_batch(bid, enable_auto_restart=True)
                    started += 1
                except Exception as exc:
                    if 'already running' in str(exc).lower():
                        skipped += 1
                    else:
                        errors.append(f'{bid}: {exc}')
            self.send_json({'ok': not errors or started > 0, 'started': started,
                            'skipped': skipped, 'errors': errors[:10]})
            return

        if path == '/api/system/stop-all':
            handles = [h for h in get_manager().handles_for(OWNER_ID)
                       if h.thread.is_alive()]
            for h in handles:
                h.runner.request_stop()
            with dbconn() as db:
                db.execute('UPDATE shappno_batches SET auto_restart=0 WHERE deleted=0')
                db.commit()
            self.send_json({'ok': True, 'stopped': len(handles)})
            return

        if not path.startswith('/api/batches/'):
            self.send_json({'error': 'Not found.'}, 404)
            return
        parts = path.split('/')
        if len(parts) < 5:
            self.send_json({'error': 'Not found.'}, 404)
            return
        bid, action = parts[3], parts[4]

        if action == 'start':
            try:
                run_id = launch_batch(bid, data, enable_auto_restart=True)
            except RuntimeError as exc:
                msg = str(exc)
                self.send_json({'error': msg}, 409 if 'already running' in msg else 500)
                return
            except ValueError as exc:
                self.send_json({'error': str(exc)}, 400)
                return
            self.send_json({'ok': True, 'run_id': run_id})
            return

        if action == 'runtime-settings':
            with dbconn() as db:
                row = db.execute(
                    'SELECT * FROM shappno_batches WHERE id=? AND deleted=0',
                    (bid,)).fetchone()
                if not row:
                    self.send_json({'error': 'Batch not found.'}, 404)
                    return
                count = len(json.loads(row['account_ids'] or '[]'))
                s = _clean_run_settings(data, row, count)
                db.execute(
                    'UPDATE shappno_batches SET concurrency=?,match_time=?,delay=?,'
                    'rounds=? WHERE id=?',
                    (s['concurrency_pref'], s['match_time'], s['delay'],
                     s['rounds'], bid))
                db.commit()
            self.send_json({'ok': True, 'concurrency': s['concurrency_pref'],
                            'effective_concurrency': s['concurrency'],
                            'match_time': s['match_time'], 'delay': s['delay'],
                            'rounds': s['rounds']})
            return

        if action == 'restart-settings':
            try:
                interval = max(1, min(1440, int(data.get('interval_minutes', 30))))
            except (TypeError, ValueError):
                self.send_json({'error': 'Enter a whole number from 1 to 1440 minutes.'}, 400)
                return
            with dbconn() as db:
                row = db.execute(
                    'SELECT id,auto_restart FROM shappno_batches WHERE id=? AND deleted=0',
                    (bid,)).fetchone()
                if not row:
                    self.send_json({'error': 'Batch not found.'}, 404)
                    return
                enabled = (1 if bool(data['auto_restart']) else 0) if 'auto_restart' in data else int(row['auto_restart'] or 0)
                next_at = time.time() + interval * 60 if enabled else 0
                db.execute(
                    'UPDATE shappno_batches SET restart_interval_minutes=?,'
                    'auto_restart=?,next_restart_at=? WHERE id=?',
                    (interval, enabled, next_at, bid))
                db.commit()
            self.send_json({'ok': True, 'interval_minutes': interval,
                            'auto_restart': bool(enabled)})
            return

        if action == 'restart':
            handles = [h for h in get_manager().handles_for(OWNER_ID)
                       if h.runner.job_id == bid and h.thread.is_alive()]
            for h in handles:
                h.runner.request_stop()
            deadline = time.monotonic() + 25.0
            for h in handles:
                h.join(max(0.0, deadline - time.monotonic()))
            if any(h.thread.is_alive() for h in handles):
                self.send_json({'error': 'Stop is still in progress; retry Restart shortly.'}, 409)
                return
            try:
                run_id = launch_batch(bid, enable_auto_restart=True)
                self.send_json({'ok': True, 'restarted': True, 'run_id': run_id})
            except ValueError as exc:
                self.send_json({'error': str(exc)}, 400)
            except Exception as exc:
                self.send_json({'error': str(exc)}, 500)
            return

        if action == 'stop':
            handles = [h for h in get_manager().handles_for(OWNER_ID)
                       if h.runner.job_id == bid and h.thread.is_alive()]
            for h in handles:
                h.runner.request_stop()
            with dbconn() as db:
                db.execute('UPDATE shappno_batches SET auto_restart=0 WHERE id=?', (bid,))
                db.commit()
            self.send_json({'ok': True, 'stopping': len(handles)} if handles
                           else {'error': 'Batch is not running.'},
                           200 if handles else 409)
            return

        self.send_json({'error': 'Not found.'}, 404)

    def do_DELETE(self):
        try:
            path = urlparse(self.path).path
            if not path.startswith('/api/batches/'):
                self.send_json({'error': 'Not found.'}, 404)
                return
            bid = path.split('/')[3]
            with LOCK, dbconn() as db:
                row = db.execute(
                    'SELECT * FROM shappno_batches WHERE id=? AND deleted=0',
                    (bid,)).fetchone()
                if not row:
                    self.send_json({'error': 'Batch not found.'}, 404)
                    return
                for h in get_manager().handles_for(OWNER_ID):
                    if h.runner.job_id == bid and h.thread.is_alive():
                        h.runner.request_stop()
                ids = set(json.loads(row['account_ids'] or '[]'))
                used = set()
                for other in db.execute(
                        'SELECT account_ids FROM shappno_batches WHERE deleted=0'):
                    used.update(json.loads(other['account_ids'] or '[]'))
                remove_ids = list(ids - used)
                db.execute('UPDATE shappno_batches SET deleted=1 WHERE id=?', (bid,))
                db.execute('DELETE FROM bot_logs WHERE user_id=? AND job_id=?',
                           (OWNER_ID, bid))
                for part in _chunks(remove_ids):
                    marks = ','.join('?' for _ in part)
                    db.execute(
                        f'DELETE FROM bot_accounts WHERE user_id=? AND id IN ({marks})',
                        (OWNER_ID, *part))
                db.commit()
            self.send_json({'ok': True})
        except Exception as exc:
            self.send_json({'error': str(exc)}, 500)


def auto_restart_loop():
    while True:
        try:
            now = time.time()
            with dbconn() as db:
                due = db.execute(
                    'SELECT id FROM shappno_batches WHERE deleted=0 AND '
                    'auto_restart=1 AND next_restart_at>0 AND next_restart_at<=?',
                    (now,)).fetchall()
            for item in due:
                bid = item['id']
                handles = [h for h in get_manager().handles_for(OWNER_ID)
                           if h.runner.job_id == bid and h.thread.is_alive()]
                if handles:
                    for h in handles:
                        h.runner.request_stop()
                    deadline = time.monotonic() + 8.0
                    for h in handles:
                        h.join(max(0.0, deadline - time.monotonic()))
                    if any(h.thread.is_alive() for h in handles):
                        continue
                try:
                    launch_batch(bid)
                except Exception as exc:
                    with dbconn() as db:
                        db.execute(
                            'UPDATE shappno_batches SET next_restart_at=? '
                            'WHERE id=? AND auto_restart=1',
                            (time.time() + 60, bid))
                        db.commit()
                    print(f'Auto-restart {bid} deferred: {exc}', flush=True)
        except Exception as exc:
            print(f'Auto-restart monitor error: {exc}', flush=True)
        time.sleep(5)


def serve():
    raise_fd_limit(65535)
    init_db()
    threading.Thread(target=auto_restart_loop, name='shappno-auto-restart',
                     daemon=True).start()
    host = os.environ.get('SHAPPNO_HOST', '0.0.0.0')
    port = int(os.environ.get('PORT', '5000'))

    class Server(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    print(f'SHAPPNO dashboard: http://{host}:{port}', flush=True)
    Server((host, port), Handler).serve_forever()


if __name__ == '__main__':
    serve()

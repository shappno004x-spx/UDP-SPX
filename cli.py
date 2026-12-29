#!/usr/bin/env python3
"""SHAPPNO — interactive terminal edition (no web server)."""
from __future__ import annotations
import json, os, re, sqlite3, sys, time, shutil, random, subprocess, webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
WEB = ROOT
sys.path.insert(0, str(WEB))
sys.path.insert(0, str(ROOT))
from envloader import load_env, migrate_legacy_caps
load_env(ROOT / '.env', WEB / '.env')
migrate_legacy_caps()
os.environ.setdefault('JNL_EMBEDDED_WORKER', '0')
os.environ.setdefault('JNL_TG_BOT', '0')
os.environ.setdefault('JNL_POOL_MONITOR', '0')
os.environ.setdefault('JNL_TG_BACKUP', '0')
os.environ.setdefault('JNL_ROTATION', '0')

try:
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    from rich.prompt import Prompt, IntPrompt
    from rich.live import Live
    from rich.layout import Layout
    from rich.text import Text
    from rich import box
except ImportError:
    print('Missing terminal UI dependency. Run: pip install -r requirements.txt')
    raise SystemExit(1)
from werkzeug.security import check_password_hash, generate_password_hash
import schema
from runner import RunnerManager

DATA_DIR = Path(os.environ.get('JNL_DATA_DIR', str(ROOT / 'instance'))).expanduser()
DB_PATH = DATA_DIR / 'jnlnalso.db'
LEGACY_DB_PATH = DATA_DIR / 'xnfcrafts.db'
CHANNEL_URL = 'https://www.youtube.com/'
# Add your video URL here later. Leave empty until you are ready.
VIDEO_URL = ''
console = Console()
manager = RunnerManager()
current_user = None


def dbconn():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=20)
    c.row_factory = sqlite3.Row
    c.execute('PRAGMA foreign_keys=ON')
    c.execute('PRAGMA busy_timeout=20000')
    return c


def init_db():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not DB_PATH.exists() and LEGACY_DB_PATH.exists():
        shutil.copy2(LEGACY_DB_PATH, DB_PATH)
    with dbconn() as db:
        schema.ensure_schema(db, stamp=now())
        db.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('registration_open','1')")
        db.commit()


def now():
    return time.strftime('%Y-%m-%d %H:%M:%S')


def pause():
    Prompt.ask('\n[dim]Press Enter to continue[/dim]', default='')


def header():
    console.clear()
    console.print(Panel.fit('[bold bright_cyan]M A S H U K[/bold bright_cyan]\n[dim]PROFESSIONAL TERMINAL CONTROL SYSTEM[/dim]\n[bold white]MADE BY SHAPPNO[/bold white]', border_style='bright_cyan', padding=(1, 5)))


def map_code(raw):
    code = raw.strip().lstrip('#').strip()
    if code.upper().startswith('FREEFIRE'):
        code = code[len('FREEFIRE'):].split('/', 1)[0]
        if len(code) != 36: raise ValueError('Craftland ID must contain 36 characters.')
        return code, 'CRAFTLAND'
    if len(code) == 36: return code, 'CRAFTLAND'
    if len(code) == 6: return code.upper(), 'BR'
    raise ValueError('Use a 6-character BR code or 36-character Craftland ID.')


def _center_screen(lines, style="bright_cyan"):
    width, height = shutil.get_terminal_size((100, 30))
    console.clear()
    for _ in range(max(0, (height-len(lines))//2)): console.print()
    for line in lines: console.print(line, style=style, justify="center", width=width)


def open_youtube(url: str):
    """Open a YouTube URL in the device handler when possible."""
    if not url:
        return
    console.print(f"\n[bold cyan]Opening YouTube:[/bold cyan] {url}")
    # Termux can hand HTTPS links to the Android YouTube app if installed.
    try:
        if shutil.which('termux-open-url'):
            subprocess.Popen(['termux-open-url', url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return
        if os.environ.get('ANDROID_ROOT') and shutil.which('am'):
            subprocess.Popen(['am', 'start', '-a', 'android.intent.action.VIEW', '-d', url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return
        if os.environ.get('DISPLAY') or sys.platform == 'darwin' or os.name == 'nt':
            webbrowser.open(url)
            return
    except Exception:
        pass
    console.print('[dim]Open the link on the device running this terminal. A remote VPS cannot launch the YouTube app on your phone.[/dim]')


def _animated_intro_frame(stage, frame, remaining):
    """Draw one frame of the seven-second SHAPPNO boot animation."""
    width = max(34, min(shutil.get_terminal_size((80, 24)).columns - 4, 72))
    console.clear()
    console.print()
    title = f"SHAPPNO  //  BOOT SEQUENCE  //  {remaining:02d}s"
    console.print(Panel.fit(
        f"[bold bright_cyan]{title}[/bold bright_cyan]\n"
        f"[dim]{stage['label']}[/dim]",
        border_style="bright_cyan" if frame % 2 == 0 else "bright_magenta",
        padding=(1, 3), width=min(width, 62)
    ), justify="center")

    if stage['kind'] == 'matrix':
        term_width = max(28, min(width - 8, 58))
        glyphs = "01アイウエオカキクケコ"
        rows = []
        for _ in range(7):
            rows.append("".join(random.choice(glyphs) if random.random() < .28 else " " for _ in range(term_width)))
        console.print("\n".join(f"[green]{line}[/green]" for line in rows), highlight=False, justify="center")
    elif stage['kind'] == 'logo':
        logo = "M A S H U K"
        shift = frame % 3
        style = ("bold bright_cyan", "bold magenta", "bold bright_green")[shift]
        console.print(f"\n[{style}]{logo}[/{style}]\n", justify="center")
        console.print("[dim]D E V E L O P E D   B Y   M A S H U K[/dim]", justify="center")
    elif stage['kind'] == 'diagnostics':
        checks = [
            ("SYSTEM", "ONLINE"), ("NETWORK", "CONNECTED"),
            ("SECURITY", "ACTIVE"), ("INTERFACE", "READY"),
            ("BRAND", "SHAPPNO")
        ]
        body = "\n".join(f"[white]{name:<12}[/white] : [bold bright_green]{value}[/bold bright_green]" for name, value in checks[:min(5, frame + 2)])
        console.print(Panel(body, title="[bright_cyan]SYSTEM DIAGNOSTICS[/bright_cyan]", border_style="bright_cyan", padding=(1, 3)), justify="center")
    elif stage['kind'] == 'glitch':
        for _ in range(5):
            bar = "".join(random.choice("░▒▓█─") for _ in range(30))
            console.print(f"[{'bright_cyan' if random.random() > .5 else 'magenta'}]{bar}[/]", justify="center")
        console.print("\n[bold bright_cyan]SHAPPNO[/bold bright_cyan]", justify="center")
    else:
        console.print(f"\n[bold bright_cyan]{stage['message']}[/bold bright_cyan]", justify="center")
        console.print("[bold green]>>> SHAPPNO SYSTEM READY <<<[/bold green]", justify="center")

    progress = min(100, int((frame + 1) / 5 * 100))
    filled = int(progress / 5)
    console.print("\n[bright_cyan]" + "█" * filled + "[dim]" + "─" * (20 - filled) + f"[/dim] [white]{progress:3d}%[/white]", justify="center")
    console.print("[dim]SECURE ACCESS INITIALIZATION[/dim]", justify="center")


def _fullscreen_splash_frame(frame, stage_index):
    """Borderless, full-terminal SHAPPNO splash inspired by the supplied phone screenshot."""
    from rich.text import Text
    size = console.size
    width, height = max(30, size.width), max(12, size.height)
    canvas = [[" " for _ in range(width)] for _ in range(height)]
    colors = [[None for _ in range(width)] for _ in range(height)]

    # Sparse animated Matrix characters behind the logo.
    glyphs = "01アイウエオカキクケコ"
    for _ in range(max(40, width * height // 18)):
        x = random.randrange(width)
        y = random.randrange(height)
        canvas[y][x] = random.choice(glyphs)
        colors[y][x] = "green" if random.random() < .75 else "bright_green"

    # Keep the clean central logo area readable, as in the reference image.
    logo = "SHAPPNO"
    logo_y = max(1, min(height - 4, int(height * .34)))
    logo_x = max(0, (width - len(logo) * 2) // 2)
    palette = ["bright_green", "green", "bright_cyan", "cyan", "blue", "bright_magenta", "magenta", "bright_magenta", "bright_cyan", "bright_green"]
    for i, char in enumerate(logo):
        x = logo_x + i * 2
        if x < width:
            canvas[logo_y][x] = char
            colors[logo_y][x] = palette[i % len(palette)]
            if x + 1 < width:
                canvas[logo_y][x + 1] = char
                colors[logo_y][x + 1] = palette[i % len(palette)]

    subtitle = "D E V E L O P E D   B Y   M A S H U K"
    sub_y = min(height - 2, logo_y + 2)
    sub_x = max(0, (width - len(subtitle)) // 2)
    for i, char in enumerate(subtitle):
        if sub_x + i < width:
            canvas[sub_y][sub_x + i] = char
            colors[sub_y][sub_x + i] = "bright_black"

    # Render a full-screen text canvas with no panels, borders, or progress bars.
    output = Text()
    for y, row in enumerate(canvas):
        x = 0
        while x < width:
            style = colors[y][x]
            run = x + 1
            while run < width and colors[y][run] == style:
                run += 1
            output.append("".join(row[x:run]), style=style or "black")
            x = run
        if y < height - 1:
            output.append("\n")
    return output


def intro():
    """Seven-second borderless full-screen splash."""
    if os.environ.get("JNL_SKIP_INTRO", "").strip().lower() in {"1", "true", "yes"}:
        return

    # Use the terminal's alternate full-screen buffer (Termux compatible).
    # The splash remains intentionally minimal: black background, animated
    # Matrix particles, centered SHAPPNO logo and subtle developer line.
    try:
        # Run every splash effect together for one total seven-second window.
        # Deadline-based pacing avoids adding an extra 0.2s after each render.
        duration = 7.0
        fps = 10
        frame_count = int(duration * fps)
        started = time.monotonic()
        with Live(_fullscreen_splash_frame(0, 0), console=console,
                  screen=True, auto_refresh=False, vertical_overflow="crop") as live:
            for frame in range(frame_count):
                live.update(_fullscreen_splash_frame(frame, frame // 5), refresh=True)
                next_frame = started + (frame + 1) / fps
                delay = next_frame - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            # Hold the final frame until the seven-second intro is complete.
            remaining = started + duration - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
    except (KeyboardInterrupt, EOFError):
        raise
    return


def prepare_local_user():
    """Create a hidden local owner row required by the existing database schema."""
    global current_user
    with dbconn() as db:
        row=db.execute("SELECT * FROM users WHERE username='__jnl_local__'").fetchone()
        if row is None:
            # Reuse the first legacy account so its saved account pool/history remains visible.
            row=db.execute("SELECT * FROM users ORDER BY id LIMIT 1").fetchone()
        if row is None:
            import secrets
            from werkzeug.security import generate_password_hash
            cur=db.execute("INSERT INTO users(username,password_hash,role,status,created_at) VALUES(?,?,'admin','approved',?)",('__jnl_local__',generate_password_hash(secrets.token_urlsafe(48)),now()))
            db.commit(); row=db.execute('SELECT * FROM users WHERE id=?',(cur.lastrowid,)).fetchone()
        current_user=dict(row)

def counts():
    with dbconn() as db:
        return db.execute("SELECT COUNT(*) total, SUM(status='idle') idle, SUM(status='online') playing, SUM(status='offline') offline FROM bot_accounts WHERE user_id=?", (current_user['id'],)).fetchone()


def upload_accounts():
    header(); console.print('[bold]Import account list[/bold]')
    path = Prompt.ask('Path to JSON/TXT file')
    try: raw = Path(path).expanduser().read_text(encoding='utf-8-sig')
    except Exception as e: console.print(f'[red]Cannot read file: {e}[/red]'); pause(); return
    try:
        data = json.loads(raw)
        if isinstance(data, dict):
            for key in ('accounts','data','users','ids','list'):
                if isinstance(data.get(key), list): data = data[key]; break
        if not isinstance(data, list): raise ValueError('JSON must contain a list of accounts.')
        accounts = []
        for item in data:
            if isinstance(item, dict):
                uid = str(item.get('uid') or item.get('id') or '').strip()
                pwd = str(item.get('password') or item.get('pass') or '').strip()
                if uid and pwd: accounts.append((uid,pwd))
    except json.JSONDecodeError:
        accounts=[]
        for line in raw.splitlines():
            line=line.strip()
            if not line or line.startswith('#'): continue
            parts=re.split(r'[\s|:,]+', line, maxsplit=1)
            if len(parts)==2 and all(parts): accounts.append(tuple(parts))
    unique={uid:(uid,pwd) for uid,pwd in accounts}
    accounts=list(unique.values())
    if not accounts: console.print('[yellow]No valid UID/password pairs found.[/yellow]'); pause(); return
    confirm=Prompt.ask(f'Replace your existing list with {len(accounts)} accounts? [y/N]', default='n')
    if confirm.lower()!='y': return
    stamp=now()
    with dbconn() as db:
        db.execute('DELETE FROM bot_accounts WHERE user_id=?',(current_user['id'],))
        db.executemany("INSERT INTO bot_accounts(user_id,uid,password,status,created_at,updated_at) VALUES(?,?,?,'idle',?,?)", [(current_user['id'],u,p,stamp,stamp) for u,p in accounts])
        db.commit()
    console.print(f'[green]Imported {len(accounts)} unique accounts.[/green]'); pause()


def _live_session_render(run_id, started_at, frame):
    """Full-screen animated session monitor; display-only, does not alter runner actions."""
    width = shutil.get_terminal_size((90, 30)).columns
    matrix_width = max(24, min(width - 12, 76))
    glyphs = "01アイウエオカキクケコ"
    rain = []
    for _ in range(4):
        rain.append("".join(random.choice(glyphs) if random.random() < .22 else " " for _ in range(matrix_width)))
    matrix = Text("\n".join(rain), style="green dim", justify="center")
    logo_style = ("bold bright_cyan", "bold bright_green", "bold bright_magenta")[frame % 3]
    brand = Text("M A S H U K", style=logo_style, justify="center")

    with dbconn() as db:
        rows = db.execute(
            "SELECT level,message,created_at FROM bot_logs WHERE user_id=? ORDER BY id DESC LIMIT 18",
            (current_user['id'],)
        ).fetchall()
        run = db.execute("SELECT status,joined,total_bots,points FROM match_runs WHERE id=?", (run_id,)).fetchone()

    log_table = Table(expand=True, box=box.SIMPLE, show_header=True, header_style="bold bright_cyan")
    log_table.add_column("TIME", width=9, no_wrap=True)
    log_table.add_column("LEVEL", width=9, no_wrap=True)
    log_table.add_column("LIVE SESSION OUTPUT", ratio=1)
    for row in reversed(rows):
        level = str(row['level'] or 'INFO').upper()
        msg = str(row['message'] or '')
        # Normalize legacy branding only in the presentation layer.
        msg = msg.replace("XNF LIVE", "SHAPPNO").replace("XNF", "SHAPPNO")
        color = "bright_green" if level in {"OK", "SUCCESS"} else "bright_yellow" if level in {"WARN", "WARNING"} else "white"
        log_table.add_row(str(row['created_at'] or '')[-8:], f"[{color}]{level}[/{color}]", Text(msg, style=color))
    if not rows:
        log_table.add_row("--:--:--", "[dim]INFO[/dim]", "Waiting for session events...")

    status = run['status'] if run else 'unknown'
    joined = run['joined'] if run else 0
    total = run['total_bots'] if run else 0
    points = run['points'] if run else 0
    likes = manager.activity_counts(current_user['id']).get('likes', 0) if current_user else 0
    top = Panel(
        Text.assemble(("SHAPPNO", "bold bright_cyan"), ("  //  LIVE SESSION MONITOR", "bold white"),
                      (f"     RUN #{run_id}  ·  {status.upper()}", "bright_green")),
        border_style="bright_cyan"
    )
    matrix_panel = Panel(
        Text.assemble(matrix, Text("\n"), brand, Text("\n"),
                      ("M A T R I X   D A T A   S T R E A M", "green dim")),
        title="[bright_green]SYSTEM VISUALIZER[/bright_green]", border_style="green", padding=(0, 1)
    )
    stats = Panel(
        f"[bright_cyan]SESSION[/bright_cyan]  #{run_id}     [bright_green]STATUS[/bright_green]  {status.upper()}\n"
        f"[bright_cyan]JOINED[/bright_cyan]    {joined}/{total}       [bright_cyan]POINTS[/bright_cyan]  {points}       [bright_green]LIKES SENT[/bright_green]  {likes}\n"
        f"[dim]Started: {started_at}  ·  Ctrl+C returns to menu and stops the active runner.[/dim]",
        border_style="bright_cyan"
    )
    layout = Layout()
    layout.split_column(Layout(top, size=3), Layout(matrix_panel, size=9), Layout(stats, size=5), Layout(Panel(log_table, title="[bold bright_cyan]LIVE LOGS[/bold bright_cyan]", border_style="bright_cyan"), ratio=1))
    return layout


def live_session_screen(run_id):
    """Automatically open a full-screen animated log view after starting a session."""
    frame = 0
    started_at = time.strftime('%H:%M:%S')
    try:
        with Live(_live_session_render(run_id, started_at, frame), console=console,
                  screen=True, auto_refresh=False, vertical_overflow="crop") as live:
            while manager.is_running(current_user['id']):
                live.update(_live_session_render(run_id, started_at, frame), refresh=True)
                frame += 1
                time.sleep(.35)
            live.update(_live_session_render(run_id, started_at, frame), refresh=True)
            time.sleep(1.2)
    except KeyboardInterrupt:
        # Preserve the app's existing Ctrl+C shutdown behavior.
        raise


def start_run():
    header()
    if manager.is_running(current_user['id']): console.print('[yellow]A session is already running.[/yellow]'); pause(); return
    with dbconn() as db:
        rows=db.execute('SELECT * FROM bot_accounts WHERE user_id=? ORDER BY id',(current_user['id'],)).fetchall()
    if not rows: console.print('[yellow]Import accounts first.[/yellow]'); pause(); return
    try:
        map_id,kind=map_code(Prompt.ask('Map code'))
        match_time=float(Prompt.ask('Match duration in seconds',default='150'))
        delay=float(Prompt.ask('Delay between rounds (seconds)',default='3'))
        rounds=int(Prompt.ask('Rounds per account',default='1'))
        concurrency=int(Prompt.ask('Parallel accounts (0 = all)',default='0'))
        match_time=max(10,min(86400,match_time)); delay=max(0,min(86400,delay)); rounds=max(1,min(999999999,rounds)); concurrency=len(rows) if concurrency==0 else max(1,min(100000,concurrency))
    except Exception as e: console.print(f'[red]Invalid settings: {e}[/red]'); pause(); return
    with dbconn() as db:
        stamp=now()
        db.execute("UPDATE bot_accounts SET status='idle',fail_streak=0,last_error=NULL WHERE user_id=?",(current_user['id'],))
        cur=db.execute("INSERT INTO match_runs(user_id,map_code,code_type,match_time,delay,rounds,concurrency,status,total_bots,started_at) VALUES(?,?,?,?,?,?,?,'starting',?,?)",(current_user['id'],map_id,kind,match_time,delay,rounds,concurrency,len(rows),stamp))
        run_id=cur.lastrowid; db.commit()
    accounts=[dict(r) for r in rows]
    try:
        manager.start(run_id=run_id,user_id=current_user['id'],accounts=accounts,map_code=map_id,match_time=match_time,delay=delay,rounds=rounds,concurrency=concurrency,like_api_url=os.environ.get('LIKE_API_URL', 'https://clientbp.freefireind.in/SendWorkshopLike').strip())
        console.print(f'[green]Run #{run_id} started · {len(rows)} accounts · {kind}[/green]')
        time.sleep(.5)
        live_session_screen(run_id)
    except Exception as e:
        with dbconn() as db: db.execute("UPDATE match_runs SET status='failed',stopped_at=?,error=? WHERE id=?",(now(),str(e),run_id)); db.commit()
        console.print(f'[red]Could not start: {e}[/red]')
    pause()


def stop_run():
    if manager.is_running(current_user['id']):
        manager.stop(current_user['id'], wait=4)
        console.print('[yellow]Stop requested.[/yellow]')
    else: console.print('[dim]No active session.[/dim]')
    pause()


def show_status():
    header(); c=counts()
    t=Table(title='ACCOUNT POOL',box=box.ROUNDED)
    for col in ('Total','Idle','Playing','Offline'): t.add_column(col,justify='right')
    t.add_row(*(str(c[k] or 0) for k in ('total','idle','playing','offline')))
    console.print(t)
    with dbconn() as db:
        run=db.execute('SELECT * FROM match_runs WHERE user_id=? ORDER BY id DESC LIMIT 1',(current_user['id'],)).fetchone()
    if run:
        console.print(Panel(f"Run: [bold]#{run['id']}[/bold]  Status: [cyan]{run['status']}[/cyan]\nMap: {run['map_code']} ({run['code_type']})\nJoined: {run['joined']} / {run['total_bots']}  ·  Points: {run['points']}",title='LATEST SESSION'))
    console.print('Live runner: '+('[green]RUNNING[/green]' if manager.is_running(current_user['id']) else '[dim]idle[/dim]'))
    pause()


def show_logs():
    header()
    with dbconn() as db:
        rows=db.execute('SELECT level,message,created_at FROM bot_logs WHERE user_id=? ORDER BY id DESC LIMIT 40',(current_user['id'],)).fetchall()
    if not rows: console.print('[dim]No logs yet.[/dim]')
    for r in reversed(rows): console.print(f"[dim]{r['created_at']}[/dim] [{r['level']}] {r['message']}")
    pause()


def history():
    header(); t=Table(title='RECENT RUNS',box=box.SIMPLE)
    for col in ('ID','Map','Status','Joined','Bots','Started'): t.add_column(col)
    with dbconn() as db: rows=db.execute('SELECT id,map_code,status,joined,total_bots,started_at FROM match_runs WHERE user_id=? ORDER BY id DESC LIMIT 20',(current_user['id'],)).fetchall()
    for r in rows: t.add_row(str(r['id']),r['map_code'],r['status'],str(r['joined']),str(r['total_bots']),r['started_at'])
    console.print(t); pause()


def main():
    init_db(); intro(); prepare_local_user()
    while True:
        header(); c=counts()
        console.print("[bold bright_cyan]M A S H U K[/bold bright_cyan]",justify="center")
        console.print(f"Accounts: [cyan]{c['total'] or 0}[/cyan]  ·  Runner: {'[green]ACTIVE[/green]' if manager.is_running(current_user['id']) else '[dim]IDLE[/dim]'}",justify="center")
        menu='[1] Import / replace accounts\n[2] Start session\n[3] Stop session\n[4] Live status\n[5] View logs\n[6] Run history\n[0] Exit'
        console.print(Panel(menu,title='◆ SHAPPNO · CONTROL CENTER ◆',subtitle='MADE BY SHAPPNO  |  TERMINAL EDITION',border_style='bright_cyan',padding=(1,4)),justify='center')
        choice=Prompt.ask('Choose action',choices=['0','1','2','3','4','5','6'],default='4')
        if choice=='0':
            if manager.is_running(current_user['id']): manager.stop(current_user['id'],wait=4)
            break
        if choice=='1': upload_accounts()
        elif choice=='2': start_run()
        elif choice=='3': stop_run()
        elif choice=='4': show_status()
        elif choice=='5': show_logs()
        elif choice=='6': history()
    console.print('[cyan]SHAPPNO CLI closed. MADE BY SHAPPNO.[/cyan]')

if __name__=='__main__':
    try: main()
    except KeyboardInterrupt:
        if current_user and manager.is_running(current_user['id']): manager.stop(current_user['id'],wait=4)
        print('\nStopped.')

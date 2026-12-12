"""FastAPI admin panel and shared SQLite storage for the course quiz bot."""
from __future__ import annotations

import asyncio
import json
import os
import queue
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.templating import Jinja2Templates
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")
DB_PATH = Path(os.getenv("DATABASE_PATH", ROOT / "data" / "quiz.sqlite3"))
QUESTIONS_PATH = Path(os.getenv("QUESTIONS_PATH", ROOT / "data" / "questions.json"))
SOURCE_DIR = ROOT / "data" / "sources"
templates = Jinja2Templates(directory=str(Path(__file__).resolve().parent / "templates"))
generation_subscribers: set[tuple[asyncio.AbstractEventLoop, asyncio.Queue[str]]] = set()
generation_subscribers_lock = threading.Lock()

GENERATION_DEFAULTS = {
    "source_file": "data/sources/lab_methodology.pdf",
    "total_questions": "30",
    "max_llm_chunker_chars": "80000",
    "fallback_chunk_chars": "7000",
    "max_retries": "2",
    "enable_review": "true",
    "review_batch_size": "15",
    "prompt_id": os.getenv("GENERATION_PROMPT_ID", ""),
    "chunker_prompt_id": os.getenv("CHUNKER_PROMPT_ID", "fvtgspdg6m19288ltvbc"),
    "review_prompt_id": os.getenv("REVIEW_PROMPT_ID", ""),
}


def db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def publish_generation_state() -> None:
    with db() as con:
        state = con.execute("SELECT status,detail,updated_at FROM generation_state WHERE id=1").fetchone()
    if not state:
        return
    message = json.dumps(dict(state), ensure_ascii=False)
    with generation_subscribers_lock:
        subscribers = tuple(generation_subscribers)
    for loop, events in subscribers:
        def enqueue(target: asyncio.Queue[str] = events, payload: str = message) -> None:
            if target.full():
                try:
                    target.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            target.put_nowait(payload)
        try:
            loop.call_soon_threadsafe(enqueue)
        except RuntimeError:
            with generation_subscribers_lock:
                generation_subscribers.discard((loop, events))


def initialize() -> None:
    with db() as con:
        con.executescript("""
        CREATE TABLE IF NOT EXISTS students (
            id INTEGER PRIMARY KEY, telegram_id INTEGER NOT NULL UNIQUE,
            username TEXT, first_name TEXT, joined_at TEXT NOT NULL,
            platform TEXT NOT NULL DEFAULT 'telegram', platform_user_id TEXT
        );
        CREATE TABLE IF NOT EXISTS questions (
            id INTEGER PRIMARY KEY, prompt TEXT NOT NULL, reference_answer TEXT NOT NULL,
            section TEXT, source TEXT, checks TEXT, active INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS test_runs (
            id INTEGER PRIMARY KEY, student_id INTEGER NOT NULL REFERENCES students(id) ON DELETE CASCADE,
            question_ids TEXT NOT NULL, current_index INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL, started_at TEXT NOT NULL, finished_at TEXT,
            grading_json TEXT, grading_raw TEXT, total_score INTEGER, max_score INTEGER
        );
        CREATE TABLE IF NOT EXISTS answers (
            id INTEGER PRIMARY KEY, run_id INTEGER NOT NULL REFERENCES test_runs(id) ON DELETE CASCADE,
            question_id INTEGER NOT NULL REFERENCES questions(id), answer TEXT NOT NULL,
            score INTEGER, feedback TEXT, created_at TEXT NOT NULL,
            UNIQUE(run_id, question_id)
        );
        CREATE INDEX IF NOT EXISTS idx_runs_status ON test_runs(status);
        CREATE INDEX IF NOT EXISTS idx_answers_run ON answers(run_id);
        CREATE TABLE IF NOT EXISTS app_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS generation_state (
            id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL,
            detail TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL
        );
        """)
        student_columns = {row["name"] for row in con.execute("PRAGMA table_info(students)")}
        if "platform" not in student_columns:
            con.execute("ALTER TABLE students ADD COLUMN platform TEXT NOT NULL DEFAULT 'telegram'")
        if "platform_user_id" not in student_columns:
            con.execute("ALTER TABLE students ADD COLUMN platform_user_id TEXT")
        con.execute("UPDATE students SET platform_user_id=CAST(telegram_id AS TEXT) WHERE platform_user_id IS NULL")
        con.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_students_platform_user ON students(platform,platform_user_id)")
        for key, value in GENERATION_DEFAULTS.items():
            con.execute("INSERT OR IGNORE INTO app_settings(key,value) VALUES(?,?)", (key, value))
        con.execute("INSERT OR IGNORE INTO app_settings(key,value) VALUES('bot_platform',?)", (os.getenv("BOT_PLATFORM", "vk").strip().lower(),))
        con.execute("INSERT OR IGNORE INTO generation_state(id,status,detail,updated_at) VALUES(1,'idle','',?)", (datetime.now(timezone.utc).isoformat(),))
        if QUESTIONS_PATH.exists():
            data = json.loads(QUESTIONS_PATH.read_text(encoding="utf-8"))
            for q in data.get("questions", []):
                con.execute("""INSERT OR IGNORE INTO questions
                    (id,prompt,reference_answer,section,source,checks) VALUES (?,?,?,?,?,?)""",
                    (q["id"], q["question"], q["reference_answer"], q.get("section"), q.get("source"), q.get("checks")))


@asynccontextmanager
async def lifespan(_: FastAPI):
    initialize()
    yield


app = FastAPI(title="Панель тестирования", lifespan=lifespan)


@app.middleware("http")
async def disable_browser_cache(request: Request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    return response


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/generation/status")
def generation_status() -> dict[str, str]:
    with db() as con:
        state = con.execute("SELECT status,detail,updated_at FROM generation_state WHERE id=1").fetchone()
    if not state:
        return {"status": "idle", "detail": ""}
    if state["status"] == "running":
        try:
            last_update = datetime.fromisoformat(state["updated_at"])
            stale = datetime.now(timezone.utc) - last_update > timedelta(seconds=30)
        except (TypeError, ValueError):
            stale = True
        if stale:
            detail = "Предыдущий запуск прервался. Можно запустить генерацию повторно."
            with db() as con:
                con.execute("UPDATE generation_state SET status='error',detail=?,updated_at=? WHERE id=1",
                    (detail, datetime.now(timezone.utc).isoformat()))
            publish_generation_state()
            return {"status": "error", "detail": detail}
    return dict(state)


@app.get("/generation/events")
async def generation_events(request: Request):
    async def stream():
        loop = asyncio.get_running_loop()
        events: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        subscriber = (loop, events)
        with generation_subscribers_lock:
            generation_subscribers.add(subscriber)
        try:
            initial = generation_status()
            yield f"data: {json.dumps(initial, ensure_ascii=False)}\n\n"
            while not await request.is_disconnected():
                try:
                    message = await asyncio.wait_for(events.get(), timeout=20)
                    yield f"data: {message}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            with generation_subscribers_lock:
                generation_subscribers.discard(subscriber)

    return StreamingResponse(stream(), media_type="text/event-stream", headers={
        "Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no", "Connection": "keep-alive",
    })


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    with db() as con:
        students = con.execute("SELECT * FROM students ORDER BY joined_at DESC").fetchall()
        questions = con.execute("SELECT * FROM questions ORDER BY id").fetchall()
        runs = con.execute("""SELECT r.*, s.first_name, s.username, s.telegram_id, s.platform, s.platform_user_id,
            (SELECT COUNT(*) FROM answers a WHERE a.run_id=r.id) answer_count
            FROM test_runs r JOIN students s ON s.id=r.student_id ORDER BY r.id DESC LIMIT 100""").fetchall()
        counts = {row["status"]: row["n"] for row in con.execute("SELECT status,COUNT(*) n FROM test_runs GROUP BY status")}
        settings = {row["key"]: row["value"] for row in con.execute("SELECT key,value FROM app_settings")}
        generation = con.execute("SELECT * FROM generation_state WHERE id=1").fetchone()
    SOURCE_DIR.mkdir(parents=True, exist_ok=True)
    sources = sorted(p.relative_to(ROOT).as_posix() for p in SOURCE_DIR.iterdir() if p.is_file() and p.suffix.lower() in {".pdf", ".docx", ".txt", ".md"})
    return templates.TemplateResponse(request, "index.html", {"students": students, "questions": questions, "runs": runs, "counts": counts, "settings": settings, "sources": sources, "generation": generation})


@app.post("/settings/provider")
def set_provider(provider: str = Form(...)):
    provider = provider.strip().lower()
    if provider not in {"vk", "telegram"}:
        raise HTTPException(400, "Выберите VK или Telegram")
    if provider == "vk" and not os.getenv("VK_COMMUNITY_TOKEN", "").strip():
        raise HTTPException(400, "Добавьте VK_COMMUNITY_TOKEN в .env и перезапустите Docker")
    if provider == "telegram" and not os.getenv("TELEGRAM_BOT_TOKEN", "").strip():
        raise HTTPException(400, "Добавьте TELEGRAM_BOT_TOKEN в .env и перезапустите Docker")
    with db() as con:
        con.execute("INSERT INTO app_settings(key,value) VALUES('bot_platform',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (provider,))
    return RedirectResponse("/?notice=Канал тестирования сохранён", status_code=303)


@app.post("/generation/settings")
def save_generation_settings(
    source_file: str = Form(...), total_questions: int = Form(...), max_llm_chunker_chars: int = Form(...),
    fallback_chunk_chars: int = Form(...), max_retries: int = Form(...), review_batch_size: int = Form(...),
    enable_review: bool = Form(False), prompt_id: str = Form(""), chunker_prompt_id: str = Form(""), review_prompt_id: str = Form(""),
):
    source_path = (ROOT / source_file).resolve()
    if ROOT not in source_path.parents or not source_path.is_file() or source_path.suffix.lower() not in {".pdf", ".docx", ".txt", ".md"}:
        raise HTTPException(400, "Выберите существующий файл методички поддерживаемого формата")
    values = {
        "source_file": source_path.relative_to(ROOT).as_posix(), "total_questions": total_questions,
        "max_llm_chunker_chars": max_llm_chunker_chars, "fallback_chunk_chars": fallback_chunk_chars,
        "max_retries": max_retries, "review_batch_size": review_batch_size,
        "enable_review": str(enable_review).lower(), "prompt_id": prompt_id.strip(),
        "chunker_prompt_id": chunker_prompt_id.strip(), "review_prompt_id": review_prompt_id.strip(),
    }
    if not (1 <= total_questions <= 500 and 1000 <= max_llm_chunker_chars <= 1_000_000 and 500 <= fallback_chunk_chars <= 100_000 and 0 <= max_retries <= 10 and 1 <= review_batch_size <= 100):
        raise HTTPException(400, "Проверьте диапазоны числовых параметров")
    with db() as con:
        con.executemany("INSERT INTO app_settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", values.items())
    return RedirectResponse("/?notice=Параметры сохранены", status_code=303)


@app.post("/generation/upload")
async def upload_source(source_file: UploadFile = File(...)):
    suffix = Path(source_file.filename or "").suffix.lower()
    if suffix not in {".pdf", ".docx", ".txt", ".md"}:
        raise HTTPException(400, "Поддерживаются только PDF, DOCX, TXT и MD")
    SOURCE_DIR.mkdir(parents=True, exist_ok=True)
    safe_name = Path(source_file.filename or "methodology").name
    target = SOURCE_DIR / safe_name
    content = await source_file.read()
    if not content or len(content) > 30 * 1024 * 1024:
        raise HTTPException(400, "Файл пустой или превышает ограничение 30 МБ")
    target.write_bytes(content)
    return RedirectResponse("/", status_code=303)


def run_generation(settings: dict[str, str]) -> None:
    output_path = DB_PATH.parent / "generated_questions.json"
    input_path = (ROOT / settings["source_file"]).resolve()
    command = [sys.executable, "-u", str(ROOT / "scripts" / "generate_questions.py"), str(input_path), "--output", str(output_path)]
    for key in ("total_questions", "max_llm_chunker_chars", "fallback_chunk_chars", "max_retries", "review_batch_size", "prompt_id", "chunker_prompt_id", "review_prompt_id"):
        if settings.get(key):
            option = "--" + key.replace("_", "-")
            command.extend([option, settings[key]])
    if settings.get("enable_review") != "true":
        command.append("--no-review")
    try:
        process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace", bufsize=1)
        output_lines: queue.Queue[str | None] = queue.Queue()

        def read_output() -> None:
            assert process.stdout is not None
            for output_line in process.stdout:
                output_lines.put(output_line.rstrip())
            output_lines.put(None)

        reader = threading.Thread(target=read_output, daemon=True)
        reader.start()
        last_step = "Запускаю генератор"
        last_published_detail = "Генерация запущена"
        recent_output: list[str] = []
        reader_finished = False
        started = time.monotonic()
        last_heartbeat = started
        while not reader_finished or process.poll() is None:
            if time.monotonic() - started > 3600:
                process.kill()
                raise TimeoutError("Генерация превысила лимит 60 минут")
            try:
                line = output_lines.get(timeout=1)
            except queue.Empty:
                line = ""
            if line is None:
                reader_finished = True
            elif line:
                last_step = line
                last_published_detail = line[-1000:]
                last_heartbeat = time.monotonic()
                recent_output.append(line)
                recent_output = recent_output[-12:]
                with db() as con:
                    con.execute("UPDATE generation_state SET detail=?,updated_at=? WHERE id=1",
                        (line[-1000:], datetime.now(timezone.utc).isoformat()))
                publish_generation_state()
            elif process.poll() is None and time.monotonic() - last_heartbeat >= 5:
                waiting_detail = f"Ожидаю ответ модели. Последний шаг: {last_step}"[-1000:]
                with db() as con:
                    con.execute("UPDATE generation_state SET detail=?,updated_at=? WHERE id=1",
                        (waiting_detail, datetime.now(timezone.utc).isoformat()))
                if waiting_detail != last_published_detail:
                    last_published_detail = waiting_detail
                    publish_generation_state()
                last_heartbeat = time.monotonic()

        return_code = process.wait()
        reader.join(timeout=1)
        if return_code:
            detail = "\n".join(recent_output)[-5000:] or f"Генератор завершился с кодом {return_code}"
            status = "error"
        else:
            with db() as con:
                con.execute("UPDATE generation_state SET detail=?,updated_at=? WHERE id=1",
                    ("Сохраняю сгенерированные вопросы в базу…", datetime.now(timezone.utc).isoformat()))
            publish_generation_state()
            generated = json.loads(output_path.read_text(encoding="utf-8"))
            with db() as con:
                for question in generated.get("questions", []):
                    con.execute("INSERT INTO questions(prompt,reference_answer,section,source,checks) VALUES(?,?,?,?,?)",
                        (question["question"], question["reference_answer"], question.get("section"), question.get("source"), question.get("checks")))
            detail = f"Готово: создано и добавлено в базу {len(generated.get('questions', []))} вопросов."
            status = "completed"
    except Exception as exc:
        detail, status = str(exc), "error"
    with db() as con:
        con.execute("UPDATE generation_state SET status=?,detail=?,updated_at=? WHERE id=1", (status, detail, datetime.now(timezone.utc).isoformat()))
    publish_generation_state()


@app.post("/generation/run")
def start_generation(background_tasks: BackgroundTasks):
    with db() as con:
        state = con.execute("SELECT status FROM generation_state WHERE id=1").fetchone()
        if state and state["status"] == "running":
            stamp = con.execute("SELECT updated_at FROM generation_state WHERE id=1").fetchone()["updated_at"]
            try:
                stale = datetime.now(timezone.utc) - datetime.fromisoformat(stamp) > timedelta(seconds=30)
            except (TypeError, ValueError):
                stale = True
            if not stale:
                raise HTTPException(409, "Генерация уже выполняется")
        settings = {row["key"]: row["value"] for row in con.execute("SELECT key,value FROM app_settings")}
        con.execute("UPDATE generation_state SET status='running',detail='Генерация запущена',updated_at=? WHERE id=1", (datetime.now(timezone.utc).isoformat(),))
    publish_generation_state()
    background_tasks.add_task(run_generation, settings)
    return RedirectResponse("/", status_code=303)


@app.post("/tests/start")
async def start_tests():
    with db() as con:
        setting = con.execute("SELECT value FROM app_settings WHERE key='bot_platform'").fetchone()
    platform = setting["value"] if setting else "vk"
    if platform not in {"vk", "telegram"}:
        raise HTTPException(500, "BOT_PLATFORM должен быть vk или telegram")
    vk_token = os.getenv("VK_COMMUNITY_TOKEN", "").strip()
    vk_group_id = os.getenv("VK_GROUP_ID", "233779583").strip()
    telegram_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if platform == "vk" and (not vk_token or not vk_group_id):
        raise HTTPException(503, "Для VK задайте VK_COMMUNITY_TOKEN и VK_GROUP_ID")
    if platform == "telegram" and not telegram_token:
        raise HTTPException(503, "Не задан TELEGRAM_BOT_TOKEN")
    now = datetime.now(timezone.utc).isoformat()
    with db() as con:
        qids = [r[0] for r in con.execute("SELECT id FROM questions WHERE active=1 ORDER BY id LIMIT 5")]
        if len(qids) < 5:
            raise HTTPException(400, "Для тестирования нужно не менее пяти активных вопросов")
        students = con.execute("SELECT * FROM students WHERE platform=? ORDER BY id", (platform,)).fetchall()
        created = []
        for student in students:
            con.execute("UPDATE test_runs SET status='cancelled' WHERE student_id=? AND status IN ('in_progress','pending_review')", (student["id"],))
            cur = con.execute("INSERT INTO test_runs(student_id,question_ids,status,started_at) VALUES(?,?,'in_progress',?)", (student["id"], json.dumps(qids), now))
            external_id = student["platform_user_id"] or str(student["telegram_id"])
            created.append((cur.lastrowid, external_id, qids[0]))
        questions = {r["id"]: r["prompt"] for r in con.execute("SELECT id,prompt FROM questions WHERE id IN (%s)" % ",".join("?"*len(qids)), qids)}
    if platform == "telegram":
        from telegram import Bot
        async with Bot(telegram_token) as bot:
            for run_id, external_id, qid in created:
                try:
                    await bot.send_message(int(external_id), f"Начинаем тестирование. Вопрос 1 из 5:\n\n{questions[qid]}\n\nОтправьте ответ сообщением.")
                except Exception as exc:
                    with db() as con:
                        con.execute("UPDATE test_runs SET status='delivery_failed' WHERE id=?", (run_id,))
                    print(f"Не удалось отправить тест Telegram user_id={external_id}: {exc}")
    else:
        import httpx
        api_version = os.getenv("VK_API_VERSION", "5.199")
        async with httpx.AsyncClient(timeout=30) as client:
            for run_id, external_id, qid in created:
                try:
                    response = await client.post("https://api.vk.com/method/messages.send", data={
                        "peer_id": int(external_id), "random_id": run_id,
                        "message": f"Начинаем тестирование. Вопрос 1 из 5:\n\n{questions[qid]}\n\nОтправьте ответ сообщением.",
                        "keyboard": json.dumps({"one_time": True, "buttons": []}),
                        "access_token": vk_token, "v": api_version,
                    })
                    payload = response.json()
                    if "error" in payload:
                        raise RuntimeError(payload["error"].get("error_msg", "VK API error"))
                except Exception as exc:
                    with db() as con:
                        con.execute("UPDATE test_runs SET status='delivery_failed' WHERE id=?", (run_id,))
                    print(f"Не удалось отправить тест VK user_id={external_id}: {exc}")
    return RedirectResponse("/?notice=Тестирование запущено", status_code=303)


@app.post("/students/{student_id}/delete")
def delete_student(student_id: int):
    with db() as con:
        con.execute("DELETE FROM students WHERE id=?", (student_id,))
    return RedirectResponse("/", status_code=303)


@app.post("/questions/{question_id}/toggle")
def toggle_question(question_id: int):
    with db() as con:
        con.execute("UPDATE questions SET active=1-active WHERE id=?", (question_id,))
    return RedirectResponse("/", status_code=303)


@app.post("/questions/add")
def add_question(prompt: str = Form(...), reference_answer: str = Form(...), section: str = Form(""), source: str = Form(""), checks: str = Form("")):
    with db() as con:
        con.execute("INSERT INTO questions(prompt,reference_answer,section,source,checks) VALUES(?,?,?,?,?)", (prompt.strip(), reference_answer.strip(), section.strip(), source.strip(), checks.strip()))
    return RedirectResponse("/", status_code=303)


@app.get("/runs/{run_id}", response_class=HTMLResponse)
def run_detail(request: Request, run_id: int):
    with db() as con:
        run = con.execute("""SELECT r.*,s.first_name,s.username,s.telegram_id,s.platform,s.platform_user_id FROM test_runs r
            JOIN students s ON s.id=r.student_id WHERE r.id=?""", (run_id,)).fetchone()
        if not run:
            raise HTTPException(404)
        answers = con.execute("""SELECT a.*,q.prompt,q.reference_answer,q.section,q.source FROM answers a
            JOIN questions q ON q.id=a.question_id WHERE a.run_id=? ORDER BY q.id""", (run_id,)).fetchall()
    grading = json.loads(run["grading_json"]) if run["grading_json"] else None
    return templates.TemplateResponse(request, "run.html", {"run": run, "answers": answers, "grading": grading})

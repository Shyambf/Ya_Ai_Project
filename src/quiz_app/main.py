"""HTTP-панель преподавателя, управление генератором и доставка событий SSE."""

from __future__ import annotations

import asyncio
import json
import os
import queue
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import (
    BackgroundTasks,
    FastAPI,
    File,
    Form,
    HTTPException,
    Request,
    UploadFile,
)
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.templating import Jinja2Templates
from quiz_app.database import ROOT, GenerationAlreadyRunning, database

SOURCE_DIR = ROOT / "data" / "sources"
templates = Jinja2Templates(
    directory=str(Path(__file__).resolve().parent / "templates")
)
generation_subscribers: set[tuple[asyncio.AbstractEventLoop, asyncio.Queue[str]]] = (
    set()
)
generation_subscribers_lock = threading.Lock()


def publish_generation_state() -> None:
    """Передаёт текущее состояние генерации всем открытым SSE-подпискам."""
    state = database.get_generation_state()
    if not state:
        return
    message = json.dumps(dict(state), ensure_ascii=False)
    with generation_subscribers_lock:
        subscribers = tuple(generation_subscribers)
    for loop, events in subscribers:

        def enqueue(
            target: asyncio.Queue[str] = events, payload: str = message
        ) -> None:
            """Кладёт последнее событие в очередь клиента, вытесняя устаревшее."""
            if target.full():
                try:
                    target.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            target.put_nowait(payload)

        try:
            # Генератор работает в потоке, а asyncio.Queue принадлежит циклу HTTP-клиента.
            loop.call_soon_threadsafe(enqueue)
        except RuntimeError:
            with generation_subscribers_lock:
                generation_subscribers.discard((loop, events))


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Инициализирует хранилище перед приёмом HTTP-запросов."""
    database.initialize()
    yield


app = FastAPI(title="Панель тестирования", lifespan=lifespan)


@app.middleware("http")
async def disable_browser_cache(request: Request, call_next):
    """Запрещает кэширование динамических страниц и ответов панели."""
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    return response


@app.get("/health")
def health() -> dict[str, str]:
    """Отвечает на проверку доступности сервиса Docker."""
    return {"status": "ok"}


@app.get("/generation/status")
def generation_status() -> dict[str, str]:
    """Возвращает состояние генерации и обнаруживает прерванные запуски."""
    state = database.get_generation_state()
    if not state:
        return {"status": "idle", "detail": ""}
    if database.expire_generation():
        publish_generation_state()
        return database.get_generation_state()
    return dict(state)


@app.get("/generation/events")
async def generation_events(request: Request):
    """Открывает поток событий для обновления статуса без периодического опроса."""

    async def stream():
        """Отправляет начальное состояние, изменения и keep-alive; при отключении удаляет подписку."""
        loop = asyncio.get_running_loop()
        events: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        # Медленному клиенту нужен только последний статус, а не история heartbeat.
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

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    """Показывает данные БД и доступные методички в панели преподавателя."""
    data = database.dashboard()
    SOURCE_DIR.mkdir(parents=True, exist_ok=True)
    sources = sorted(
        p.relative_to(ROOT).as_posix()
        for p in SOURCE_DIR.iterdir()
        if p.is_file() and p.suffix.lower() in {".pdf", ".docx", ".txt", ".md"}
    )
    return templates.TemplateResponse(
        request, "index.html", {**data, "sources": sources}
    )


@app.post("/settings/provider")
def set_provider(provider: str = Form(...)):
    """Проверяет доступность канала и сохраняет выбор для следующего тестирования."""
    provider = provider.strip().lower()
    if provider not in {"vk", "telegram"}:
        raise HTTPException(400, "Выберите VK или Telegram")
    if provider == "vk" and not os.getenv("VK_COMMUNITY_TOKEN", "").strip():
        raise HTTPException(
            400, "Добавьте VK_COMMUNITY_TOKEN в .env и перезапустите Docker"
        )
    if provider == "telegram" and not os.getenv("TELEGRAM_BOT_TOKEN", "").strip():
        raise HTTPException(
            400, "Добавьте TELEGRAM_BOT_TOKEN в .env и перезапустите Docker"
        )
    database.save_settings({"bot_platform": provider})
    return RedirectResponse("/?notice=Канал тестирования сохранён", status_code=303)


@app.post("/generation/settings")
def save_generation_settings(
    source_file: str = Form(...),
    total_questions: int = Form(...),
    max_llm_chunker_chars: int = Form(...),
    fallback_chunk_chars: int = Form(...),
    max_retries: int = Form(...),
    review_batch_size: int = Form(...),
    enable_review: bool = Form(False),
    prompt_id: str = Form(""),
    chunker_prompt_id: str = Form(""),
    review_prompt_id: str = Form(""),
):
    """Проверяет файл и числовые диапазоны перед сохранением настроек генератора."""
    source_path = (ROOT / source_file).resolve()
    if (
        ROOT not in source_path.parents
        or not source_path.is_file()
        or source_path.suffix.lower() not in {".pdf", ".docx", ".txt", ".md"}
    ):
        raise HTTPException(
            400, "Выберите существующий файл методички поддерживаемого формата"
        )
    values = {
        "source_file": source_path.relative_to(ROOT).as_posix(),
        "total_questions": total_questions,
        "max_llm_chunker_chars": max_llm_chunker_chars,
        "fallback_chunk_chars": fallback_chunk_chars,
        "max_retries": max_retries,
        "review_batch_size": review_batch_size,
        "enable_review": str(enable_review).lower(),
        "prompt_id": prompt_id.strip(),
        "chunker_prompt_id": chunker_prompt_id.strip(),
        "review_prompt_id": review_prompt_id.strip(),
    }
    if not (
        1 <= total_questions <= 500
        and 1000 <= max_llm_chunker_chars <= 1_000_000
        and 500 <= fallback_chunk_chars <= 100_000
        and 0 <= max_retries <= 10
        and 1 <= review_batch_size <= 100
    ):
        raise HTTPException(400, "Проверьте диапазоны числовых параметров")
    database.save_settings(values)
    return RedirectResponse("/?notice=Параметры сохранены", status_code=303)


@app.post("/generation/upload")
async def upload_source(source_file: UploadFile = File(...)):
    """Принимает методичку поддерживаемого формата размером не более 30 МБ."""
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
    """Запускает отдельный процесс генерации, публикует прогресс и импортирует результат."""
    output_path = database.path.parent / "generated_questions.json"
    input_path = (ROOT / settings["source_file"]).resolve()
    command = [
        sys.executable,
        "-u",
        str(ROOT / "scripts" / "generate_questions.py"),
        str(input_path),
        "--output",
        str(output_path),
    ]
    for key in (
        "total_questions",
        "max_llm_chunker_chars",
        "fallback_chunk_chars",
        "max_retries",
        "review_batch_size",
        "prompt_id",
        "chunker_prompt_id",
        "review_prompt_id",
    ):
        if settings.get(key):
            option = "--" + key.replace("_", "-")
            command.extend([option, settings[key]])
    if settings.get("enable_review") != "true":
        command.append("--no-review")
    try:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )
        output_lines: queue.Queue[str | None] = queue.Queue()

        def read_output() -> None:
            """Читает stdout генератора в отдельном потоке, чтобы ожидание модели не блокировало heartbeat."""
            assert process.stdout is not None
            try:
                # Закрываем pipe после EOF, иначе Windows удерживает дескриптор процесса.
                with process.stdout:
                    for output_line in process.stdout:
                        output_lines.put(output_line.rstrip())
            finally:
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
                process.wait()
                reader.join(timeout=1)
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
                database.update_generation(line[-1000:])
                publish_generation_state()
            elif process.poll() is None and time.monotonic() - last_heartbeat >= 5:
                waiting_detail = f"Ожидаю ответ модели. Последний шаг: {last_step}"[
                    -1000:
                ]
                database.update_generation(waiting_detail)
                if waiting_detail != last_published_detail:
                    last_published_detail = waiting_detail
                    publish_generation_state()
                last_heartbeat = time.monotonic()

        return_code = process.wait()
        reader.join(timeout=1)
        if return_code:
            detail = (
                "\n".join(recent_output)[-5000:]
                or f"Генератор завершился с кодом {return_code}"
            )
            status = "error"
        else:
            database.update_generation("Сохраняю сгенерированные вопросы в базу…")
            publish_generation_state()
            generated = json.loads(output_path.read_text(encoding="utf-8"))
            database.add_questions(generated.get("questions", []))
            detail = f"Готово: создано и добавлено в базу {len(generated.get('questions', []))} вопросов."
            status = "completed"
    except Exception as exc:
        detail, status = str(exc), "error"
    database.update_generation(detail, status)
    publish_generation_state()


@app.post("/generation/run")
def start_generation(background_tasks: BackgroundTasks):
    """Резервирует запуск и передаёт длительную генерацию фоновой задаче FastAPI."""
    try:
        settings = database.start_generation()
    except GenerationAlreadyRunning:
        raise HTTPException(409, "Генерация уже выполняется")
    publish_generation_state()
    background_tasks.add_task(run_generation, settings)
    return RedirectResponse("/", status_code=303)


@app.post("/tests/start")
async def start_tests():
    """Создаёт прохождения и отправляет первый вопрос ученикам выбранного канала."""
    platform = database.get_settings().get("bot_platform", "vk")
    if platform not in {"vk", "telegram"}:
        raise HTTPException(500, "BOT_PLATFORM должен быть vk или telegram")
    vk_token = os.getenv("VK_COMMUNITY_TOKEN", "").strip()
    vk_group_id = os.getenv("VK_GROUP_ID", "233779583").strip()
    telegram_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if platform == "vk" and (not vk_token or not vk_group_id):
        raise HTTPException(503, "Для VK задайте VK_COMMUNITY_TOKEN и VK_GROUP_ID")
    if platform == "telegram" and not telegram_token:
        raise HTTPException(503, "Не задан TELEGRAM_BOT_TOKEN")
    try:
        created, questions = database.create_test_runs(platform)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    if platform == "telegram":
        from telegram import Bot

        async with Bot(telegram_token) as bot:
            for run_id, external_id, qid in created:
                try:
                    await bot.send_message(
                        int(external_id),
                        f"Начинаем тестирование. Вопрос 1 из 5:\n\n{questions[qid]}\n\nОтправьте ответ сообщением.",
                    )
                except Exception as exc:
                    database.set_run_status(run_id, "delivery_failed")
                    print(
                        f"Не удалось отправить тест Telegram user_id={external_id}: {exc}"
                    )
    else:
        import httpx

        api_version = os.getenv("VK_API_VERSION", "5.199")
        async with httpx.AsyncClient(timeout=30) as client:
            for run_id, external_id, qid in created:
                try:
                    response = await client.post(
                        "https://api.vk.com/method/messages.send",
                        data={
                            "peer_id": int(external_id),
                            "random_id": run_id,
                            "message": f"Начинаем тестирование. Вопрос 1 из 5:\n\n{questions[qid]}\n\nОтправьте ответ сообщением.",
                            "keyboard": json.dumps({"one_time": True, "buttons": []}),
                            "access_token": vk_token,
                            "v": api_version,
                        },
                    )
                    payload = response.json()
                    if "error" in payload:
                        raise RuntimeError(
                            payload["error"].get("error_msg", "VK API error")
                        )
                except Exception as exc:
                    database.set_run_status(run_id, "delivery_failed")
                    print(f"Не удалось отправить тест VK user_id={external_id}: {exc}")
    return RedirectResponse("/?notice=Тестирование запущено", status_code=303)


@app.post("/students/{student_id}/delete")
def delete_student(student_id: int):
    """Удаляет ученика через хранилище и возвращает пользователя в панель."""
    database.delete_student(student_id)
    return RedirectResponse("/", status_code=303)


@app.post("/questions/{question_id}/toggle")
def toggle_question(question_id: int):
    """Включает или отключает вопрос для будущих тестирований."""
    database.toggle_question(question_id)
    return RedirectResponse("/", status_code=303)


@app.post("/questions/add")
def add_question(
    prompt: str = Form(...),
    reference_answer: str = Form(...),
    section: str = Form(""),
    source: str = Form(""),
    checks: str = Form(""),
):
    """Сохраняет вручную введённый вопрос с эталоном и критериями."""
    database.add_questions(
        [
            {
                "question": prompt.strip(),
                "reference_answer": reference_answer.strip(),
                "section": section.strip(),
                "source": source.strip(),
                "checks": checks.strip(),
            }
        ]
    )
    return RedirectResponse("/", status_code=303)


@app.get("/runs/{run_id}", response_class=HTMLResponse)
def run_detail(request: Request, run_id: int):
    """Показывает ответы ученика, эталоны и сохранённый разбор ИИ."""
    run, answers = database.get_run_detail(run_id)
    if not run:
        raise HTTPException(404)
    grading = json.loads(run["grading_json"]) if run["grading_json"] else None
    return templates.TemplateResponse(
        request, "run.html", {"run": run, "answers": answers, "grading": grading}
    )

"""Общее SQLite-хранилище панели и ботов.

SQL находится только здесь. Каждая операция открывает и закрывает соединение;
запись ответа и переход к следующему вопросу выполняются одной транзакцией.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def utc_now() -> str:
    """Возвращает текущее время UTC в едином формате для записей БД."""
    return datetime.now(timezone.utc).isoformat()


class GenerationAlreadyRunning(Exception):
    """Сигнализирует о попытке повторно запустить ещё работающую генерацию."""


class Database:
    """Содержит все SQL-запросы, миграции и транзакции приложения."""

    def __init__(
        self,
        path: str | Path,
        *,
        questions_path: Path | None = None,
        defaults: dict | None = None,
        default_platform: str = "vk",
    ):
        """Задаёт путь к БД, стартовый JSON и начальные настройки без открытия соединения."""
        self.path = Path(path)
        self.questions_path = questions_path
        self.defaults = dict(defaults or {})
        self.default_platform = default_platform

    @contextmanager
    def _transaction(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        """Открывает соединение, фиксирует успешные изменения и закрывает его даже при ошибке."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.path, timeout=30)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys=ON")
            # WAL позволяет читателям работать во время записи из другого сервиса.
            connection.execute("PRAGMA journal_mode=WAL")
            if write:
                # Захватываем запись до чтения индекса ответа, исключая гонку двух сообщений.
                connection.execute("BEGIN IMMEDIATE")
            with connection:
                yield connection
        finally:
            connection.close()

    def initialize(self) -> None:
        """Создаёт таблицы, обновляет старую схему и импортирует исходный JSON без дублей."""
        with self._transaction() as con:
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
            # Веб и боты могут стартовать одновременно: миграции выполняем по очереди.
            con.execute("BEGIN IMMEDIATE")
            columns = {
                row["name"] for row in con.execute("PRAGMA table_info(students)")
            }
            if "platform" not in columns:
                con.execute(
                    "ALTER TABLE students ADD COLUMN platform TEXT NOT NULL DEFAULT 'telegram'"
                )
            if "platform_user_id" not in columns:
                con.execute("ALTER TABLE students ADD COLUMN platform_user_id TEXT")
            con.execute(
                "UPDATE students SET platform_user_id=CAST(telegram_id AS TEXT) WHERE platform_user_id IS NULL"
            )
            con.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_students_platform_user ON students(platform,platform_user_id)"
            )
            con.executemany(
                "INSERT OR IGNORE INTO app_settings(key,value) VALUES(?,?)",
                self.defaults.items(),
            )
            con.execute(
                "INSERT OR IGNORE INTO app_settings(key,value) VALUES('bot_platform',?)",
                (self.default_platform,),
            )
            con.execute(
                "INSERT OR IGNORE INTO generation_state(id,status,detail,updated_at) VALUES(1,'idle','',?)",
                (utc_now(),),
            )
            if self.questions_path and self.questions_path.exists():
                data = json.loads(self.questions_path.read_text(encoding="utf-8"))
                for q in data.get("questions", []):
                    con.execute(
                        """INSERT OR IGNORE INTO questions
                        (id,prompt,reference_answer,section,source,checks) VALUES(?,?,?,?,?,?)""",
                        (
                            q["id"],
                            q["question"],
                            q["reference_answer"],
                            q.get("section"),
                            q.get("source"),
                            q.get("checks"),
                        ),
                    )

    def get_settings(self) -> dict:
        """Читает сохранённые настройки панели как словарь."""
        with self._transaction() as con:
            return dict(con.execute("SELECT key,value FROM app_settings").fetchall())

    def save_settings(self, values: dict) -> None:
        """Сохраняет переданные настройки, не затрагивая остальные ключи."""
        with self._transaction(write=True) as con:
            con.executemany(
                "INSERT INTO app_settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                values.items(),
            )

    def get_generation_state(self) -> dict | None:
        """Возвращает статус, описание этапа и время последнего обновления генерации."""
        with self._transaction() as con:
            row = con.execute(
                "SELECT status,detail,updated_at FROM generation_state WHERE id=1"
            ).fetchone()
            return dict(row) if row else None

    def update_generation(self, detail: str, status: str | None = None) -> None:
        """Обновляет этап и heartbeat генерации; статус меняется только при его передаче."""
        with self._transaction(write=True) as con:
            con.execute(
                "UPDATE generation_state SET status=COALESCE(?,status),detail=?,updated_at=? WHERE id=1",
                (status, detail, utc_now()),
            )

    @staticmethod
    def generation_is_stale(state: dict) -> bool:
        """Проверяет, прошло ли больше 30 секунд без heartbeat генератора."""
        try:
            return datetime.now(timezone.utc) - datetime.fromisoformat(
                state["updated_at"]
            ) > timedelta(seconds=30)
        except (TypeError, ValueError):
            return True

    def expire_generation(self) -> bool:
        """Помечает прерванный запуск ошибкой, повторно проверяя heartbeat внутри транзакции."""
        with self._transaction(write=True) as con:
            row = con.execute("SELECT * FROM generation_state WHERE id=1").fetchone()
            if (
                not row
                or row["status"] != "running"
                or not self.generation_is_stale(row)
            ):
                return False
            con.execute(
                "UPDATE generation_state SET status='error',detail=?,updated_at=? WHERE id=1",
                (
                    "Предыдущий запуск прервался. Можно запустить генерацию повторно.",
                    utc_now(),
                ),
            )
            return True

    def start_generation(self) -> dict:
        """Атомарно резервирует запуск и возвращает снимок его настроек."""
        with self._transaction(write=True) as con:
            state = con.execute("SELECT * FROM generation_state WHERE id=1").fetchone()
            if (
                state
                and state["status"] == "running"
                and not self.generation_is_stale(state)
            ):
                raise GenerationAlreadyRunning
            settings = dict(
                con.execute("SELECT key,value FROM app_settings").fetchall()
            )
            con.execute(
                "UPDATE generation_state SET status='running',detail='Генерация запущена',updated_at=? WHERE id=1",
                (utc_now(),),
            )
            return settings

    def dashboard(self) -> dict:
        """Собирает учеников, вопросы, прохождения и счётчики для главной страницы."""
        with self._transaction() as con:
            return {
                "students": con.execute(
                    "SELECT * FROM students ORDER BY joined_at DESC"
                ).fetchall(),
                "questions": con.execute(
                    "SELECT * FROM questions ORDER BY id"
                ).fetchall(),
                "runs": con.execute(
                    """SELECT r.*,s.first_name,s.username,s.telegram_id,s.platform,s.platform_user_id,
                    (SELECT COUNT(*) FROM answers a WHERE a.run_id=r.id) answer_count
                    FROM test_runs r JOIN students s ON s.id=r.student_id ORDER BY r.id DESC LIMIT 100"""
                ).fetchall(),
                "counts": dict(
                    con.execute(
                        "SELECT status,COUNT(*) FROM test_runs GROUP BY status"
                    ).fetchall()
                ),
                "settings": dict(
                    con.execute("SELECT key,value FROM app_settings").fetchall()
                ),
                "generation": con.execute(
                    "SELECT * FROM generation_state WHERE id=1"
                ).fetchone(),
            }

    def add_questions(self, questions: list[dict]) -> None:
        """Добавляет пакет вопросов целиком; при ошибке откатывает весь пакет."""
        with self._transaction(write=True) as con:
            con.executemany(
                "INSERT INTO questions(prompt,reference_answer,section,source,checks) VALUES(?,?,?,?,?)",
                [
                    (
                        q["question"],
                        q["reference_answer"],
                        q.get("section"),
                        q.get("source"),
                        q.get("checks"),
                    )
                    for q in questions
                ],
            )

    def toggle_question(self, question_id: int) -> None:
        """Переключает участие вопроса в новых тестах, сохраняя прежние ответы."""
        with self._transaction(write=True) as con:
            con.execute(
                "UPDATE questions SET active=1-active WHERE id=?", (question_id,)
            )

    def delete_student(self, student_id: int) -> None:
        """Удаляет ученика и связанные прохождения с ответами через каскадные связи."""
        with self._transaction(write=True) as con:
            con.execute("DELETE FROM students WHERE id=?", (student_id,))

    def register_student(
        self,
        platform: str,
        user_id: int,
        *,
        name: str = "",
        username: str | None = None,
    ) -> int:
        """Регистрирует ученика или обновляет его имя, возвращая внутренний ID."""
        if platform not in {"vk", "telegram"} or user_id <= 0:
            raise ValueError("Invalid student platform or user ID")
        internal_id = -user_id if platform == "vk" else user_id
        # Отрицательный внутренний ID VK сохраняет совместимость со старой Telegram-схемой.
        if platform == "vk":
            name = name or f"VK пользователь {user_id}"
        with self._transaction(write=True) as con:
            con.execute(
                """INSERT INTO students(telegram_id,username,first_name,joined_at,platform,platform_user_id)
                VALUES(?,?,?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET
                username=excluded.username,first_name=excluded.first_name""",
                (internal_id, username, name, utc_now(), platform, str(user_id)),
            )
            return con.execute(
                "SELECT id FROM students WHERE telegram_id=?", (internal_id,)
            ).fetchone()[0]

    def get_student(self, platform: str, user_id: int) -> dict | None:
        """Находит ученика по каналу и внешнему ID пользователя."""
        with self._transaction() as con:
            row = con.execute(
                "SELECT * FROM students WHERE platform=? AND platform_user_id=?",
                (platform, str(user_id)),
            ).fetchone()
            return dict(row) if row else None

    def latest_run(self, student_id: int, status: str) -> dict | None:
        """Возвращает последнее прохождение ученика с указанным статусом."""
        with self._transaction() as con:
            row = con.execute(
                "SELECT * FROM test_runs WHERE student_id=? AND status=? ORDER BY id DESC LIMIT 1",
                (student_id, status),
            ).fetchone()
            return dict(row) if row else None

    def create_test_runs(
        self, platform: str
    ) -> tuple[list[tuple[int, str, int]], dict[int, str]]:
        """Создаёт тесты выбранному каналу и отменяет его незавершённые попытки."""
        with self._transaction(write=True) as con:
            questions = dict(
                con.execute(
                    "SELECT id,prompt FROM questions WHERE active=1 ORDER BY id LIMIT 5"
                ).fetchall()
            )
            qids = list(questions)
            if len(qids) < 5:
                raise ValueError(
                    "Для тестирования нужно не менее пяти активных вопросов"
                )
            students = con.execute(
                "SELECT * FROM students WHERE platform=? ORDER BY id", (platform,)
            ).fetchall()
            created = []
            now = utc_now()
            for student in students:
                # Новый запуск заменяет незавершённый диалог, но сохраняет его историю.
                con.execute(
                    "UPDATE test_runs SET status='cancelled' WHERE student_id=? AND status IN ('in_progress','pending_review')",
                    (student["id"],),
                )
                cur = con.execute(
                    "INSERT INTO test_runs(student_id,question_ids,status,started_at) VALUES(?,?,'in_progress',?)",
                    (student["id"], json.dumps(qids), now),
                )
                created.append(
                    (
                        cur.lastrowid,
                        student["platform_user_id"] or str(student["telegram_id"]),
                        qids[0],
                    )
                )
            return created, questions

    def set_run_status(self, run_id: int, status: str) -> None:
        """Меняет статус прохождения при сбое доставки или необходимости повторной проверки."""
        with self._transaction(write=True) as con:
            con.execute("UPDATE test_runs SET status=? WHERE id=?", (status, run_id))

    def record_answer(self, student_id: int, text: str) -> dict | None:
        """В одной транзакции записывает ответ и выбирает следующий вопрос; без теста возвращает None."""
        with self._transaction(write=True) as con:
            run = con.execute(
                "SELECT * FROM test_runs WHERE student_id=? AND status='in_progress' ORDER BY id DESC LIMIT 1",
                (student_id,),
            ).fetchone()
            if not run:
                return None
            qids = json.loads(run["question_ids"])
            index = run["current_index"]
            if index >= len(qids):
                return None
            con.execute(
                "INSERT OR REPLACE INTO answers(run_id,question_id,answer,created_at) VALUES(?,?,?,?)",
                (run["id"], qids[index], text, utc_now()),
            )
            next_index = index + 1
            status = "in_progress" if next_index < len(qids) else "pending_review"
            con.execute(
                "UPDATE test_runs SET current_index=?,status=? WHERE id=?",
                (next_index, status, run["id"]),
            )
            next_question = None
            if next_index < len(qids):
                next_question = con.execute(
                    "SELECT prompt FROM questions WHERE id=?", (qids[next_index],)
                ).fetchone()["prompt"]
            return {
                "run_id": run["id"],
                "next_index": next_index,
                "total": len(qids),
                "next_question": next_question,
            }

    def prepare_grading(
        self, run_id: int, *, telegram_id: int | None = None
    ) -> tuple[str, list]:
        """Резервирует завершённый опрос для проверки, при необходимости сверяя владельца Telegram."""
        with self._transaction(write=True) as con:
            run = con.execute(
                "SELECT r.*,s.telegram_id FROM test_runs r JOIN students s ON s.id=r.student_id WHERE r.id=?",
                (run_id,),
            ).fetchone()
            if not run or (
                telegram_id is not None and run["telegram_id"] != telegram_id
            ):
                return "not_found", []
            if run["status"] != "pending_review":
                # Повторное нажатие не запускает второй запрос к ИИ для той же попытки.
                return run["status"], []
            answers = con.execute(
                """SELECT q.id,q.prompt,q.reference_answer,q.section,q.source,q.checks,a.answer
                FROM answers a JOIN questions q ON q.id=a.question_id WHERE a.run_id=? ORDER BY a.id""",
                (run_id,),
            ).fetchall()
            con.execute("UPDATE test_runs SET status='grading' WHERE id=?", (run_id,))
            return "grading_started", answers

    def save_grading(self, run_id: int, answers: list, result: dict, raw: str) -> None:
        """Сохраняет оценки и пояснения ИИ вместе с итоговыми баллами одной транзакцией."""
        # Номера ИИ начинаются с 1 и соответствуют порядку ответов prepare_grading.
        # Итог считаем из оценок, а не доверяем total_score, возвращённому моделью.
        scores = {
            int(item["number"]): max(0, min(2, int(item["score"])))
            for item in result.get("questions", [])
            if "number" in item and "score" in item
        }
        with self._transaction(write=True) as con:
            for i, row in enumerate(answers, 1):
                item = next(
                    (
                        x
                        for x in result.get("questions", [])
                        if int(x.get("number", -1)) == i
                    ),
                    {},
                )
                con.execute(
                    "UPDATE answers SET score=?,feedback=? WHERE run_id=? AND question_id=?",
                    (scores.get(i), item.get("feedback", ""), run_id, row["id"]),
                )
            con.execute(
                """UPDATE test_runs SET status='completed',finished_at=?,grading_json=?,grading_raw=?,total_score=?,max_score=? WHERE id=?""",
                (
                    utc_now(),
                    json.dumps(result, ensure_ascii=False),
                    raw,
                    sum(scores.values()) if scores else None,
                    len(answers) * 2,
                    run_id,
                ),
            )

    def get_run_detail(self, run_id: int) -> tuple[dict | None, list]:
        """Возвращает прохождение и ответы с эталонами для страницы разбора."""
        with self._transaction() as con:
            run = con.execute(
                """SELECT r.*,s.first_name,s.username,s.telegram_id,s.platform,s.platform_user_id FROM test_runs r
                JOIN students s ON s.id=r.student_id WHERE r.id=?""",
                (run_id,),
            ).fetchone()
            answers = con.execute(
                """SELECT a.*,q.prompt,q.reference_answer,q.section,q.source FROM answers a
                JOIN questions q ON q.id=a.question_id WHERE a.run_id=? ORDER BY q.id""",
                (run_id,),
            ).fetchall()
            return (dict(run) if run else None), answers


# Во всех точках входа одинаковая конфигурация, но соединения не делятся между потоками.
database = Database(
    os.getenv("DATABASE_PATH", ROOT / "data" / "quiz.sqlite3"),
    questions_path=Path(os.getenv("QUESTIONS_PATH", ROOT / "data" / "questions.json")),
    default_platform=os.getenv("BOT_PLATFORM", "vk").strip().lower(),
    defaults={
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
    },
)

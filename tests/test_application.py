"""Проверки на временной БД; Telegram, VK и ИИ заменяются заглушками."""

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fastapi.testclient import TestClient
from quiz_app import bot, main, vk_bot
from quiz_app.database import Database, GenerationAlreadyRunning


class ApplicationTests(unittest.TestCase):
    """Проверяет хранилище, HTTP-панель и ботов без рабочих данных и внешних запросов."""

    def setUp(self):
        """Создаёт временную БД и подменяет хранилище во всех адаптерах."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = Database(
            self.root / "quiz.sqlite3", defaults={"total_questions": "5"}
        )
        self.db.initialize()
        for module in (main, bot, vk_bot):
            patcher = patch.object(module, "database", self.db)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.questions = [
            {
                "question": f"Вопрос {i}",
                "reference_answer": f"Эталон {i}",
                "section": "1",
            }
            for i in range(5)
        ]

    def complete_run(self, platform="telegram", user_id=101):
        """Создаёт тест из пяти вопросов и записывает ответы для дальнейшей проверки."""
        student = self.db.register_student(platform, user_id)
        self.db.add_questions(self.questions)
        created, _ = self.db.create_test_runs(platform)
        run_id = created[0][0]
        for i in range(5):
            progress = self.db.record_answer(student, f"Ответ {i}")
            self.assertEqual(progress["next_index"], i + 1)
            self.assertEqual(progress["next_question"] is None, i == 4)
        self.assertIsNone(self.db.record_answer(student, "Лишний ответ"))
        return student, run_id

    def test_registration_is_idempotent_and_platforms_are_separate(self):
        """Проверяет повторную регистрацию и разные внутренние ID для VK и Telegram."""
        tg = self.db.register_student("telegram", 101, name="Первое имя")
        self.assertEqual(
            tg, self.db.register_student("telegram", 101, name="Новое имя")
        )
        vk = self.db.register_student("vk", 101)
        self.assertNotEqual(tg, vk)
        self.assertEqual(
            self.db.get_student("telegram", 101)["first_name"], "Новое имя"
        )
        self.assertEqual(len(self.db.dashboard()["students"]), 2)

    def test_run_progress_grading_and_cascade_delete(self):
        """Проверяет полный путь ответов, сохранение оценок и каскадное удаление."""
        student, run_id = self.complete_run()
        self.assertEqual(self.db.latest_run(student, "pending_review")["id"], run_id)
        self.assertEqual(
            self.db.prepare_grading(run_id, telegram_id=999)[0], "not_found"
        )
        state, answers = self.db.prepare_grading(run_id, telegram_id=101)
        self.assertEqual(state, "grading_started")
        self.assertEqual(len(answers), 5)
        self.assertEqual(self.db.prepare_grading(run_id)[0], "grading")
        result = {
            "questions": [
                {"number": i, "score": 2, "feedback": "Верно"} for i in range(1, 6)
            ]
        }
        self.db.save_grading(run_id, answers, result, json.dumps(result))
        run, saved = self.db.get_run_detail(run_id)
        self.assertEqual(
            (run["status"], run["total_score"], run["max_score"]), ("completed", 10, 10)
        )
        self.assertTrue(
            all(a["feedback"] == "Верно" and a["score"] == 2 for a in saved)
        )
        self.assertEqual(self.db.prepare_grading(run_id)[0], "completed")
        self.db.delete_student(student)
        self.assertEqual(self.db.get_run_detail(run_id), (None, []))

    def test_insufficient_questions_and_restarting_tests(self):
        """Проверяет отказ без пяти вопросов и отмену старого диалога при новом запуске."""
        student = self.db.register_student("vk", 101)
        with self.assertRaises(ValueError):
            self.db.create_test_runs("vk")
        self.assertEqual(self.db.dashboard()["runs"], [])
        self.db.add_questions(self.questions)
        first, _ = self.db.create_test_runs("vk")
        self.db.create_test_runs("vk")
        self.assertEqual(self.db.get_run_detail(first[0][0])[0]["status"], "cancelled")
        active = self.db.latest_run(student, "in_progress")
        self.db.set_run_status(active["id"], "delivery_failed")
        self.assertEqual(
            self.db.get_run_detail(active["id"])[0]["status"], "delivery_failed"
        )

    def test_atomic_question_import_rolls_back(self):
        """Проверяет, что ошибка вопроса откатывает импорт всего пакета."""
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.add_questions(
                [self.questions[0], {"question": None, "reference_answer": "x"}]
            )
        self.assertEqual(self.db.dashboard()["questions"], [])

    def test_generation_lock_and_stale_recovery(self):
        """Проверяет блокировку повторного запуска и восстановление после потери heartbeat."""
        self.db.save_settings({"total_questions": 7})
        self.assertEqual(self.db.start_generation()["total_questions"], "7")
        with self.assertRaises(GenerationAlreadyRunning):
            self.db.start_generation()
        self.assertFalse(self.db.expire_generation())
        stale = datetime.now(timezone.utc) - timedelta(minutes=2)
        with patch("quiz_app.database.utc_now", return_value=stale.isoformat()):
            self.db.update_generation("Ожидание")
        self.assertTrue(self.db.expire_generation())
        self.assertEqual(self.db.get_generation_state()["status"], "error")
        self.db.start_generation()
        self.db.update_generation("Готово", "completed")
        self.assertEqual(self.db.get_generation_state()["status"], "completed")

    def test_concurrent_answers_and_grading_claim(self):
        """Проверяет атомарную запись ответов и единственного владельца проверки."""
        student = self.db.register_student("vk", 101)
        self.db.add_questions(self.questions)
        created, _ = self.db.create_test_runs("vk")
        with ThreadPoolExecutor(max_workers=5) as pool:
            progress = list(
                pool.map(lambda i: self.db.record_answer(student, str(i)), range(5))
            )
        self.assertEqual(sorted(p["next_index"] for p in progress), [1, 2, 3, 4, 5])
        with ThreadPoolExecutor(max_workers=2) as pool:
            states = list(
                pool.map(lambda _: self.db.prepare_grading(created[0][0])[0], range(2))
            )
        self.assertEqual(sorted(states), ["grading", "grading_started"])

    def test_legacy_schema_migration_and_json_import(self):
        """Проверяет миграцию старой БД без потери настроек и без дублей вопросов."""
        old_path = self.root / "legacy.sqlite3"
        with closing(sqlite3.connect(old_path)) as con, con:
            con.execute(
                "CREATE TABLE students(id INTEGER PRIMARY KEY,telegram_id INTEGER NOT NULL UNIQUE,username TEXT,first_name TEXT,joined_at TEXT NOT NULL)"
            )
            con.execute("INSERT INTO students VALUES(1,101,NULL,'Ученик','2026-01-01')")
        source = self.root / "questions.json"
        source.write_text(
            json.dumps({"questions": [{"id": 1, **self.questions[0]}]}),
            encoding="utf-8",
        )
        old_db = Database(
            old_path, questions_path=source, defaults={"prompt_id": "initial"}
        )
        old_db.initialize()
        old_db.save_settings({"prompt_id": "custom"})
        old_db.initialize()
        self.assertEqual(old_db.get_student("telegram", 101)["id"], 1)
        self.assertEqual(len(old_db.dashboard()["questions"]), 1)
        self.assertEqual(old_db.get_settings()["prompt_id"], "custom")

    def test_web_crud_upload_generation_and_results(self):
        """Проверяет HTTP-маршруты и генерацию через локальный подпроцесс-заглушку."""
        sources = self.root / "data" / "sources"
        with patch.object(main, "ROOT", self.root), patch.object(
            main, "SOURCE_DIR", sources
        ):
            with TestClient(main.app) as client:
                self.assertEqual(client.get("/health").status_code, 200)
                page = client.get("/")
                self.assertEqual(page.status_code, 200)
                self.assertIn("no-store", page.headers["cache-control"])
                self.assertEqual(client.get("/runs/999").status_code, 404)
                with patch.dict(os.environ, {"VK_COMMUNITY_TOKEN": "dummy"}):
                    self.assertEqual(
                        client.post(
                            "/settings/provider", data={"provider": "vk"}
                        ).status_code,
                        200,
                    )
                self.assertEqual(
                    client.post(
                        "/settings/provider", data={"provider": "invalid"}
                    ).status_code,
                    400,
                )
                self.assertEqual(client.post("/tests/start").status_code, 400)
                self.assertEqual(
                    client.post(
                        "/generation/upload",
                        files={"source_file": ("lab.txt", b"methodology")},
                    ).status_code,
                    200,
                )
                self.assertEqual(
                    client.post(
                        "/generation/upload", files={"source_file": ("lab.exe", b"x")}
                    ).status_code,
                    400,
                )
                self.assertTrue((sources / "lab.txt").is_file())
                settings = {
                    "source_file": "data/sources/lab.txt",
                    "total_questions": 5,
                    "max_llm_chunker_chars": 80000,
                    "fallback_chunk_chars": 7000,
                    "max_retries": 2,
                    "review_batch_size": 15,
                    "enable_review": "true",
                }
                self.assertEqual(
                    client.post("/generation/settings", data=settings).status_code, 200
                )
                self.assertEqual(
                    client.post(
                        "/generation/settings", data={**settings, "total_questions": 0}
                    ).status_code,
                    400,
                )
                # Реальный подпроцесс, но локальный генератор вместо обращения к платному ИИ.
                script = self.root / "scripts" / "generate_questions.py"
                script.parent.mkdir()
                script.write_text(
                    "import json,sys,pathlib\nprint('Generated',flush=True)\npathlib.Path(sys.argv[sys.argv.index('--output')+1]).write_text("
                    + repr(json.dumps({"questions": self.questions}))
                    + ",encoding='utf-8')\n",
                    encoding="utf-8",
                )
                self.assertEqual(client.post("/generation/run").status_code, 200)
                self.assertEqual(
                    client.get("/generation/status").json()["status"], "completed"
                )
                self.assertEqual(len(self.db.dashboard()["questions"]), 5)
                self.db.start_generation()
                self.assertEqual(client.post("/generation/run").status_code, 409)
                self.db.update_generation("Done", "completed")
                self.assertEqual(
                    client.post(
                        "/questions/add",
                        data={"prompt": "Добавленный", "reference_answer": "Эталон"},
                    ).status_code,
                    200,
                )
                qid = self.db.dashboard()["questions"][-1]["id"]
                self.assertEqual(
                    client.post(f"/questions/{qid}/toggle").status_code, 200
                )
                self.assertEqual(self.db.dashboard()["questions"][-1]["active"], 0)
                student = self.db.register_student("vk", 101)
                response = Mock()
                response.json.return_value = {"response": 1}
                with patch(
                    "httpx.AsyncClient.post", new=AsyncMock(return_value=response)
                ) as send:
                    self.assertEqual(client.post("/tests/start").status_code, 200)
                    self.assertEqual(send.await_count, 1)
                run = self.db.latest_run(student, "in_progress")
                self.assertEqual(client.get(f"/runs/{run['id']}").status_code, 200)
                self.assertEqual(
                    client.post(f"/students/{student}/delete").status_code, 200
                )

    def test_telegram_dialog_and_grading_with_mock_ai(self):
        """Проверяет пять ответов Telegram и отсутствие отправки оценки ученику."""

        async def scenario():
            """Выполняет асинхронный сценарий с подменёнными сетевыми вызовами."""
            reply = AsyncMock()
            update = SimpleNamespace(
                effective_user=SimpleNamespace(
                    id=101, first_name="Ученик", username="student"
                ),
                message=SimpleNamespace(text="Ответ", reply_text=reply),
            )
            await bot.start(update, None)
            await bot.start(update, None)
            self.db.add_questions(self.questions)
            created, _ = self.db.create_test_runs("telegram")
            for _ in range(5):
                await bot.answer(update, None)
            self.assertIsNotNone(reply.call_args.kwargs.get("reply_markup"))
            query = SimpleNamespace(
                data=f"grade:{created[0][0]}",
                answer=AsyncMock(),
                edit_message_text=AsyncMock(),
            )
            update.callback_query = query
            result = {
                "questions": [
                    {"number": i, "score": 2, "feedback": "Верно"} for i in range(1, 6)
                ]
            }
            ai = SimpleNamespace(
                responses=SimpleNamespace(
                    create=Mock(
                        return_value=SimpleNamespace(output_text=json.dumps(result))
                    )
                )
            )
            with patch.object(bot, "make_client", return_value=(ai, "prompt")):
                await bot.grade(update, None)
            query.edit_message_text.assert_awaited_once_with("Ответы записаны")
            self.assertEqual(
                self.db.get_run_detail(created[0][0])[0]["total_score"], 10
            )

        asyncio.run(scenario())

    def test_vk_dialog_and_ai_failure_retry(self):
        """Проверяет диалог VK и успешную повторную проверку после сбоя ИИ."""

        async def scenario():
            """Выполняет асинхронный сценарий с подменёнными сетевыми вызовами."""

            async def message(text):
                """Передаёт текст в обработчик VK от тестового пользователя."""
                await vk_bot.handle_message(
                    None, {"from_id": 101, "peer_id": 101, "text": text}
                )

            with patch.object(vk_bot, "send_message", new=AsyncMock()) as send:
                await message("/start")
                self.db.add_questions(self.questions)
                created, _ = self.db.create_test_runs("vk")
                for _ in range(5):
                    await message("Ответ")
                self.assertEqual(
                    send.call_args.args[3]["buttons"][0][0]["action"]["label"],
                    "Отправить на проверку",
                )
                with patch.object(
                    vk_bot, "make_client", side_effect=RuntimeError("Test failure")
                ), patch.object(vk_bot.logger, "exception"):
                    await message("Отправить на проверку")
                run_id = created[0][0]
                self.assertEqual(
                    self.db.get_run_detail(run_id)[0]["status"], "pending_review"
                )
                result = {
                    "questions": [
                        {"number": i, "score": 1, "feedback": "Частично"}
                        for i in range(1, 6)
                    ]
                }
                ai = SimpleNamespace(
                    responses=SimpleNamespace(
                        create=Mock(
                            return_value=SimpleNamespace(output_text=json.dumps(result))
                        )
                    )
                )
                send.reset_mock()
                with patch.object(vk_bot, "make_client", return_value=(ai, "prompt")):
                    await message("Отправить на проверку")
                send.assert_awaited_once_with(None, 101, "Ответы записаны")
                self.assertEqual(self.db.get_run_detail(run_id)[0]["total_score"], 5)

        asyncio.run(scenario())

    def test_telegram_delivery_failure_is_saved(self):
        """Проверяет фиксацию сбоя доставки Telegram без вызова настоящего Bot API."""
        student = self.db.register_student("telegram", 101)
        self.db.add_questions(self.questions)
        self.db.save_settings({"bot_platform": "telegram"})
        sender = AsyncMock()
        sender.send_message.side_effect = RuntimeError("Delivery failed")
        context = AsyncMock()
        context.__aenter__.return_value = sender
        with patch("telegram.Bot", return_value=context), patch.dict(
            os.environ, {"TELEGRAM_BOT_TOKEN": "dummy"}
        ), patch("builtins.print"):
            asyncio.run(main.start_tests())
        self.assertIsNotNone(self.db.latest_run(student, "delivery_failed"))

    def test_generation_process_failure_is_reported(self):
        """Проверяет статус error и сохранение последней ошибки дочернего генератора."""
        script = self.root / "scripts" / "generate_questions.py"
        script.parent.mkdir()
        script.write_text(
            "print('Generation failed',flush=True)\nraise SystemExit(1)\n",
            encoding="utf-8",
        )
        self.db.start_generation()
        with patch.object(main, "ROOT", self.root):
            main.run_generation({"source_file": "lab.txt"})
        state = self.db.get_generation_state()
        self.assertEqual(state["status"], "error")
        self.assertIn("Generation failed", state["detail"])
        self.assertEqual(self.db.dashboard()["questions"], [])

    def test_sse_publishes_changes_and_unsubscribes(self):
        """Проверяет доставку прогресса через SSE и очистку отключённой подписки."""

        async def scenario():
            """Выполняет асинхронный сценарий с подменёнными сетевыми вызовами."""
            request = SimpleNamespace(is_disconnected=AsyncMock(return_value=False))
            response = await main.generation_events(request)
            iterator = response.body_iterator
            first = await anext(iterator)
            self.assertIn('"status": "idle"', first)
            self.db.update_generation("Новый этап", "running")
            main.publish_generation_state()
            update = await asyncio.wait_for(anext(iterator), timeout=2)
            self.assertIn("Новый этап", update)
            await iterator.aclose()
            self.assertEqual(len(main.generation_subscribers), 0)

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()

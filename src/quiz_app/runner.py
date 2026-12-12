"""Общий запуск и перезапуск настроенных ботов VK и Telegram."""

import asyncio
import logging
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("quiz_app.runner")


def run_telegram() -> None:
    """Запускает Telegram в отдельном потоке с собственным asyncio-циклом."""
    import asyncio as aio

    loop = aio.new_event_loop()
    aio.set_event_loop(loop)
    try:
        from quiz_app.bot import main as telegram_main

        telegram_main()
    finally:
        if not loop.is_closed():
            loop.close()


async def supervise_vk() -> None:
    """Перезапускает VK-адаптер после сбоя с паузой между попытками."""
    from quiz_app.vk_bot import listen

    while True:
        try:
            await listen()
        except Exception:
            logger.exception("VK бот остановился; повторный запуск через 10 секунд")
            await asyncio.sleep(10)


async def supervise_telegram() -> None:
    """Следит за Telegram-адаптером и повторяет запуск после сбоя."""
    while True:
        try:
            await asyncio.to_thread(run_telegram)
        except Exception:
            logger.exception(
                "Telegram бот остановился; повторный запуск через 10 секунд"
            )
            await asyncio.sleep(10)


async def run() -> None:
    """Инициализирует БД и параллельно запускает все каналы с заполненными токенами."""
    from quiz_app.database import database

    database.initialize()
    tasks = []
    if os.getenv("VK_COMMUNITY_TOKEN", "").strip():
        tasks.append(asyncio.create_task(supervise_vk(), name="vk-listener"))
    if os.getenv("TELEGRAM_BOT_TOKEN", "").strip():
        tasks.append(
            asyncio.create_task(supervise_telegram(), name="telegram-listener")
        )
    if not tasks:
        raise RuntimeError("Заполните VK_COMMUNITY_TOKEN или TELEGRAM_BOT_TOKEN в .env")
    await asyncio.gather(*tasks)


def main() -> None:
    """Запускает общий цикл супервизора ботов."""
    asyncio.run(run())


if __name__ == "__main__":
    main()

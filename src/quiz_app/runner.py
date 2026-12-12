"""Run all configured messaging adapters; VK is the default test provider."""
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
    from quiz_app.vk_bot import listen
    while True:
        try:
            await listen()
        except Exception:
            logger.exception("VK бот остановился; повторный запуск через 10 секунд")
            await asyncio.sleep(10)


async def supervise_telegram() -> None:
    while True:
        try:
            await asyncio.to_thread(run_telegram)
        except Exception:
            logger.exception("Telegram бот остановился; повторный запуск через 10 секунд")
            await asyncio.sleep(10)


async def run() -> None:
    from quiz_app.main import initialize
    initialize()
    tasks = []
    if os.getenv("VK_COMMUNITY_TOKEN", "").strip():
        tasks.append(asyncio.create_task(supervise_vk(), name="vk-listener"))
    if os.getenv("TELEGRAM_BOT_TOKEN", "").strip():
        tasks.append(asyncio.create_task(supervise_telegram(), name="telegram-listener"))
    if not tasks:
        raise RuntimeError("Заполните VK_COMMUNITY_TOKEN или TELEGRAM_BOT_TOKEN в .env")
    await asyncio.gather(*tasks)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()

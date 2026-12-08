"""Run the selected messaging adapter; VK is the default channel."""
import os


def main() -> None:
    platform = os.getenv("BOT_PLATFORM", "vk").strip().lower()
    if platform == "vk":
        from quiz_app.vk_bot import main as run
    elif platform == "telegram":
        from quiz_app.bot import main as run
    else:
        raise RuntimeError("BOT_PLATFORM должен быть vk или telegram")
    run()


if __name__ == "__main__":
    main()

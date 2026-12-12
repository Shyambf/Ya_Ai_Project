"""Ручная проверка API Yandex AI; выполнение отправляет один тестовый запрос."""

import os
from pathlib import Path
from dotenv import load_dotenv
import openai

project_dir = Path(__file__).resolve().parents[1]
env_path = project_dir / ".env"
loaded = load_dotenv(dotenv_path=env_path, override=True)

api_key = os.getenv("OPENAI_API_KEY", "").strip()
folder_id = os.getenv("YC_FOLDER_ID", "").strip()

print("env загружен:", loaded, "| путь:", env_path)
print(
    "api_key:",
    f"{api_key[:6]}...{api_key[-4:]}" if api_key else "ПУСТО",
    "| длина:",
    len(api_key),
)
print("folder_id:", folder_id)

client = openai.OpenAI(
    api_key=api_key,
    base_url="https://ai.api.cloud.yandex.net/v1",
    project=folder_id,
)

try:
    response = client.responses.create(
        prompt={"id": "fvtorbs2nss39ehtisj9"},
        input="Тест",
    )
    print("OK:", response.output_text)
except openai.APIStatusError as e:
    print("Код:", e.status_code)
    print("Ответ сервера:", e.body)

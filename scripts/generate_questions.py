"""Генерация вопросов из методички: извлечение текста, чанкинг и авто-ревью ИИ."""

import json
import argparse
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

import docx
import fitz  # PyMuPDF
import openai
from dotenv import load_dotenv

# ================= НАСТРОЙКИ ПО УМОЛЧАНИЮ =================
TOTAL_QUESTIONS = 30  # Общее количество вопросов
MAX_LLM_CHUNKER_CHARS = (
    80000  # Порог размера текста для умного чанкера (дальше fallback)
)
FALLBACK_CHUNK_CHARS = 7000  # Размер чанка для запасного локального режима
MAX_RETRIES = 2  # Повторы при битом JSON от модели

ENABLE_REVIEW = True  # Включить второй проход авто-ревью
REVIEW_BATCH_SIZE = 15  # Сколько вопросов проверять за один запрос ревью
# =============================================


def load_client(
    project_dir: Path,
    prompt_override: str = "",
    chunker_override: str = "",
    review_override: str = "",
) -> tuple[openai.OpenAI, str, str, str]:
    """Читает настройки подключения и ID промптов; аргументы запуска имеют приоритет над .env."""
    load_dotenv(dotenv_path=project_dir / ".env")
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    folder_id = os.getenv("YC_FOLDER_ID", "").strip()
    base_url = os.getenv(
        "OPENAI_BASE_URL", "https://ai.api.cloud.yandex.net/v1"
    ).strip()
    prompt_id = (prompt_override or os.getenv("GENERATION_PROMPT_ID") or "").strip()
    chunker_prompt_id = (
        chunker_override or os.getenv("CHUNKER_PROMPT_ID") or "fvtgspdg6m19288ltvbc"
    ).strip()
    review_prompt_id = (
        review_override or os.getenv("REVIEW_PROMPT_ID") or prompt_id
    ).strip()

    if not api_key or not prompt_id:
        raise RuntimeError(
            "Проверь .env: должны быть заданы OPENAI_API_KEY и GENERATION_PROMPT_ID."
        )

    client = openai.OpenAI(
        api_key=api_key,
        base_url=base_url,
        project=folder_id,
    )
    return client, prompt_id, chunker_prompt_id, review_prompt_id


def extract_blocks(file_path: Path) -> list[str]:
    """Извлекает текст на уровне абзацев с маркерами страниц/разделов для точного чанкования."""
    ext = file_path.suffix.lower()
    blocks: list[str] = []

    if ext == ".pdf":
        doc = fitz.open(file_path)
        for page_num, page in enumerate(doc, start=1):
            raw_blocks = page.get_text("blocks", sort=True)
            for b in raw_blocks:
                # b[6] == 0 означает текстовый блок (не картинка)
                if b[6] != 0:
                    continue
                text = re.sub(r"\s+\n", "\n", b[4]).strip()
                if text:
                    blocks.append(f"[Страница {page_num}] {text}")
        doc.close()

    elif ext == ".docx":
        document = docx.Document(file_path)
        current_section = "Без раздела"
        para_idx = 0
        for p in document.paragraphs:
            text = p.text.strip()
            if not text:
                continue
            style_name = (p.style.name or "").lower()
            if "heading" in style_name or "заголовок" in style_name:
                current_section = text
                para_idx = 0
                blocks.append(f"[Раздел: {current_section}]")
            else:
                para_idx += 1
                blocks.append(f"[{current_section}, абзац {para_idx}] {text}")

    elif ext in {".txt", ".md"}:
        raw = file_path.read_text(encoding="utf-8")
        for idx, part in enumerate(raw.split("\n\n"), start=1):
            part = part.strip()
            if part:
                blocks.append(f"[Абзац {idx}] {part}")
    else:
        raise ValueError(f"Неподдерживаемый формат файла: {ext}")

    return blocks


def parse_json_response(text: str) -> dict:
    """Убирает Markdown-обрамление и извлекает JSON-объект из текста модели."""
    cleaned = text.strip()
    cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
    cleaned = re.sub(r"\s*```$", "", cleaned)

    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if match:
            return json.loads(match.group(0))
        raise


def call_model_json(
    client: openai.OpenAI,
    prompt_id: str,
    user_input: str,
    required_key: str,
) -> dict:
    """Вызывает сохранённый промпт с повторами и проверяет обязательный массив результата."""
    last_error = None
    for attempt in range(1, MAX_RETRIES + 2):
        try:
            response = client.responses.create(
                prompt={"id": prompt_id},
                input=user_input,
            )
            data = parse_json_response(response.output_text)
            if required_key not in data or not isinstance(data[required_key], list):
                raise ValueError(f"В JSON отсутствует массив '{required_key}'.")
            return data
        except Exception as err:
            last_error = err
            print(f"   [Попытка {attempt}] Ошибка парсинга/API: {err}")
            time.sleep(1.5)

    raise RuntimeError(f"Не удалось получить валидный JSON: {last_error}")


def normalize_quotas(chunks: list[dict], target_total: int) -> list[dict]:
    """Гарантирует, что сумма квот по всем чанкам ровно равна target_total."""
    if not chunks:
        return chunks

    current_total = sum(c["quota"] for c in chunks)
    if current_total == target_total:
        return chunks

    diff = target_total - current_total
    # Сортируем по длине текста: добавляем в самые крупные, убираем из самых крупных
    order = sorted(
        range(len(chunks)), key=lambda i: len(chunks[i]["text"]), reverse=True
    )
    idx = 0
    while diff != 0:
        target_i = order[idx % len(order)]
        if diff > 0:
            chunks[target_i]["quota"] += 1
            diff -= 1
        elif chunks[target_i]["quota"] > 1:
            chunks[target_i]["quota"] -= 1
            diff += 1
        idx += 1
        if idx > len(order) * 100:
            break

    return chunks


def fallback_local_chunks(blocks: list[str], total_questions: int) -> list[dict]:
    """Запасной локальный чанкер, если документ слишком большой или LLM-чанкер недоступен."""
    raw_chunks: list[str] = []
    current: list[str] = []
    current_len = 0

    for block in blocks:
        if current and current_len + len(block) > FALLBACK_CHUNK_CHARS:
            raw_chunks.append("\n\n".join(current))
            current = current[-1:]
            current_len = sum(len(b) for b in current)
        current.append(block)
        current_len += len(block)

    if current:
        raw_chunks.append("\n\n".join(current))

    lengths = [len(c) for c in raw_chunks]
    total_len = sum(lengths) or 1
    result = []
    for i, (text, length) in enumerate(zip(raw_chunks, lengths), start=1):
        quota = max(1, round(total_questions * (length / total_len)))
        result.append(
            {
                "section": f"Фрагмент {i}",
                "text": text,
                "quota": quota,
            }
        )
    return normalize_quotas(result, total_questions)


def smart_chunk_with_llm(
    client: openai.OpenAI,
    chunker_prompt_id: str,
    blocks: list[str],
    total_questions: int,
) -> list[dict]:
    """Разбивает документ на смысловые чанки через отдельного бота-чанкера по индексам блоков."""
    numbered_text = "\n\n".join(f"[B{i}] {b}" for i, b in enumerate(blocks, start=1))

    if len(numbered_text) > MAX_LLM_CHUNKER_CHARS:
        print(
            f"   Документ слишком большой ({len(numbered_text)} симв.), использую локальный чанкер."
        )
        return fallback_local_chunks(blocks, total_questions)

    user_input = (
        f"Целевое количество вопросов N = {total_questions}.\n"
        f"Всего блоков: {len(blocks)}.\n"
        f"Разбей документ на смысловые чанки по индексам блоков и верни строго JSON:\n\n"
        f"{numbered_text}"
    )

    try:
        plan = call_model_json(
            client, chunker_prompt_id, user_input, required_key="chunks"
        )
    except Exception as err:
        print(
            f"   [Предупреждение] LLM-чанкер не сработал ({err}). Перехожу на локальный чанкер."
        )
        return fallback_local_chunks(blocks, total_questions)

    result_chunks: list[dict] = []
    for item in plan["chunks"]:
        include = item.get("include", True)
        quota = int(item.get("question_quota", 0))
        section = str(item.get("section", "Без названия")).strip()

        if not include or quota <= 0:
            print(
                f"   [Исключён чанкером] «{section}» (блоки {item.get('start_block')}–{item.get('end_block')})"
            )
            continue

        start = max(1, int(item["start_block"])) - 1
        end = min(len(blocks), int(item["end_block"]))
        if start >= end:
            continue

        chunk_text = "\n\n".join(blocks[start:end])
        if chunk_text.strip():
            result_chunks.append(
                {
                    "section": section,
                    "text": chunk_text,
                    "quota": quota,
                    "block_range": f"B{start + 1}-B{end}",
                }
            )

    if not result_chunks:
        print(
            "   [Предупреждение] Чанкер не вернул активных чанков. Перехожу на локальный чанкер."
        )
        return fallback_local_chunks(blocks, total_questions)

    return normalize_quotas(result_chunks, total_questions)


def request_chunk_questions(
    client: openai.OpenAI,
    prompt_id: str,
    chunk: dict,
    existing_questions: list[str],
) -> dict:
    """Формирует запрос вопросов по чанку, передавая прошлые вопросы для защиты от повторов."""
    prev_block = ""
    if existing_questions:
        joined = "\n".join(f"- {q}" for q in existing_questions)
        prev_block = f"\n\nУже сгенерированные вопросы по предыдущим частям (НЕ повторяй их):\n{joined}"

    user_input = (
        f"Сгенерируй ровно {chunk['quota']} вопросов по следующему фрагменту методички.\n"
        f"Для всех вопросов этого фрагмента используй в поле 'section' название: «{chunk['section']}».\n"
        f"Верни строго валидный JSON без markdown-разметки."
        f"{prev_block}\n\n"
        f"=== ФРАГМЕНТ МЕТОДИЧКИ ({chunk['section']}) ===\n{chunk['text']}"
    )
    return call_model_json(client, prompt_id, user_input, required_key="questions")


def review_questions(
    client: openai.OpenAI,
    review_prompt_id: str,
    questions: list[dict],
    batch_size: int = 15,
) -> list[dict]:
    """Второй проход: убирает составные вопросы, тавтологии и мелкие огрехи формулировок."""
    reviewed: list[dict] = []

    for start in range(0, len(questions), batch_size):
        batch = questions[start : start + batch_size]
        batch_num = start // batch_size + 1
        print(f"-> Авто-ревью батча {batch_num} ({len(batch)} вопросов)...")

        payload = json.dumps({"questions": batch}, ensure_ascii=False, indent=2)
        review_input = (
            "РЕЖИМ РЕВЬЮ И РЕДАКТУРЫ. Не генерируй вопросы с нуля — проверь и при необходимости "
            "исправь готовый список вопросов ниже, сохранив их количество и привязку к источникам:\n"
            "1. Убери составные вопросы с союзом «и» (оставь одно главное требование на понимание).\n"
            "2. Исправь тавтологии и случаи, когда слова из эталонного ответа торчат в самом вопросе.\n"
            "3. Не меняй названия в поле 'section', не добавляй факты извне и сохрани поля id, chunk_index, source, checks.\n"
            'Верни строго валидный JSON в структуре {"sufficient_material": true, "comment": "", "questions": [...]}.\n\n'
            f"=== ВОПРОСЫ НА ПРОВЕРКУ ===\n{payload}"
        )

        try:
            result = call_model_json(
                client, review_prompt_id, review_input, required_key="questions"
            )
            reviewed_batch = result["questions"]
            if len(reviewed_batch) != len(batch):
                print(
                    f"   [Предупреждение] Ревью вернуло {len(reviewed_batch)} вместо {len(batch)}, "
                    "оставляю исходный батч."
                )
                reviewed.extend(batch)
            else:
                reviewed.extend(reviewed_batch)
        except Exception as err:
            print(
                f"   [Предупреждение] Ошибка ревью батча {batch_num}: {err}. Оставляю исходный батч."
            )
            reviewed.extend(batch)

    return reviewed


def main() -> None:
    """Читает аргументы CLI и выполняет извлечение текста, чанкинг, генерацию и авто-ревью."""
    global TOTAL_QUESTIONS, MAX_LLM_CHUNKER_CHARS, FALLBACK_CHUNK_CHARS, MAX_RETRIES, ENABLE_REVIEW, REVIEW_BATCH_SIZE
    project_dir = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(
        description="Создать контрольные вопросы из PDF, DOCX, TXT или MD."
    )
    parser.add_argument("input", help="Путь к методичке")
    parser.add_argument(
        "--output",
        default=str(project_dir / "data" / "questions.json"),
        help="Путь для JSON с вопросами",
    )
    parser.add_argument("--total-questions", type=int, default=TOTAL_QUESTIONS)
    parser.add_argument(
        "--max-llm-chunker-chars", type=int, default=MAX_LLM_CHUNKER_CHARS
    )
    parser.add_argument(
        "--fallback-chunk-chars", type=int, default=FALLBACK_CHUNK_CHARS
    )
    parser.add_argument("--max-retries", type=int, default=MAX_RETRIES)
    parser.add_argument("--review-batch-size", type=int, default=REVIEW_BATCH_SIZE)
    parser.add_argument(
        "--no-review", action="store_true", help="Пропустить второй проход авто-ревью"
    )
    parser.add_argument("--prompt-id", default="")
    parser.add_argument("--chunker-prompt-id", default="")
    parser.add_argument("--review-prompt-id", default="")
    args = parser.parse_args()
    TOTAL_QUESTIONS = args.total_questions
    MAX_LLM_CHUNKER_CHARS = args.max_llm_chunker_chars
    FALLBACK_CHUNK_CHARS = args.fallback_chunk_chars
    MAX_RETRIES = args.max_retries
    ENABLE_REVIEW = not args.no_review
    REVIEW_BATCH_SIZE = args.review_batch_size
    file_path = Path(args.input).expanduser().resolve()

    if not file_path.exists():
        print(f"Файл не найден: {file_path}")
        sys.exit(1)

    client, prompt_id, chunker_prompt_id, review_prompt_id = load_client(
        project_dir, args.prompt_id, args.chunker_prompt_id, args.review_prompt_id
    )

    print(f"Читаю файл: {file_path.name}")
    blocks = extract_blocks(file_path)
    print(f"Извлечено текстовых блоков: {len(blocks)}")

    print("Запускаю умное чанкование через LLM...")
    chunks = smart_chunk_with_llm(client, chunker_prompt_id, blocks, TOTAL_QUESTIONS)

    print("\nПлан чанкования:")
    for idx, ch in enumerate(chunks, start=1):
        br = f" ({ch['block_range']})" if "block_range" in ch else ""
        print(
            f"  {idx}. «{ch['section']}»{br} -> {ch['quota']} вопросов ({len(ch['text'])} симв.)"
        )
    print()

    all_questions: list[dict] = []
    warnings: list[dict] = []

    for idx, chunk in enumerate(chunks, start=1):
        print(
            f"-> Чанк {idx}/{len(chunks)} «{chunk['section']}» (запрос на {chunk['quota']} вопросов)..."
        )

        existing_texts = [q["question"] for q in all_questions]
        result = request_chunk_questions(
            client=client,
            prompt_id=prompt_id,
            chunk=chunk,
            existing_questions=existing_texts,
        )

        if not result.get("sufficient_material", True):
            warnings.append(
                {
                    "chunk_index": idx,
                    "section": chunk["section"],
                    "requested": chunk["quota"],
                    "generated": len(result["questions"]),
                    "comment": result.get("comment", "Недостаточно материала"),
                }
            )

        for q in result["questions"]:
            q["chunk_index"] = idx
            q["section"] = chunk["section"]
            all_questions.append(q)

    for i, q in enumerate(all_questions, start=1):
        q["id"] = i

    if ENABLE_REVIEW and all_questions:
        print("\nЗапускаю этап авто-ревью...")
        all_questions = review_questions(
            client=client,
            review_prompt_id=review_prompt_id,
            questions=all_questions,
            batch_size=REVIEW_BATCH_SIZE,
        )
        for i, q in enumerate(all_questions, start=1):
            q["id"] = i

    section_counts = Counter(q.get("section", "Не указан") for q in all_questions)

    final_output = {
        "source_file": file_path.name,
        "requested_total": TOTAL_QUESTIONS,
        "generated_total": len(all_questions),
        "reviewed": ENABLE_REVIEW,
        "summary_by_section": dict(section_counts),
        "warnings": warnings,
        "questions": all_questions,
    }

    output_path = Path(args.output).expanduser().resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(final_output, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print(f"\nГотово! Сохранено вопросов: {len(all_questions)} -> {output_path.name}")
    print("Сводка по разделам:", dict(section_counts))
    if warnings:
        print("Предупреждения о нехватке материала:", warnings)


if __name__ == "__main__":
    main()

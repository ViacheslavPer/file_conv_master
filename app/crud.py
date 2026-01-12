from app.models import Task, StatusEnum
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.server_utils import convert_to_wav
from app.server_utils import safe_delete_working_file
import uuid
import tempfile
from datetime import datetime
from app.settings import OUT_DIR
from pathlib import Path
from app.server_utils import md5_file
import os

MAX_RETRIES = 2

async def get_result_path(task_id: str, session: AsyncSession) -> Path:
    """
    Возвращает полный путь, куда нужно сохранять результат задачи.
    """
    task = await session.get(Task, task_id)
    if not task:
        return None

    # Берём relative_path из задачи и формируем итоговый путь
    out_file = OUT_DIR / task.relative_path
    out_file.parent.mkdir(parents=True, exist_ok=True)
    final_file = out_file.with_suffix(".txt")
    return final_file

from sqlalchemy.exc import IntegrityError

async def add_task(relative_path: str, source_path: str, session: AsyncSession):
    try:
        md5 = await md5_file(Path(source_path))
    except Exception as e:
        print(f"[ADD TASK ERROR] cannot compute MD5 for {source_path}: {e}")
        md5 = None

    task = Task(
        id=str(uuid.uuid4()),
        relative_path=relative_path,
        source_path=source_path,
        source_md5=md5,  # <-- сохраняем здесь
        working_path=None,
        status=StatusEnum.queued
    )
    session.add(task)
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        print(f"[TASK EXISTS] Task with relative_path={relative_path} already exists")

async def get_next_task(worker_id: str, session: AsyncSession):
    async with session.begin():  # транзакция, откатит изменения при Exception
        result = await session.execute(
            select(Task)
            .where(Task.status == StatusEnum.queued)
            .order_by(Task.created_at)
            .with_for_update(skip_locked=True)
            .limit(1)
        )
        task = result.scalars().first()
        if not task:
            return None

        task.status = StatusEnum.in_progress
        task.assigned_to = worker_id
        task.assigned_at = datetime.now()

        file_path = Path(task.source_path)

        try:
            if file_path.suffix.lower() != ".wav":
                tmp_wav_file = None

                # создаём временный WAV
                with tempfile.NamedTemporaryFile(delete=False, suffix='.wav') as tmp_wav:
                    tmp_wav_file = Path(tmp_wav.name)

                conversion_result = await convert_to_wav(file_path, tmp_wav_file)
                if not conversion_result:
                    raise RuntimeError("FFMPEG conversion failed")

                task.working_path = str(tmp_wav_file)
            else:
                task.working_path = task.source_path
        except Exception as e:
            # Обработка ошибок конвертации
            task.retry_count += 1
            if task.retry_count >= MAX_RETRIES:
                task.status = StatusEnum.failed
                print(f"[TASK FAILED] {task.id} after {task.retry_count} retries: {e}")
            else:
                task.status = StatusEnum.queued
                task.assigned_to = None
                task.assigned_at = None
                print(f"[TASK RETRY] {task.id} retry_count={task.retry_count}: {e}")

            # удаляем временный файл, если он создан
            if tmp_wav_file and tmp_wav_file.exists():
                try:
                    tmp_wav_file.unlink()
                    task.working_path = None
                except Exception as e_file:
                    print(f"[ERROR] cannot delete tmp file {tmp_wav_file}: {e_file}")

            return None

        return task  # session.commit() автоматически через session.begin()

async def complete_task(task_id: str, session: AsyncSession):
    """
    Завершает задачу:
    - помечает статус done
    - удаляет временный working_path, если он отличается от source_path
    - сбрасывает working_path
    """
    try:
        task = await session.get(Task, task_id)
        if not task:
            print(f"[COMPLETE TASK] Task {task_id} not found")
            return

        # 1️⃣ Удаляем временный файл, если нужно
        safe_delete_working_file(task)

        # 2️⃣ Обновляем модель
        task.working_path = None
        task.status = StatusEnum.done

        await session.commit()

        print(f"[COMPLETE TASK] Task {task_id} completed successfully.")

    except Exception as e:
        # общий except на случай проблем с БД
        print(f"[COMPLETE TASK] Unexpected error for task {task_id}: {e}")
        await session.rollback()

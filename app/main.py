from app.db import AsyncSessionLocal
from fastapi import FastAPI, Request, Header, HTTPException
from fastapi.responses import StreamingResponse
from pathlib import Path
from app.scanner import scan
from app.crud import get_next_task as get_next_task_crud
from app.crud import complete_task
from app.settings import OUT_DIR
import aiofiles
from fastapi import UploadFile
from app.models import Task, StatusEnum
from app.server_utils import md5_file
import asyncio
import os
from contextlib import asynccontextmanager
from app.server_utils import safe_delete_working_file
from datetime import datetime, timedelta
from sqlalchemy import select
from app.crud import get_result_path


@asynccontextmanager
async def lifespan(fastapi_app: FastAPI):
    # создаём фоновые задачи
    fastapi_app.state.scan_task = asyncio.create_task(scan_loop())
    fastapi_app.state.ttl_task = asyncio.create_task(ttl_loop(ttl_minutes=60, check_interval=600))

    # сброс зависших задач при старте
    await reset_stuck_tasks(ttl_minutes=0)  # все in_progress → queued

    yield  # приложение запускается

    # graceful shutdown
    for name in ["scan_task", "ttl_task"]:
        task = getattr(fastapi_app.state, name, None)
        if task:
            print(f"[SHUTDOWN] Cancelling {name}...")
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                print(f"[SHUTDOWN] {name} cancelled")

    # сбрасываем все in_progress задачи в queued
    print("[SHUTDOWN] Resetting in_progress tasks back to queued...")
    await reset_stuck_tasks(ttl_minutes=0)

    # Очистка временных WAV-файлов (опционально)
    tmp_wavs = list(Path("/tmp").glob("*.wav"))
    for f in tmp_wavs:
        try:
            f.unlink()
        except Exception:
            pass

app = FastAPI(title="Home Master Server", lifespan=lifespan)

async def reset_stuck_tasks(ttl_minutes: int = 360):
    """
    Сбрасывает зависшие задачи, которые находятся в in_progress дольше TTL.
    """
    cutoff_time = datetime.now() - timedelta(minutes=ttl_minutes)

    async with AsyncSessionLocal() as session:
        result = await session.execute(
            # Выбираем задачи в in_progress старше TTL
            select(Task).where(Task.status == StatusEnum.in_progress,
                               Task.assigned_at < cutoff_time)
        )
        stuck_tasks = result.scalars().all()

        for task in stuck_tasks:
            print(f"[TTL RESET] Resetting stuck task {task.id}")

            # Безопасно удаляем временный working файл
            safe_delete_working_file(task)
            task.working_path = None

            # Сбрасываем статус и поля
            task.status = StatusEnum.queued
            task.assigned_to = None
            task.assigned_at = None

        await session.commit()

async def ttl_loop(ttl_minutes: int = 360, check_interval: int = 600):
    """Проверка и reset зависших задач каждые check_interval секунд"""
    while True:
        try:
            await reset_stuck_tasks(ttl_minutes)
        except Exception as e:
            print(f"[TTL LOOP ERROR] {e}")
        await asyncio.sleep(check_interval)


async def scan_loop():
    while True:
        try:
            await scan()
        except Exception as e:
            print(f"[SCAN ERROR] {e}")
        await asyncio.sleep(3600)  # интервал сканирования


#выбор и отпрвка файла
@app.get("/task")
async def get_next_task(worker_id: str = Header(...)):
    async with AsyncSessionLocal() as session:
        task = await get_next_task_crud(worker_id, session)
        if not task:
            return StreamingResponse(content=iter([b""]), status_code=204)

        file_path = Path(task.working_path)
        if not file_path.exists():
            raise HTTPException(404, f"File not found: {file_path}")

        md5_hash = await md5_file(file_path)

        async def file_iterator():
            async with aiofiles.open(file_path, "rb") as f:
                chunk = await f.read(1024 * 1024)
                while chunk:
                    yield chunk
                    chunk = await f.read(1024 * 1024)

        headers = {
            "X-File-Id": task.id,
            "X-Original-Name": file_path.name,
            "X-Relative-Path": task.relative_path,
            "X-File-MD5": md5_hash
        }

        return StreamingResponse(file_iterator(), headers=headers)

#запись результат + смена статуса в бд
@app.post("/result")
async def post_result(
    file: UploadFile,
    file_id: str = Header(...),
    file_md5: str = Header(...)
):
    async with AsyncSessionLocal() as session:
        # 1️⃣ Получаем задачу
        task = await session.get(Task, file_id)
        if not task:
            raise HTTPException(404, "Task not found")

        # 2️⃣ Получаем путь для сохранения результата
        final_file = await get_result_path(file_id, session)
        tmp_file = final_file.with_suffix(".tmp")

        # 3️⃣ Идемпотентность: если задача уже done
        if task.status == StatusEnum.done:
            if final_file.exists():
                existing_md5 = await md5_file(final_file)
                if existing_md5 == file_md5:
                    # результат уже загружен, идемпотентно возвращаем OK
                    return {"status": "ok"}
                else:
                    # MD5 не совпадает — фиксируем флаг и возвращаем 409
                    task.md5_conflict = True
                    await session.commit()
                    raise HTTPException(409, "MD5 mismatch with existing result")
            # файл отсутствует, но статус done → продолжим сохранять

        try:
            # 4️⃣ Сохраняем поток во временный файл
            async with aiofiles.open(tmp_file, "wb") as f:
                while chunk := await file.read(1024 * 1024):
                    await f.write(chunk)

            # 5️⃣ Проверка MD5
            calculated = await md5_file(tmp_file)
            if calculated != file_md5:
                task.md5_conflict = True
                await session.commit()
                raise ValueError("MD5 mismatch")

            # 6️⃣ Перемещаем tmp → финальный файл
            tmp_file.rename(final_file)

            # 7️⃣ Централизованное завершение задачи
            await complete_task(task.id, session)

            return {"status": "ok"}

        except ValueError:
            # MD5 mismatch
            await session.rollback()
            if tmp_file.exists():
                tmp_file.unlink()
            raise HTTPException(409, "MD5 mismatch")

        except Exception as e:
            # любая другая ошибка
            await session.rollback()
            if tmp_file.exists():
                tmp_file.unlink()
            raise HTTPException(500, str(e))

@app.post("/fail")
async def report_fail(task_id: str = Header(...)):
    """
    Помечает задачу как queued заново.
    Удаляет временный working файл, если он существует и не совпадает с source_path.
    """
    async with AsyncSessionLocal() as session:
        task = await session.get(Task, task_id)
        if task:
            # 1️⃣ Безопасно удаляем временный файл
            safe_delete_working_file(task)

            # 2️⃣ Обновляем поля модели
            task.working_path = None
            task.status = StatusEnum.queued
            task.assigned_to = None
            task.assigned_at = None

            # 3️⃣ Commit в конце
            await session.commit()
            print(f"[FAIL] Task {task_id} reset to queued")

    return {"status": "ok"}


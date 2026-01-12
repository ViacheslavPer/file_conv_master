import os
import shutil
from pathlib import Path
from app.crud import add_task
from app.settings import SRC_DIR, OUT_DIR, PLAIN_COPY_EXTS, MEDIA_EXTS
from sqlalchemy.ext.asyncio import AsyncSession
from app.db import AsyncSessionLocal
from sqlalchemy import select
from app.models import Task
from app.server_utils import md5_file
import asyncio

async def scan():
    for root, _, files in os.walk(SRC_DIR):
        for name in files:
            path = Path(root) / name
            rel = path.relative_to(SRC_DIR)
            ext = path.suffix.lower()

            # -----------------------------
            # Plain файлы
            # -----------------------------
            if ext in PLAIN_COPY_EXTS:
                out_file = OUT_DIR / rel
                out_file.parent.mkdir(parents=True, exist_ok=True)

                try:
                    if out_file.exists():
                        # проверяем md5
                        src_md5 = await md5_file(path)
                        dst_md5 = await md5_file(out_file)
                        if src_md5 == dst_md5:
                            # файл идентичен, пропускаем
                            continue

                    shutil.copy2(path, out_file)
                    print(f"[COPY] {rel}")
                except Exception as e:
                    print(f"[SCAN ERROR] failed to copy {rel}: {e}")
                continue


            # -----------------------------
            # Медиа файлы
            # -----------------------------
            if ext in MEDIA_EXTS:
                async with AsyncSessionLocal() as session:
                    try:
                        # проверяем, есть ли уже задача в БД
                        existing_task = await session.scalar(
                            select(Task).where(Task.relative_path == str(rel))
                        )
                        if existing_task:
                            # Проверяем MD5 только один раз
                            src_md5 = await md5_file(path)
                            if existing_task.source_md5 == src_md5:
                                continue  # дубликат, пропускаем

                        # создаём новую задачу
                        try:
                            await add_task(str(rel), str(path), session)
                        except Exception as e:
                            if "uq_task_relative_path" in str(e):
                                # задача уже есть, пропускаем
                                continue
                            else:
                                raise
                    except Exception as e_task:
                        print(f"[SCAN ERROR] failed to add task {rel}: {e_task}")
import hashlib
from pathlib import Path
from app.models import Task
import asyncio
import aiofiles

from pathlib import Path
from app.models import Task

def safe_delete_working_file(task: Task) -> None:
    """
    Безопасно удаляет working_path, если он существует
    и НЕ совпадает с source_path.
    """
    if not task.working_path or not task.source_path:
        return

    try:
        wp = Path(task.working_path).resolve()
        sp = Path(task.source_path).resolve()

        if wp.exists() and wp != sp:
            wp.unlink()
            task.working_path = None
            print(f"[CLEANUP] Deleted working file {wp}")

    except Exception as e:
        print(f"[CLEANUP ERROR] {e}")

#хэш md5
async def md5_file(path: Path) -> str:
    """Считаем MD5 файла"""
    h = hashlib.md5()

    async with aiofiles.open(path, "rb") as f:
        while True:
            chunk = await f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)

    return h.hexdigest()

async def convert_to_wav(input_path: Path, output_path: Path, timeout_sec: int = 300) -> bool:
    try:
        process = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-y",
            "-i",
            str(input_path),
            str(output_path),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE
        )

        try:
            await asyncio.wait_for(process.wait(), timeout=timeout_sec)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            return False

        return process.returncode == 0

    except Exception:
        return False

import asyncio
import re
from pathlib import Path

import aiofiles
import aiohttp
from bs4 import BeautifulSoup

BASE_URL = "https://en.wikipedia.org/wiki/"
START_URL = "Mike_Wazowski"
SEMAPHORE_COUNT = 3

MAX_DEPTH = 1
MAX_PAGES = 10

BASE_FOLDER = Path(__file__).parent
DATA_FOLDER = BASE_FOLDER / "data"


async def main():
    queue = asyncio.Queue()
    queue.put_nowait((START_URL, 0))
    visited = {START_URL}
    stats = {"visited": 0, "saved": 0, "errors": 0}

    DATA_FOLDER.mkdir(exist_ok=True)

    headers = {"User-Agent": "Lab9/1.0 (stud0000312784@utmn.ru)"}
    timeout = aiohttp.ClientTimeout(total=10)

    sem = asyncio.Semaphore(SEMAPHORE_COUNT)
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        workers = [
            asyncio.create_task(worker(worker_id, queue, visited, session, sem, stats))
            for worker_id in range(SEMAPHORE_COUNT)
        ]
        await queue.join()
        for w in workers:
            w.cancel()

    print("\nИтоги")
    print(f"Посещено: {stats['visited']}")
    print(f"Сохранено: {stats['saved']}")
    print(f"Ошибок: {stats['errors']}")


async def worker(
    worker_id: int,
    queue: asyncio.Queue,
    visited: set,
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    stats: dict,
):
    """Основной цикл сбора данных"""
    while True:
        url, depth = await queue.get()
        stats["visited"] += 1
        try:
            html = await fetch(worker_id, session, url, sem)
            await asyncio.sleep(0.5)

            await parse(html, depth, queue, visited)

            filepath = _ensure_filepath(url)
            async with aiofiles.open(filepath, mode="w", encoding="utf-8") as f:
                await f.write(html)
            stats["saved"] += 1
            print(f"w[{worker_id}] saved: {url}")
        except (ValueError, Exception) as e:
            stats["errors"] += 1
            print(e)
        finally:
            queue.task_done()


async def fetch(
    worker_id: int, session: aiohttp.ClientSession, url, sem: asyncio.Semaphore
):
    """Запрос на получение html"""
    async with sem, session.get(BASE_URL + url) as resp:
        if resp.status == 200:
            html = await resp.text()
            return html
        raise ValueError(f"w[{worker_id}] ERROR: status={resp.status}, url={url}")


async def parse(html: str, depth, queue: asyncio.Queue, visited: set) -> None:
    """Достаем ссылки из html и кладем в очередь"""
    if depth >= MAX_DEPTH:
        return

    soup = BeautifulSoup(html, "html.parser")
    for link in soup.find_all("a"):
        href = link.get("href")

        if BASE_URL not in str(href):
            continue

        href = _clean_url(href)
        if href in visited or len(visited) >= MAX_PAGES:
            continue

        visited.add(href)
        await queue.put((href, depth + 1))


def _clean_url(url) -> str:
    """Убираем мурор из url, чтобы одна и та же
    ссылка не обрабатывалась несколько раз"""
    url = str(url)
    url = url.split("/wiki/")[-1]
    url = url.split("#")[0]
    url = url.split("?")[0]
    url = url.rstrip("/")
    return url


def _ensure_filepath(url: str) -> Path:
    """Делаем имя из url возможным для сохранения"""
    name = re.sub(r'[<>:"/\\|?*\s]', "_", url)[:180]
    return DATA_FOLDER / (name + ".html")


if __name__ == "__main__":
    asyncio.run(main())

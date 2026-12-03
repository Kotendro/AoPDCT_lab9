import asyncio
import sys
import time
from pathlib import Path

import aiohttp
from aiohttp import web

DATA_PREVIEW_LENTH = 60
UP_HTTP_SERVER = True # http://127.0.0.1:8080

latest_results: list[dict] = []


async def get_wrap(session: aiohttp.ClientSession, url: str):
    """Обертка над вызовом API"""
    start = time.perf_counter()
    try:
        async with session.get(url) as resp:
            if resp.status == 200:
                data = await resp.json(content_type=None)
                elapsed = time.perf_counter() - start
                return data, elapsed
            raise ValueError(f"ERROR: status={resp.status}")

    except (ValueError, asyncio.TimeoutError, aiohttp.ClientError) as e:
        elapsed = time.perf_counter() - start
        return e, elapsed


async def collect(session: aiohttp.ClientSession):
    """Сбор данных"""
    tasks = [
        asyncio.create_task(get_wrap(session, "https://catfact.ninja/fact")),
        asyncio.create_task(
            get_wrap(session, "https://uselessfacts.jsph.pl/api/v2/facts/random")
        ),
        asyncio.create_task(get_wrap(session, "https://api.adviceslip.com/advice")),
    ]

    for res in asyncio.as_completed(tasks):
        yield await res


async def run_loop(session: aiohttp.ClientSession):
    """Цикл получения и вывода данных"""
    while True:
        print("\033[H\033[J", end="")

        current = []
        async for data, elapsed in collect(session):
            # Веб вывод
            current.append({"elapsed": round(elapsed, 2), "data": str(data)})
            latest_results[:] = current

            # Консольный вывод
            std_out = str(data)
            if len(std_out) > DATA_PREVIEW_LENTH:
                std_out = std_out[:DATA_PREVIEW_LENTH].strip() + "..."
            print(f"{elapsed:.2f} сек. | {std_out}\n")

        await asyncio.sleep(10)


async def start_web():
    """Запуск веб сервера"""
    HTML_PATH = Path(__file__).parent / "index.html"

    app = web.Application()
    
    async def index_handler(_: web.Request) -> web.Response:
        return web.Response(text=HTML_PATH.read_text(encoding="utf-8"), content_type="text/html")
    
    async def data_handler(_: web.Request) -> web.Response:
        return web.json_response(latest_results)
    
    app.router.add_get("/", index_handler)
    app.router.add_get("/data", data_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 8080).start()
    return runner


async def main():
    timeout = aiohttp.ClientTimeout(total=20)
    session = aiohttp.ClientSession(timeout=timeout)
    runner = await start_web() if UP_HTTP_SERVER else None

    try:
        await run_loop(session)
    finally:
        if runner:
            await runner.cleanup()
        await session.close()


if __name__ == "__main__":
    asyncio.run(main())

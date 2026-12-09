import asyncio
import logging
import os
import httpx
import uvicorn

logger = logging.getLogger("hosting")


async def _self_and_external_ping_loop() -> None:
    interval = max(30, int(os.environ.get("PING_INTERVAL_SECONDS", "120")))
    port = os.environ.get("PORT", "8000")
    external_url = os.environ.get("UPTIME_PING_URL", "").strip()
    local_health = f"http://127.0.0.1:{port}/health"

    while True:
        await asyncio.sleep(interval)
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                await client.get(local_health)
                if external_url:
                    await client.get(external_url)
        except Exception as exc:
            logger.debug("Keep-alive ping error: %s", exc)


if __name__ == "__main__":
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("main:app", host=host, port=port, log_level=os.environ.get("LOG_LEVEL", "info").lower())

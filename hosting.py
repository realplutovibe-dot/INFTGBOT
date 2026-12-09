import asyncio
import logging
import os
import subprocess
import sys
import time

import httpx

logger = logging.getLogger("hosting_supervisor")


async def _self_and_external_ping_loop() -> None:
    port = os.environ.get("PORT", "8000")
    local_health_url = f"http://127.0.0.1:{port}/health"
    external_ping_url = os.environ.get("UPTIME_PING_URL", "").strip()
    interval = max(30, int(os.environ.get("PING_INTERVAL_SECONDS", "120")))

    async with httpx.AsyncClient(timeout=10.0) as client:
        while True:
            await asyncio.sleep(interval)
            try:
                resp = await client.get(local_health_url)
                if resp.status_code == 200:
                    logger.debug("Local /health check OK (200).")
                else:
                    logger.warning("Local /health check returned status %s", resp.status_code)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Local /health ping failed: %s", exc)

            if external_ping_url:
                try:
                    ext_resp = await client.get(external_ping_url)
                    logger.debug("External uptime ping (%s) -> %s", external_ping_url, ext_resp.status_code)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("External uptime ping failed: %s", exc)


def run_uvicorn_server() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))

    cmd = [
        sys.executable,
        "-m",
        "uvicorn",
        "main:app",
        "--host",
        host,
        "--port",
        str(port),
        "--log-level",
        os.environ.get("LOG_LEVEL", "info").lower(),
    ]

    logger.info("Launching Uvicorn service on %s:%s", host, port)
    while True:
        proc = subprocess.Popen(cmd)
        exit_code = proc.wait()
        logger.error("Uvicorn exited with code %s; restarting in 3s...", exit_code)
        time.sleep(3)


if __name__ == "__main__":
    run_uvicorn_server()

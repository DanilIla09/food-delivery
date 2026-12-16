"""FastAPI application skeleton: start-up, background loops, error mapping."""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from .pg import TRANSIENT

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("aiokafka").setLevel(logging.ERROR)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("service")


async def supervise(name: str, loop):
    """Keep a background loop alive: log the error and start it again."""
    while True:
        try:
            await loop()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("loop %s failed, restarting: %r", name, e)
            await asyncio.sleep(1)


def create_app(title: str, startup) -> FastAPI:
    """`startup(app)` prepares resources and returns {loop name: coroutine function}."""
    @asynccontextmanager
    async def lifespan(app):
        loops = await startup(app)
        tasks = [asyncio.create_task(supervise(n, f)) for n, f in loops.items()]
        log.info("%s started", title)
        yield
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    app = FastAPI(title=title, lifespan=lifespan)

    async def unavailable(_, exc):
        log.warning("503: %r", exc)
        return JSONResponse({"detail": "storage temporarily unavailable, retry"}, 503,
                            headers={"Retry-After": "1"})

    for cls in TRANSIENT:
        app.add_exception_handler(cls, unavailable)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    return app

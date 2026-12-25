import asyncio
import hmac
import itertools
import os
import time

from mcp.server.fastmcp import FastMCP
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

AGENT_TOKEN = os.environ["AGENT_TOKEN"]
MCP_SECRET = os.environ["MCP_SECRET"]
PORT = int(os.environ.get("PORT", "8000"))

mcp = FastMCP(
    "delta-relay",
    host="0.0.0.0",
    port=PORT,
    stateless_http=True,
    streamable_http_path=f"/mcp/{MCP_SECRET}",
)

_job_ids = itertools.count(1)
_pending: asyncio.Queue = asyncio.Queue()
_results: dict[int, dict] = {}
_events: dict[int, asyncio.Event] = {}
_last_poll = 0.0


def _authorized(request: Request) -> bool:
    got = request.headers.get("authorization", "").encode()
    want = f"Bearer {AGENT_TOKEN}".encode()
    return hmac.compare_digest(got, want)


def _format_result(result: dict) -> str:
    status = "ok" if result.get("ok") else "error"
    parts = [f"status: {status}"]
    if result.get("output"):
        parts.append("output:\n" + result["output"])
    if result.get("returned"):
        parts.append("returned: " + result["returned"])
    if result.get("error"):
        parts.append("error: " + result["error"])
    return "\n".join(parts)


@mcp.tool()
async def run_script(code: str, timeout: float = 20.0) -> str:
    """Queue Luau code for the Delta agent and wait for its output.

    Waits up to `timeout` seconds (capped at 55). If no result arrives in time,
    returns the job id; fetch it later with get_result.
    """
    job_id = next(_job_ids)
    event = asyncio.Event()
    _events[job_id] = event
    await _pending.put({"id": job_id, "code": code})
    try:
        await asyncio.wait_for(event.wait(), timeout=min(max(timeout, 1.0), 55.0))
    except asyncio.TimeoutError:
        agent_age = time.time() - _last_poll if _last_poll else None
        hint = (
            "agent has never polled"
            if agent_age is None
            else f"agent last polled {agent_age:.0f}s ago"
        )
        return f"job {job_id} queued, no result yet ({hint}). Use get_result({job_id})."
    return _format_result(_results[job_id])


@mcp.tool()
async def get_result(job_id: int) -> str:
    """Fetch the result of a previously queued job."""
    if job_id in _results:
        return _format_result(_results[job_id])
    if job_id in _events:
        return f"job {job_id} is still pending"
    return f"job {job_id} is unknown"


@mcp.tool()
async def agent_status() -> str:
    """Report whether the Delta agent has polled recently."""
    if not _last_poll:
        return "agent has never connected"
    return f"agent last polled {time.time() - _last_poll:.1f}s ago, {_pending.qsize()} job(s) queued"


@mcp.custom_route("/agent/poll", methods=["GET"])
async def agent_poll(request: Request) -> Response:
    global _last_poll
    if not _authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    _last_poll = time.time()
    try:
        job = _pending.get_nowait()
    except asyncio.QueueEmpty:
        return Response(status_code=204)
    return JSONResponse(job)


@mcp.custom_route("/agent/result", methods=["POST"])
async def agent_result(request: Request) -> Response:
    if not _authorized(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    try:
        body = await request.json()
        job_id = int(body["id"])
    except (ValueError, KeyError, TypeError):
        return JSONResponse({"error": "bad payload"}, status_code=400)
    if job_id not in _events:
        return JSONResponse({"error": "unknown job"}, status_code=404)
    _results[job_id] = {
        "ok": bool(body.get("ok")),
        "output": str(body.get("output", ""))[:20000],
        "returned": str(body.get("returned", ""))[:5000],
        "error": str(body.get("error", ""))[:5000],
    }
    _events[job_id].set()
    return JSONResponse({"stored": job_id})


if __name__ == "__main__":
    mcp.run(transport="streamable-http")

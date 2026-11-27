#!/usr/bin/env python3
"""FastAPI live web viewer bridging YouTube/audio streams to WhisperLiveKit (/asr)."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Literal, Optional, Sequence
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel
import uvicorn
import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException

import yt_to_wlk
from yt_to_wlk import (
    DEFAULT_WS_URL,
    TranscriptLine,
    TranscriptState,
    WEBM_READ_SIZE,
    build_ffmpeg_command,
    build_ws_url,
    build_yt_dlp_command,
    compute_pcm_chunk_bytes,
    read_audio_chunk,
    read_stderr_tail,
    resolve_binary,
    resolve_pacing_info,
    terminate_process,
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent
WEB_YT_DIR = PROJECT_ROOT / "web_yt"

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8002
READY_TO_STOP_TIMEOUT_SEC = 3.0
STOP_TASK_TIMEOUT_SEC = 5.0


class StartRequest(BaseModel):
    """Request payload for starting a YouTube or local audio transcription stream."""

    url: Optional[str] = None
    audio_file: Optional[str] = None
    ws_url: Optional[str] = None
    pacing: Literal["auto", "on", "off"] = "auto"
    language: Optional[str] = None
    cookies_from_browser: Optional[str] = None


@dataclass
class StreamSession:
    """Parameters and cancellation signal for a single streaming session."""

    source: Optional[str]
    audio_file: Optional[str]
    ws_url: str
    pacing_mode: str = "auto"
    language: Optional[str] = None
    cookies_from_browser: Optional[str] = None
    chunk_ms: int = 100
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)


def _demo_seed_lines() -> list[dict[str, Any]]:
    return [
        {
            "id": 1,
            "wall_time": "14:10:12",
            "speaker": 1,
            "text": "시청자 여러분 안녕하십니까. 오후 주요 뉴스 전해드립니다.",
        },
        {
            "id": 2,
            "wall_time": "14:10:28",
            "speaker": 1,
            "text": "엔비디아의 차세대 인공지능 칩 공급 일정을 둘러싸고 글로벌 반도체 업계의 관심이 집중되고 있습니다.",
        },
        {
            "id": 3,
            "wall_time": "14:10:49",
            "speaker": 1,
            "text": "트럼프 행정부의 관세 정책 조정 가능성과 관련해 주요 수출 기업들이 대응 전략을 점검하고 있습니다.",
        },
        {
            "id": 4,
            "wall_time": "14:11:15",
            "speaker": 1,
            "text": "서울 시내 대형 다중이용시설에 대한 수질 및 공조 설비 위생 점검 결과도 곧 발표될 예정입니다.",
        },
    ]


class StreamManager:
    """Manages a single active YouTube/audio -> WLK stream and broadcasts events."""

    def __init__(
        self,
        default_ws_url: str = DEFAULT_WS_URL,
        *,
        demo: bool = False,
        readonly: bool = False,
    ) -> None:
        self.default_ws_url = default_ws_url
        self.demo = demo
        self.readonly = readonly
        self._lock = asyncio.Lock()
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._session_task: Optional[asyncio.Task[None]] = None
        self._active_session: Optional[StreamSession] = None
        self._generation = 0

        if demo:
            self.status = "streaming"
            self.url = "https://www.youtube.com/@ytnnews24/live"
            self.ws_url = default_ws_url
            self.is_live: Optional[bool] = True
            self.started_at: Optional[float] = time.time() - 187.0
            self.error: Optional[str] = None
            self.lines: list[dict[str, Any]] = _demo_seed_lines()
            self.partial = "서울시는 레지오넬라균 검출 여부를 확인하기 위해 다음 주부터 현장 점검을 확대할 계획이라고..."
            self._next_line_id = len(self.lines) + 1
        else:
            self.status = "idle"
            self.url = ""
            self.ws_url = default_ws_url
            self.is_live = None
            self.started_at = None
            self.error = None
            self.lines = []
            self.partial = ""
            self._next_line_id = 1

    def _public_ws_url(self) -> str:
        return "" if self.readonly else self.ws_url

    def _public_url(self) -> str:
        if not self.readonly:
            return self.url
        scheme = urlsplit(self.url).scheme.lower()
        return self.url if scheme in ("http", "https") else ""

    def _public_error(self, error: Optional[str]) -> Optional[str]:
        if not error:
            return None
        if self.readonly:
            return "스트림 연결 또는 전사 중 오류가 발생했습니다."
        return error

    def get_state(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of the stream state."""
        return {
            "status": self.status,
            "url": self._public_url(),
            "ws_url": self._public_ws_url(),
            "is_live": self.is_live,
            "started_at": self.started_at,
            "error": self._public_error(self.error),
            "lines": [dict(line) for line in self.lines],
            "partial": self.partial,
            "demo": self.demo,
            "readonly": self.readonly,
        }

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(queue)

    async def _broadcast(self, event: dict[str, Any]) -> None:
        if not self._subscribers:
            return
        dead: list[asyncio.Queue[dict[str, Any]]] = []
        for queue in list(self._subscribers):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                dead.append(queue)
        for queue in dead:
            self._subscribers.discard(queue)

    async def _broadcast_status(self) -> None:
        await self._broadcast(
            {
                "type": "status",
                "status": self.status,
                "url": self._public_url(),
                "ws_url": self._public_ws_url(),
                "is_live": self.is_live,
                "started_at": self.started_at,
                "error": self._public_error(self.error),
            }
        )

    async def _append_lines(self, emitted: Sequence[TranscriptLine]) -> None:
        if not emitted:
            return
        for item in emitted:
            if item.is_skippable():
                continue
            wall_time = item.wall_time or datetime.now().strftime("%H:%M:%S")
            record = {
                "id": self._next_line_id,
                "wall_time": wall_time,
                "speaker": item.speaker,
                "text": item.text,
            }
            self._next_line_id += 1
            self.lines.append(record)
            await self._broadcast({"type": "line", "line": record})

    async def _set_partial(self, text: str) -> None:
        if text == self.partial:
            return
        self.partial = text
        await self._broadcast({"type": "partial", "text": text})

    async def start(self, req: StartRequest) -> dict[str, Any]:
        """Validate request, stop any running stream, and start a new streaming session."""
        url = (req.url or "").strip() or None
        audio_file = (req.audio_file or "").strip() or None
        if bool(url) == bool(audio_file):
            raise ValueError("Provide either `url` or `audio_file` (not both).")

        if url is not None:
            url_scheme = urlsplit(url).scheme.lower()
            if url_scheme not in ("http", "https"):
                raise ValueError("`url` must start with http:// or https://.")

        if audio_file is not None and not Path(audio_file).is_file():
            raise ValueError(f"Audio file not found: {audio_file}")

        ws_url = (req.ws_url or self.default_ws_url).strip() or self.default_ws_url
        scheme = urlsplit(ws_url).scheme.lower()
        if scheme not in ("ws", "wss"):
            raise ValueError("`ws_url` must start with ws:// or wss://.")

        language = (req.language or "").strip() or None
        cookies = (req.cookies_from_browser or "").strip() or None

        async with self._lock:
            if self._session_task is not None and not self._session_task.done():
                await self._stop_locked()

            self._generation += 1
            gen = self._generation
            self.status = "connecting"
            self.url = url if url is not None else str(audio_file)
            self.ws_url = ws_url
            self.is_live = False if audio_file is not None else None
            self.started_at = None
            self.error = None
            await self._set_partial("")

            session = StreamSession(
                source=url,
                audio_file=audio_file,
                ws_url=ws_url,
                pacing_mode=req.pacing,
                language=language,
                cookies_from_browser=cookies,
            )
            self._active_session = session
            await self._broadcast_status()
            self._session_task = asyncio.create_task(self._run_stream(session, gen))
            return self.get_state()

    async def stop(self) -> dict[str, Any]:
        """Stop the active stream cleanly if running."""
        async with self._lock:
            return await self._stop_locked()

    async def _stop_locked(self) -> dict[str, Any]:
        session = self._active_session
        task = self._session_task
        if task is None or task.done():
            self._active_session = None
            self._session_task = None
            changed = False
            if self.status != "idle":
                self.status = "idle"
                self.started_at = None
                changed = True
            await self._set_partial("")
            if changed:
                await self._broadcast_status()
            return self.get_state()

        self.status = "stopping"
        await self._broadcast_status()
        if session is not None:
            session.stop_event.set()

        try:
            await asyncio.wait_for(task, timeout=STOP_TASK_TIMEOUT_SEC)
        except asyncio.TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        finally:
            self._active_session = None
            self._session_task = None
            if self.status not in ("idle", "error"):
                self.status = "idle"
                self.started_at = None
                await self._set_partial("")
                await self._broadcast_status()
        return self.get_state()

    async def clear(self) -> dict[str, Any]:
        """Clear accumulated transcript lines and partial preview."""
        async with self._lock:
            self.lines.clear()
            self.partial = ""
            await self._broadcast({"type": "cleared"})
            return self.get_state()

    def format_download_text(self) -> str:
        """Render confirmed lines as `[HH:MM:SS] text` lines for download."""
        rendered: list[str] = []
        for item in self.lines:
            ts = str(item.get("wall_time") or "00:00:00")
            speaker = int(item.get("speaker") or 1)
            text = str(item.get("text") or "").strip()
            if not text:
                continue
            body = f"[S{speaker}] {text}" if speaker > 1 else text
            rendered.append(f"[{ts}] {body}")
        return ("\n".join(rendered) + "\n") if rendered else ""

    async def _run_stream(self, session: StreamSession, gen: int) -> None:
        yt_proc: Optional[asyncio.subprocess.Process] = None
        ff_proc: Optional[asyncio.subprocess.Process] = None
        yt_stderr_task: Optional[asyncio.Task[str]] = None
        ff_stderr_task: Optional[asyncio.Task[str]] = None
        error_message: Optional[str] = None
        intended_stop = False

        def log_verbose(msg: str) -> None:
            logger.debug("%s", msg)

        try:
            ffmpeg_bin = resolve_binary("ffmpeg")
            yt_dlp_bin = None if session.audio_file else resolve_binary("yt-dlp")

            ws_connect_url = build_ws_url(
                session.ws_url,
                mode="diff",
                language=session.language,
            )

            pacing, is_live = await resolve_pacing_info(
                pacing_mode=session.pacing_mode,
                source=session.source,
                audio_file=session.audio_file,
                yt_dlp_bin=yt_dlp_bin,
                cookies_from_browser=session.cookies_from_browser,
                log_verbose=log_verbose,
            )

            if session.stop_event.is_set() or gen != self._generation:
                intended_stop = True
                return

            if gen == self._generation:
                self.is_live = is_live
                await self._broadcast_status()

            async with websockets.connect(ws_connect_url, max_size=16 * 1024 * 1024) as ws:
                recv_first_task = asyncio.create_task(ws.recv())
                stop_wait_task = asyncio.create_task(session.stop_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {recv_first_task, stop_wait_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    if not stop_wait_task.done():
                        stop_wait_task.cancel()
                    await asyncio.gather(stop_wait_task, return_exceptions=True)

                if session.stop_event.is_set() and recv_first_task not in done:
                    intended_stop = True
                    recv_first_task.cancel()
                    await asyncio.gather(recv_first_task, return_exceptions=True)
                    return

                first_raw = recv_first_task.result()
                if isinstance(first_raw, bytes):
                    raise RuntimeError("WLK 서버에서 초기 JSON config 대신 바이너리 프레임을 받았습니다.")
                config_msg = json.loads(first_raw)

                if config_msg.get("type") == "error":
                    raise RuntimeError(str(config_msg.get("error") or "WLK 서버가 오류를 반환했습니다."))
                if config_msg.get("type") != "config":
                    raise RuntimeError(
                        f"WLK 서버 초기 응답이 config가 아닙니다: {config_msg.get('type')!r}"
                    )

                use_audio_worklet = bool(config_msg.get("useAudioWorklet", False))
                read_size = (
                    compute_pcm_chunk_bytes(session.chunk_ms)
                    if use_audio_worklet
                    else WEBM_READ_SIZE
                )

                if session.audio_file is not None:
                    ff_cmd = build_ffmpeg_command(
                        ffmpeg_bin=ffmpeg_bin,
                        input_source=session.audio_file,
                        use_audio_worklet=use_audio_worklet,
                        pacing=pacing,
                    )
                    ff_proc = await asyncio.create_subprocess_exec(
                        *ff_cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                else:
                    assert yt_dlp_bin is not None and session.source is not None
                    yt_cmd = build_yt_dlp_command(
                        yt_dlp_bin=yt_dlp_bin,
                        source=session.source,
                        cookies_from_browser=session.cookies_from_browser,
                    )
                    ff_cmd = build_ffmpeg_command(
                        ffmpeg_bin=ffmpeg_bin,
                        input_source="pipe:0",
                        use_audio_worklet=use_audio_worklet,
                        pacing=pacing,
                    )
                    read_fd: Optional[int]
                    write_fd: Optional[int]
                    read_fd, write_fd = os.pipe()
                    try:
                        try:
                            yt_proc = await asyncio.create_subprocess_exec(
                                *yt_cmd,
                                stdout=write_fd,
                                stderr=asyncio.subprocess.PIPE,
                            )
                        finally:
                            if write_fd is not None:
                                os.close(write_fd)
                                write_fd = None
                        ff_proc = await asyncio.create_subprocess_exec(
                            *ff_cmd,
                            stdin=read_fd,
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE,
                        )
                    finally:
                        if write_fd is not None:
                            os.close(write_fd)
                            write_fd = None
                        if read_fd is not None:
                            os.close(read_fd)
                            read_fd = None

                if yt_proc is not None:
                    yt_stderr_task = asyncio.create_task(read_stderr_tail(yt_proc.stderr))
                ff_stderr_task = asyncio.create_task(read_stderr_tail(ff_proc.stderr))

                if gen == self._generation and not session.stop_event.is_set():
                    self.status = "streaming"
                    self.started_at = time.time()
                    await self._broadcast_status()

                state = TranscriptState(timestamp_mode="wall")
                eof_sent_event = asyncio.Event()
                ff_terminated_by_us = False
                yt_terminated_by_us = False

                async def send_eof() -> None:
                    if not eof_sent_event.is_set():
                        eof_sent_event.set()
                        try:
                            await ws.send(b"")
                        except ConnectionClosed:
                            pass

                async def sender_loop() -> None:
                    nonlocal ff_terminated_by_us, yt_terminated_by_us, intended_stop
                    assert ff_proc is not None and ff_proc.stdout is not None
                    try:
                        while not session.stop_event.is_set():
                            read_task = asyncio.create_task(
                                read_audio_chunk(ff_proc.stdout, read_size, exact=use_audio_worklet)
                            )
                            stop_task = asyncio.create_task(session.stop_event.wait())
                            done, pending = await asyncio.wait(
                                {read_task, stop_task},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            for task_item in pending:
                                task_item.cancel()
                            await asyncio.gather(*pending, return_exceptions=True)

                            if stop_task in done and read_task not in done:
                                intended_stop = True
                                break

                            chunk = read_task.result()
                            if not chunk:
                                break
                            await ws.send(chunk)
                    except ConnectionClosed:
                        pass
                    finally:
                        if session.stop_event.is_set():
                            intended_stop = True
                        else:
                            if ff_proc.returncode is None:
                                try:
                                    await asyncio.wait_for(ff_proc.wait(), timeout=1.0)
                                except asyncio.TimeoutError:
                                    pass
                            if yt_proc is not None and yt_proc.returncode is None:
                                try:
                                    await asyncio.wait_for(yt_proc.wait(), timeout=0.2)
                                except asyncio.TimeoutError:
                                    pass
                        if await terminate_process(ff_proc):
                            ff_terminated_by_us = True
                        if await terminate_process(yt_proc):
                            yt_terminated_by_us = True
                        await send_eof()

                async def receiver_loop() -> Optional[str]:
                    nonlocal intended_stop
                    loop = asyncio.get_running_loop()
                    eof_deadline: Optional[float] = None
                    try:
                        while True:
                            recv_task = asyncio.create_task(ws.recv())
                            if eof_deadline is None:
                                eof_wait_task = asyncio.create_task(eof_sent_event.wait())
                                done, _ = await asyncio.wait(
                                    {recv_task, eof_wait_task},
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                if not eof_wait_task.done():
                                    eof_wait_task.cancel()
                                await asyncio.gather(eof_wait_task, return_exceptions=True)
                                if recv_task not in done:
                                    eof_deadline = loop.time() + READY_TO_STOP_TIMEOUT_SEC
                                    remaining = max(0.0, eof_deadline - loop.time())
                                    try:
                                        raw_msg = await asyncio.wait_for(recv_task, timeout=remaining)
                                    except asyncio.TimeoutError:
                                        break
                                else:
                                    raw_msg = recv_task.result()
                            else:
                                remaining = eof_deadline - loop.time()
                                if remaining <= 0:
                                    recv_task.cancel()
                                    await asyncio.gather(recv_task, return_exceptions=True)
                                    break
                                try:
                                    raw_msg = await asyncio.wait_for(recv_task, timeout=remaining)
                                except asyncio.TimeoutError:
                                    break

                            if isinstance(raw_msg, bytes):
                                continue
                            payload = json.loads(raw_msg)
                            msg_type = payload.get("type")

                            if msg_type == "ready_to_stop":
                                flushed = state.flush()
                                if gen == self._generation:
                                    await self._append_lines(flushed)
                                    await self._set_partial("")
                                return None

                            if msg_type == "error" or payload.get("status") == "error":
                                err = str(payload.get("error") or "WLK 서버 전사 오류가 발생했습니다.")
                                intended_stop = True
                                session.stop_event.set()
                                return err

                            emitted = state.apply(payload)
                            if gen == self._generation:
                                await self._append_lines(emitted)
                                await self._set_partial(state.live_preview)

                        flushed = state.flush()
                        if gen == self._generation:
                            await self._append_lines(flushed)
                            await self._set_partial("")
                        return None
                    except ConnectionClosed as exc:
                        flushed = state.flush()
                        if gen == self._generation:
                            await self._append_lines(flushed)
                            await self._set_partial("")
                        if exc.code in (1000, 1001) or session.stop_event.is_set():
                            return None
                        intended_stop = True
                        session.stop_event.set()
                        return f"WLK WebSocket 연결이 비정상 종료되었습니다 (code={exc.code})."

                sender_task = asyncio.create_task(sender_loop())
                receiver_task = asyncio.create_task(receiver_loop())
                try:
                    recv_err = await receiver_task
                finally:
                    session.stop_event.set()
                    await asyncio.gather(sender_task, return_exceptions=True)

                if recv_err:
                    error_message = recv_err

                ff_failed = (
                    not intended_stop
                    and not ff_terminated_by_us
                    and ff_proc is not None
                    and ff_proc.returncode not in (None, 0)
                )
                yt_failed = (
                    not intended_stop
                    and not yt_terminated_by_us
                    and yt_proc is not None
                    and yt_proc.returncode not in (None, 0)
                )

                ff_err = await ff_stderr_task if ff_stderr_task is not None else ""
                yt_err = await yt_stderr_task if yt_stderr_task is not None else ""

                if error_message is None:
                    if yt_failed:
                        detail = yt_err or f"exit code {yt_proc.returncode}"
                        error_message = f"yt-dlp 오류: {detail}"
                    elif ff_failed:
                        detail = ff_err or f"exit code {ff_proc.returncode}"
                        error_message = f"ffmpeg 오류: {detail}"
        except asyncio.CancelledError:
            intended_stop = True
            raise
        except FileNotFoundError as exc:
            error_message = str(exc)
        except ConnectionClosed as exc:
            if not intended_stop and not session.stop_event.is_set():
                error_message = f"WLK WebSocket 연결 종료 (code={exc.code})."
        except (OSError, WebSocketException, RuntimeError, ValueError) as exc:
            error_message = str(exc) or exc.__class__.__name__
        finally:
            stderr_tasks = [t for t in (ff_stderr_task, yt_stderr_task) if t is not None]
            for task_item in stderr_tasks:
                if not task_item.done():
                    task_item.cancel()
            if stderr_tasks:
                await asyncio.gather(*stderr_tasks, return_exceptions=True)
            await terminate_process(ff_proc)
            await terminate_process(yt_proc)

            if gen == self._generation:
                self._active_session = None
                self.started_at = None
                await self._set_partial("")
                if error_message:
                    self.status = "error"
                    self.error = error_message
                    await self._broadcast({"type": "error", "error": self._public_error(error_message)})
                else:
                    self.status = "idle"
                    self.error = None
                await self._broadcast_status()


def _static_asset_response(filename: str, media_type: str) -> FileResponse:
    path = WEB_YT_DIR / filename
    return FileResponse(
        path,
        media_type=media_type,
        headers={"Cache-Control": "no-cache"},
    )


def create_yt_web_app(
    default_ws_url: str = DEFAULT_WS_URL,
    *,
    demo: bool = False,
    readonly: bool = False,
    autostart_url: Optional[str] = None,
) -> FastAPI:
    """Create the FastAPI application serving the YouTube live viewer UI and APIs."""
    normalized_autostart_url = (autostart_url or "").strip() or None
    if normalized_autostart_url is not None:
        scheme = urlsplit(normalized_autostart_url).scheme.lower()
        if scheme not in ("http", "https"):
            raise ValueError("`autostart_url` must start with http:// or https://.")

    manager = StreamManager(default_ws_url=default_ws_url, demo=demo, readonly=readonly)

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        if normalized_autostart_url is not None and not demo:
            await application.state.stream_manager.start(StartRequest(url=normalized_autostart_url))
        yield
        await application.state.stream_manager.stop()

    application = FastAPI(title="YouTube Live WhisperLiveKit Viewer", lifespan=lifespan)
    application.state.stream_manager = manager

    if not readonly:
        application.add_middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_credentials=False,
            allow_methods=["*"],
            allow_headers=["*"],
        )

    @application.get("/")
    async def index() -> FileResponse:
        return _static_asset_response("index.html", "text/html; charset=utf-8")

    @application.get("/styles.css")
    async def styles() -> FileResponse:
        return _static_asset_response("styles.css", "text/css; charset=utf-8")

    @application.get("/app.js")
    async def app_js() -> FileResponse:
        return _static_asset_response("app.js", "application/javascript; charset=utf-8")

    @application.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse(
            {
                "status": "ok",
                "stream_status": manager.status,
                "default_ws_url": "" if readonly else manager.default_ws_url,
            }
        )

    @application.get("/api/state")
    async def api_state() -> JSONResponse:
        return JSONResponse(manager.get_state())

    @application.post("/api/start")
    async def api_start(req: Optional[StartRequest] = None) -> JSONResponse:
        if readonly:
            raise HTTPException(status_code=403, detail="Read-only mode enabled")
        if req is None:
            req = StartRequest()
        try:
            state = await manager.start(req)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return JSONResponse(state)

    @application.post("/api/stop")
    async def api_stop() -> JSONResponse:
        if readonly:
            raise HTTPException(status_code=403, detail="Read-only mode enabled")
        state = await manager.stop()
        return JSONResponse(state)

    @application.post("/api/clear")
    async def api_clear() -> JSONResponse:
        if readonly:
            raise HTTPException(status_code=403, detail="Read-only mode enabled")
        state = await manager.clear()
        return JSONResponse(state)

    @application.get("/api/download")
    async def api_download() -> PlainTextResponse:
        content = manager.format_download_text()
        return PlainTextResponse(
            content=content,
            media_type="text/plain; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="transcript.txt"'},
        )

    @application.websocket("/ws/events")
    async def ws_events(websocket: WebSocket) -> None:
        await websocket.accept()
        queue = manager.subscribe()
        try:
            await websocket.send_json({"type": "snapshot", **manager.get_state()})

            async def writer() -> None:
                while True:
                    event = await queue.get()
                    await websocket.send_json(event)

            async def reader() -> None:
                try:
                    while True:
                        await websocket.receive_text()
                except WebSocketDisconnect:
                    pass

            writer_task = asyncio.create_task(writer())
            reader_task = asyncio.create_task(reader())
            try:
                done, _ = await asyncio.wait(
                    {writer_task, reader_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task_item in done:
                    exc = task_item.exception()
                    if exc is not None and not isinstance(exc, WebSocketDisconnect):
                        raise exc
            finally:
                for task_item in (writer_task, reader_task):
                    if not task_item.done():
                        task_item.cancel()
                await asyncio.gather(writer_task, reader_task, return_exceptions=True)
        except WebSocketDisconnect:
            pass
        finally:
            manager.unsubscribe(queue)

    return application


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Lightweight FastAPI web viewer for YouTube Live/VOD -> WhisperLiveKit.",
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Bind host (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Bind port (default: {DEFAULT_PORT})")
    parser.add_argument(
        "--ws-url",
        default=DEFAULT_WS_URL,
        help=f"Default WhisperLiveKit /asr WebSocket URL (default: {DEFAULT_WS_URL})",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Start with pre-populated Korean broadcast demo transcript lines for UI preview.",
    )
    parser.add_argument(
        "--readonly",
        action="store_true",
        help="Enable read-only viewer mode (blocks stream/transcript control APIs and hides control UI).",
    )
    parser.add_argument(
        "--autostart-url",
        default=None,
        metavar="URL",
        help="Automatically start streaming this YouTube URL when the server starts.",
    )
    return parser


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    return build_parser().parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> None:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    application = create_yt_web_app(
        default_ws_url=args.ws_url,
        demo=args.demo,
        readonly=args.readonly,
        autostart_url=args.autostart_url,
    )
    uvicorn.run(
        app=application,
        host=args.host,
        port=args.port,
        reload=False,
        log_level="info",
        lifespan="on",
    )


if __name__ == "__main__":
    main()

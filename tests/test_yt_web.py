"""Unit and mock-WLK end-to-end tests for yt_web.py and web_yt/."""

from __future__ import annotations

import asyncio
import contextlib
import json
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
import httpx
import uvicorn
import websockets

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import yt_to_wlk  # noqa: E402
import yt_web  # noqa: E402


def _make_test_wav(path: Path, duration: float = 0.5) -> None:
    ffmpeg = yt_to_wlk.resolve_binary("ffmpeg")
    subprocess.run(
        [
            ffmpeg,
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=440:duration={duration}",
            "-ar",
            "16000",
            "-ac",
            "1",
            str(path),
        ],
        check=True,
    )


class YtWebStaticAndApiTests(unittest.TestCase):
    """Verify static assets, /health, /api/state, /api/clear, /api/download, and JS syntax."""

    def test_static_assets_and_basic_endpoints(self) -> None:
        app = yt_web.create_yt_web_app(default_ws_url="ws://127.0.0.1:8001/asr")
        with TestClient(app) as client:
            health = client.get("/health")
            self.assertEqual(health.status_code, 200)
            self.assertEqual(
                health.json(),
                {
                    "status": "ok",
                    "stream_status": "idle",
                    "default_ws_url": "ws://127.0.0.1:8001/asr",
                },
            )

            index_res = client.get("/")
            self.assertEqual(index_res.status_code, 200)
            self.assertIn("text/html", index_res.headers["content-type"])
            self.assertEqual(index_res.headers.get("cache-control"), "no-cache")
            self.assertIn("YouTube Live 실시간 전사", index_res.text)
            self.assertIn('value="https://www.youtube.com/@ytnnews24/live"', index_res.text)

            css_res = client.get("/styles.css")
            self.assertEqual(css_res.status_code, 200)
            self.assertIn("text/css", css_res.headers["content-type"])
            self.assertIn("keep-all", css_res.text)

            js_res = client.get("/app.js")
            self.assertEqual(js_res.status_code, 200)
            self.assertIn("/ws/events", js_res.text)
            self.assertIn("/api/state", js_res.text)
            self.assertIn('window.location.protocol === "https:" ? "wss:" : "ws:"', js_res.text)

            state_res = client.get("/api/state")
            self.assertEqual(state_res.status_code, 200)
            state_json = state_res.json()
            self.assertEqual(state_json["status"], "idle")
            self.assertIs(state_json["demo"], False)
            self.assertEqual(state_json["lines"], [])
            self.assertEqual(state_json["partial"], "")

            clear_res = client.post("/api/clear")
            self.assertEqual(clear_res.status_code, 200)
            self.assertEqual(clear_res.json()["lines"], [])

            dl_res = client.get("/api/download")
            self.assertEqual(dl_res.status_code, 200)
            self.assertIn("text/plain", dl_res.headers["content-type"])
            self.assertIn("transcript.txt", dl_res.headers.get("content-disposition", ""))

    def test_demo_mode_and_clear_download(self) -> None:
        app = yt_web.create_yt_web_app(demo=True)
        with TestClient(app) as client:
            state = client.get("/api/state").json()
            self.assertEqual(state["status"], "streaming")
            self.assertIs(state["demo"], True)
            self.assertGreaterEqual(len(state["lines"]), 3)
            self.assertTrue(state["partial"])

            dl_text = client.get("/api/download").text
            self.assertRegex(dl_text, r"^\[\d{2}:\d{2}:\d{2}\] ")

            cleared = client.post("/api/clear").json()
            self.assertEqual(cleared["lines"], [])
            self.assertEqual(cleared["partial"], "")
            self.assertEqual(client.get("/api/download").text, "")

    def test_start_validation_errors(self) -> None:
        app = yt_web.create_yt_web_app()
        with TestClient(app) as client:
            bad_empty = client.post("/api/start", json={})
            self.assertEqual(bad_empty.status_code, 400)

            bad_file = client.post("/api/start", json={"audio_file": "/nonexistent/missing.wav"})
            self.assertEqual(bad_file.status_code, 400)

            bad_ws = client.post(
                "/api/start",
                json={"url": "https://www.youtube.com/watch?v=test", "ws_url": "http://127.0.0.1:8001/asr"},
            )
            self.assertEqual(bad_ws.status_code, 400)

            bad_url_scheme = client.post(
                "/api/start",
                json={"url": "file:///etc/passwd"},
            )
            self.assertEqual(bad_url_scheme.status_code, 400)

    def test_readonly_mode_blocks_writes_and_masks_internal_state(self) -> None:
        app = yt_web.create_yt_web_app(
            default_ws_url="ws://127.0.0.1:8001/asr",
            demo=True,
            readonly=True,
        )
        manager = app.state.stream_manager
        manager.error = "yt-dlp error: /home/user/secret/path failed"

        with TestClient(app) as client:
            for endpoint, payload in (
                ("/api/start", {"url": "https://www.youtube.com/watch?v=test"}),
                ("/api/start", None),
                ("/api/stop", None),
                ("/api/clear", None),
            ):
                res = client.post(endpoint, json=payload) if payload is not None else client.post(endpoint)
                self.assertEqual(res.status_code, 403, msg=f"{endpoint} returned {res.status_code}: {res.text}")
                self.assertEqual(res.json(), {"detail": "Read-only mode enabled"})

            index_res = client.get("/", headers={"Origin": "https://evil.example"})
            self.assertEqual(index_res.status_code, 200)
            self.assertIn("관람 전용 (Read-Only)", index_res.text)
            self.assertNotIn("access-control-allow-origin", index_res.headers)

            health_res = client.get("/health")
            self.assertEqual(health_res.status_code, 200)
            self.assertEqual(health_res.json()["default_ws_url"], "")

            state_res = client.get("/api/state")
            self.assertEqual(state_res.status_code, 200)
            state = state_res.json()
            self.assertIs(state["readonly"], True)
            self.assertEqual(state["ws_url"], "")
            self.assertNotIn("/home/user/secret/path", state["error"])
            self.assertEqual(state["error"], "스트림 연결 또는 전사 중 오류가 발생했습니다.")

            dl_res = client.get("/api/download")
            self.assertEqual(dl_res.status_code, 200)
            self.assertRegex(dl_res.text, r"^\[\d{2}:\d{2}:\d{2}\] ")

    def test_cli_flags_and_autostart_url(self) -> None:
        args = yt_web.parse_args(["--readonly", "--autostart-url", "https://www.youtube.com/@ytnnews24/live"])
        self.assertTrue(args.readonly)
        self.assertEqual(args.autostart_url, "https://www.youtube.com/@ytnnews24/live")

        with self.assertRaises(ValueError):
            yt_web.create_yt_web_app(autostart_url="file:///tmp/test.wav")

        started_urls: list[str] = []

        async def fake_run_stream(self_mgr, session, gen):
            started_urls.append(session.source or "")
            await session.stop_event.wait()

        with patch.object(yt_web.StreamManager, "_run_stream", new=fake_run_stream):
            app = yt_web.create_yt_web_app(
                readonly=True,
                autostart_url="https://www.youtube.com/@ytnnews24/live",
            )
            with TestClient(app) as client:
                self.assertEqual(started_urls, ["https://www.youtube.com/@ytnnews24/live"])
                state = client.get("/api/state").json()
                self.assertIs(state["readonly"], True)
                self.assertEqual(state["url"], "https://www.youtube.com/@ytnnews24/live")
                self.assertEqual(state["ws_url"], "")

    def test_web_yt_js_syntax_with_node(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node executable not available")
        js_path = PROJECT_ROOT / "web_yt" / "app.js"
        proc = subprocess.run(
            [node_bin, "--check", str(js_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=f"app.js syntax check failed: {proc.stderr}")

    def test_web_yt_autostart_logic_with_node(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node executable not available")
        js_path = PROJECT_ROOT / "web_yt" / "app.js"
        harness = r"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

const appCode = fs.readFileSync(process.argv[1], "utf8");

function runScenario({ search = "", urlValue = "https://www.youtube.com/@ytnnews24/live", snapshots = [] }) {
  const startCalls = [];
  const elements = {};
  function makeEl(id, extra = {}) {
    return Object.assign({
      id,
      value: "",
      textContent: "",
      className: "",
      hidden: false,
      disabled: false,
      dataset: {},
      scrollTop: 0,
      scrollHeight: 0,
      clientHeight: 100,
      classList: { add() {}, remove() {}, toggle() {} },
      setAttribute() {},
      addEventListener() {},
      focus() {},
      querySelectorAll() { return []; },
      appendChild() {},
    }, extra);
  }
  const ids = [
    "statusBadge", "statusText", "streamTypeBadge", "readonlyBadge", "elapsedTimer", "lineCount",
    "wsConnText", "copyBtn", "clearBtn", "streamForm", "urlInput", "ytnPresetBtn",
    "toggleStreamBtn", "advancedToggleBtn", "advancedPanel", "wsUrlInput",
    "pacingSelect", "languageInput", "cookiesInput", "keywordInput",
    "keywordMatchCount", "errorBanner", "errorText", "errorCloseBtn",
    "transcriptFeed", "emptyState", "emptyDesc", "linesList", "jumpLatestBtn", "livePulse", "partialText"
  ];
  for (const id of ids) elements[id] = makeEl(id);
  elements.urlInput.value = urlValue;
  elements.pacingSelect.value = "auto";

  const wsListeners = {};
  function FakeWebSocket() {
    this.readyState = 1;
  }
  FakeWebSocket.OPEN = 1;
  FakeWebSocket.CONNECTING = 0;
  FakeWebSocket.prototype.addEventListener = function (ev, fn) {
    wsListeners[ev] = wsListeners[ev] || [];
    wsListeners[ev].push(fn);
  };
  FakeWebSocket.prototype.close = function () {};

  let snapIdx = 0;
  const ctx = {
    URLSearchParams,
    console,
    document: {
      getElementById(id) { return elements[id] || makeEl(id); },
      createDocumentFragment() { return { appendChild() {} }; },
      createTextNode(t) { return { textContent: t }; },
      createElement(tag) { return makeEl(tag); },
    },
    window: {
      location: { protocol: "http:", host: "127.0.0.1:8002", search },
      localStorage: { getItem() { return null; }, setItem() {} },
      setInterval() { return 1; },
      setTimeout() { return 1; },
    },
    WebSocket: FakeWebSocket,
    navigator: { clipboard: { writeText: async () => {} } },
    fetch: async (url, opts) => {
      if (url === "/api/state") {
        const snap = snapshots[Math.min(snapIdx, snapshots.length - 1)];
        snapIdx += 1;
        return { ok: true, json: async () => snap };
      }
      if (url === "/api/start") {
        startCalls.push(JSON.parse(opts.body));
        return {
          ok: true,
          json: async () => ({ status: "connecting", url: urlValue, ws_url: "ws://127.0.0.1:8001/asr", lines: [], partial: "", demo: false }),
        };
      }
      return { ok: true, json: async () => ({}) };
    },
  };
  ctx.globalThis = ctx;

  vm.runInNewContext(appCode, ctx);
  return {
    startCalls,
    elements,
    triggerWsSnapshot: (snap) => {
      for (const fn of wsListeners.message || []) {
        fn({ data: JSON.stringify(Object.assign({ type: "snapshot" }, snap)) });
      }
    },
  };
}

(async () => {
  // 1. Idle + non-demo + default URL -> starts exactly once even after later idle snapshot
  const s1 = runScenario({
    snapshots: [{ status: "idle", demo: false, lines: [], partial: "" }],
  });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s1.startCalls.length, 1);
  assert.strictEqual(s1.startCalls[0].url, "https://www.youtube.com/@ytnnews24/live");
  s1.triggerWsSnapshot({ status: "idle", demo: false, lines: [], partial: "" });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s1.startCalls.length, 1);

  // 2. autostart=0 and autostart=false disable auto-start
  const s2 = runScenario({ search: "?autostart=0", snapshots: [{ status: "idle", demo: false, lines: [], partial: "" }] });
  const s3 = runScenario({ search: "?foo=1&autostart=false", snapshots: [{ status: "idle", demo: false, lines: [], partial: "" }] });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s2.startCalls.length, 0);
  assert.strictEqual(s3.startCalls.length, 0);

  // 3. demo=true disables auto-start
  const s4 = runScenario({ snapshots: [{ status: "idle", demo: true, lines: [], partial: "" }] });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s4.startCalls.length, 0);

  // 4. error or streaming status on first snapshot does not auto-start, nor after later idle
  const s5 = runScenario({ snapshots: [{ status: "error", demo: false, error: "boom", lines: [], partial: "" }] });
  await new Promise((r) => setTimeout(r, 20));
  s5.triggerWsSnapshot({ status: "idle", demo: false, lines: [], partial: "" });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s5.startCalls.length, 0);

  // 5. Empty URL does not auto-start
  const s6 = runScenario({ urlValue: "   ", snapshots: [{ status: "idle", demo: false, lines: [], partial: "" }] });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s6.startCalls.length, 0);

  // 6. readonly=true disables auto-start and hides control UI while keeping readonlyBadge visible
  const s7 = runScenario({ snapshots: [{ status: "idle", demo: false, readonly: true, lines: [], partial: "" }] });
  await new Promise((r) => setTimeout(r, 20));
  assert.strictEqual(s7.startCalls.length, 0);
  assert.strictEqual(s7.elements.readonlyBadge.hidden, false);
  assert.strictEqual(s7.elements.streamForm.hidden, true);
  assert.strictEqual(s7.elements.clearBtn.hidden, true);
  assert.strictEqual(s7.elements.advancedPanel.hidden, true);
})();
"""
        proc = subprocess.run(
            [node_bin, "-e", harness, str(js_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=f"autostart logic test failed:\nstdout={proc.stdout}\nstderr={proc.stderr}")


class YtWebEndToEndTests(unittest.IsolatedAsyncioTestCase):
    """End-to-end tests with a local uvicorn yt_web server and mock WLK WebSocket server."""

    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp_dir.name)
        self.sample_wav = self.tmp_path / "sample.wav"
        _make_test_wav(self.sample_wav, duration=0.5)

    async def asyncTearDown(self) -> None:
        self.tmp_dir.cleanup()

    @contextlib.asynccontextmanager
    async def _run_yt_web_server(self, **app_kwargs):
        app = yt_web.create_yt_web_app(**app_kwargs)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        sock.listen(128)
        port = sock.getsockname()[1]

        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", lifespan="on")
        server = uvicorn.Server(config)
        serve_task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as client:
                for _ in range(50):
                    try:
                        res = await client.get("/health")
                        if res.status_code == 200:
                            break
                    except httpx.HTTPError:
                        pass
                    await asyncio.sleep(0.05)
                yield port, client
        finally:
            server.should_exit = True
            await serve_task
            sock.close()

    async def test_audio_file_e2e_stream_events_and_download(self) -> None:
        received_audio_bytes = 0
        got_eof = False

        async def mock_wlk_handler(websocket: websockets.ServerConnection) -> None:
            nonlocal received_audio_bytes, got_eof
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                    }
                )
            )
            sent_first = False
            async for message in websocket:
                if isinstance(message, bytes):
                    if message == b"":
                        got_eof = True
                        await websocket.send(
                            json.dumps(
                                {
                                    "type": "diff",
                                    "seq": 2,
                                    "status": "active_transcription",
                                    "n_lines": 1,
                                    "new_lines": [
                                        {
                                            "speaker": 1,
                                            "text": "한국어 테스트 문장입니다. 마무리 문장",
                                            "start": "0:00:00",
                                            "end": "0:00:01",
                                        }
                                    ],
                                    "buffer_transcription": "",
                                }
                            )
                        )
                        await websocket.send(json.dumps({"type": "ready_to_stop"}))
                        await websocket.close(code=1000)
                        break

                    received_audio_bytes += len(message)
                    if not sent_first:
                        sent_first = True
                        await websocket.send(
                            json.dumps(
                                {
                                    "type": "snapshot",
                                    "seq": 1,
                                    "status": "active_transcription",
                                    "lines": [
                                        {
                                            "speaker": 1,
                                            "text": "한국어 테스트 문장입니다.",
                                            "start": "0:00:00",
                                            "end": "0:00:01",
                                        }
                                    ],
                                    "buffer_transcription": "실시간",
                                }
                            )
                        )

        async with websockets.serve(mock_wlk_handler, "127.0.0.1", 0) as wlk_server:
            wlk_port = wlk_server.sockets[0].getsockname()[1]
            async with self._run_yt_web_server() as (web_port, client):
                events: list[dict] = []
                async with websockets.connect(f"ws://127.0.0.1:{web_port}/ws/events") as events_ws:
                    snapshot = json.loads(await events_ws.recv())
                    self.assertEqual(snapshot["type"], "snapshot")
                    self.assertEqual(snapshot["status"], "idle")
                    self.assertIs(snapshot["demo"], False)

                    start_res = await client.post(
                        "/api/start",
                        json={
                            "audio_file": str(self.sample_wav),
                            "ws_url": f"ws://127.0.0.1:{wlk_port}/asr",
                            "pacing": "off",
                        },
                    )
                    self.assertEqual(start_res.status_code, 200)

                    seen_streaming = False
                    seen_line_texts: list[str] = []
                    seen_partials: list[str] = []
                    seen_back_to_idle = False

                    deadline = asyncio.get_running_loop().time() + 8.0
                    while asyncio.get_running_loop().time() < deadline:
                        raw = await asyncio.wait_for(events_ws.recv(), timeout=5.0)
                        evt = json.loads(raw)
                        events.append(evt)
                        if evt.get("type") == "status":
                            if evt.get("status") == "streaming":
                                seen_streaming = True
                            elif seen_streaming and evt.get("status") == "idle":
                                seen_back_to_idle = True
                                break
                        elif evt.get("type") == "line":
                            seen_line_texts.append(evt["line"]["text"])
                        elif evt.get("type") == "partial":
                            seen_partials.append(evt["text"])

                    self.assertTrue(seen_streaming, msg=f"events={events}")
                    self.assertTrue(seen_back_to_idle, msg=f"events={events}")
                    self.assertIn("한국어 테스트 문장입니다.", seen_line_texts)
                    self.assertIn("마무리 문장", seen_line_texts)
                    self.assertIn("실시간", seen_partials)
                    self.assertTrue(got_eof)
                    self.assertGreater(received_audio_bytes, 0)

                    dl_res = await client.get("/api/download")
                    self.assertEqual(dl_res.status_code, 200)
                    self.assertTrue(
                        re.search(r"^\[\d{2}:\d{2}:\d{2}\] 한국어 테스트 문장입니다\.$", dl_res.text, re.MULTILINE),
                        msg=f"download={dl_res.text!r}",
                    )
                    self.assertIn("마무리 문장", dl_res.text)

    async def test_manual_stop_flushes_and_stops_cleanly(self) -> None:
        long_wav = self.tmp_path / "long.wav"
        _make_test_wav(long_wav, duration=5.0)
        got_chunk = asyncio.Event()
        got_eof = asyncio.Event()

        async def mock_wlk_handler(websocket: websockets.ServerConnection) -> None:
            await websocket.send(json.dumps({"type": "config", "useAudioWorklet": True, "mode": "diff"}))
            async for message in websocket:
                if isinstance(message, bytes):
                    if message == b"":
                        got_eof.set()
                        await websocket.send(
                            json.dumps(
                                {
                                    "type": "snapshot",
                                    "seq": 1,
                                    "status": "active_transcription",
                                    "lines": [{"speaker": 1, "text": "중단 시 확정", "start": "0:00:00", "end": "0:00:01"}],
                                    "buffer_transcription": "",
                                }
                            )
                        )
                        await websocket.send(json.dumps({"type": "ready_to_stop"}))
                        await websocket.close(code=1000)
                        break
                    got_chunk.set()

        async with websockets.serve(mock_wlk_handler, "127.0.0.1", 0) as wlk_server:
            wlk_port = wlk_server.sockets[0].getsockname()[1]
            async with self._run_yt_web_server() as (_web_port, client):
                res = await client.post(
                    "/api/start",
                    json={
                        "audio_file": str(long_wav),
                        "ws_url": f"ws://127.0.0.1:{wlk_port}/asr",
                        "pacing": "on",
                    },
                )
                self.assertEqual(res.status_code, 200)
                await asyncio.wait_for(got_chunk.wait(), timeout=5.0)

                stop_res = await client.post("/api/stop")
                self.assertEqual(stop_res.status_code, 200)
                self.assertTrue(got_eof.is_set())
                state = stop_res.json()
                self.assertEqual(state["status"], "idle")
                self.assertEqual([line["text"] for line in state["lines"]], ["중단 시 확정"])

    async def test_readonly_websocket_snapshot_and_403_over_http(self) -> None:
        async with self._run_yt_web_server(
            default_ws_url="ws://127.0.0.1:8001/asr",
            demo=True,
            readonly=True,
        ) as (web_port, client):
            async with websockets.connect(f"ws://127.0.0.1:{web_port}/ws/events") as events_ws:
                snapshot = json.loads(await events_ws.recv())
                self.assertEqual(snapshot["type"], "snapshot")
                self.assertIs(snapshot["readonly"], True)
                self.assertIs(snapshot["demo"], True)
                self.assertEqual(snapshot["ws_url"], "")
                self.assertGreaterEqual(len(snapshot["lines"]), 3)

            for endpoint in ("/api/start", "/api/stop", "/api/clear"):
                res = await client.post(endpoint, json={})
                self.assertEqual(res.status_code, 403)
            dl_res = await client.get("/api/download")
            self.assertEqual(dl_res.status_code, 200)


if __name__ == "__main__":
    unittest.main()

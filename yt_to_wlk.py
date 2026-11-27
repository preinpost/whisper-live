#!/usr/bin/env python3
"""Stream YouTube live/VOD audio or local audio files to WhisperLiveKit (/asr)."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
from datetime import datetime
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sys
from typing import Any, Callable, Optional, Sequence, TextIO
import unicodedata
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException

DEFAULT_WS_URL = "ws://127.0.0.1:8001/asr"
PCM_SAMPLE_RATE = 16000
PCM_BYTES_PER_SAMPLE = 2
WEBM_READ_SIZE = 4096
TIMESTAMP_MODES = ("wall", "stream", "none")


@dataclass(frozen=True)
class TranscriptLine:
    """Normalized representation of a WhisperLiveKit transcript line."""

    start: str
    end: str
    text: str
    speaker: int = 1
    wall_time: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TranscriptLine":
        speaker_raw = data.get("speaker", 1)
        try:
            speaker = int(speaker_raw) if speaker_raw is not None else 1
        except (TypeError, ValueError):
            speaker = 1
        text = str(data.get("text") or "").strip()
        start = str(data.get("start") or "").strip()
        end = str(data.get("end") or "").strip()
        return cls(start=start, end=end, text=text, speaker=speaker)

    def is_skippable(self) -> bool:
        """Return True for silence markers (speaker == -2) or empty text."""
        return self.speaker == -2 or not self.text

    def format_console(
        self,
        timestamp_mode: str = "wall",
        now_fn: Callable[[], datetime] = datetime.now,
    ) -> str:
        """Format line for terminal output."""
        return format_line(
            self,
            timestamp_mode=timestamp_mode,
            for_file=False,
            now_fn=now_fn,
        )

    def format_file(
        self,
        timestamp_mode: str = "wall",
        now_fn: Callable[[], datetime] = datetime.now,
    ) -> str:
        """Format line for `--out` transcript file."""
        return format_line(
            self,
            timestamp_mode=timestamp_mode,
            for_file=True,
            now_fn=now_fn,
        )


def format_line(
    line: TranscriptLine,
    timestamp_mode: str = "wall",
    *,
    for_file: bool = False,
    now_fn: Callable[[], datetime] = datetime.now,
) -> str:
    """Format a confirmed transcript line according to `timestamp_mode`."""
    if timestamp_mode not in TIMESTAMP_MODES:
        raise ValueError(f"Unsupported timestamp_mode: {timestamp_mode!r}")

    body = f"[S{line.speaker}] {line.text}" if line.speaker > 1 else line.text
    if timestamp_mode == "none":
        return body

    if timestamp_mode == "wall":
        ts = line.wall_time or now_fn().strftime("%H:%M:%S")
        return f"[{ts}] {body}"

    if for_file:
        if line.start and line.end:
            prefix = f"[{line.start} -> {line.end}]"
        elif line.start:
            prefix = f"[{line.start}]"
        else:
            prefix = "[?]"
    else:
        prefix = f"[{line.start}]" if line.start else "[?]"
    return f"{prefix} {body}"


SENTENCE_END_RE = re.compile(r"[.!?。？！]+(?:\s+|$)")


def char_display_width(ch: str) -> int:
    """Return terminal column width for a single character."""
    if unicodedata.combining(ch):
        return 0
    if unicodedata.east_asian_width(ch) in ("W", "F"):
        return 2
    return 1


def display_width(s: str) -> int:
    """Return total terminal display column width of `s`."""
    return sum(char_display_width(ch) for ch in s)


def truncate_tail_to_width(text: str, max_cols: int) -> str:
    """Truncate `text` from the front with `…` so total display width <= `max_cols`."""
    if max_cols <= 0 or not text:
        return ""
    if display_width(text) <= max_cols:
        return text
    ellipsis = "…"
    ellipsis_w = display_width(ellipsis)
    if max_cols <= ellipsis_w:
        return ellipsis if max_cols == ellipsis_w else ""
    budget = max_cols - ellipsis_w
    kept: list[str] = []
    used = 0
    for ch in reversed(text):
        w = char_display_width(ch)
        if used + w > budget:
            if w == 0:
                continue
            break
        kept.append(ch)
        used += w
    kept.reverse()
    while kept and unicodedata.combining(kept[0]):
        kept.pop(0)
    return ellipsis + "".join(kept)


def _has_lexical_content(text: str) -> bool:
    """Return True if `text` contains at least one non-punctuation, non-space character."""
    return any(ch not in ".!?。？！ \t\r\n" for ch in text)


def _split_completed_sentences(tail: str) -> tuple[list[str], int]:
    """Split `tail` at sentence boundaries, returning (sentences, consumed_len)."""
    sentences: list[str] = []
    pos = 0
    last_end = 0
    for match in SENTENCE_END_RE.finditer(tail):
        end = match.end()
        segment = tail[pos:end].strip()
        if segment and _has_lexical_content(segment):
            sentences.append(segment)
            last_end = end
            pos = end
        elif segment:
            last_end = end
            pos = end
    return sentences, last_end


@dataclass
class TranscriptState:
    """Tracks WhisperLiveKit snapshot/diff/full state with incremental sentence commits."""

    lines: list[dict[str, Any]] = field(default_factory=list)
    buffer_transcription: str = ""
    live_preview: str = ""
    status: str = ""
    timestamp_mode: str = "wall"
    now_fn: Callable[[], datetime] = datetime.now
    _base_offset: int = 0
    _next_line_id: int = 0
    _line_ids: list[int] = field(default_factory=list)
    _committed_len: dict[int, int] = field(default_factory=dict)
    _committed_text: dict[int, str] = field(default_factory=dict)
    _committed_sentences: dict[int, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.timestamp_mode not in TIMESTAMP_MODES:
            raise ValueError(f"Unsupported timestamp_mode: {self.timestamp_mode!r}")

    def _lines_same_identity(
        self,
        old_id: int,
        old_line: TranscriptLine,
        new_line: TranscriptLine,
    ) -> bool:
        """Return True when `new_line` is an in-place update of `old_line`."""
        if old_line.speaker != new_line.speaker:
            return False
        if old_line.speaker == -2:
            return old_line.start == new_line.start
        if old_line.start and new_line.start:
            return old_line.start == new_line.start
        if old_line.start != new_line.start:
            return False

        # Fallback when `start` is empty: verify text prefix continuity.
        old_text = old_line.text
        new_text = new_line.text
        if not old_text or not new_text:
            return old_text == new_text
        if new_text.startswith(old_text) or old_text.startswith(new_text):
            return True
        old_compact = "".join(old_text.split())
        new_compact = "".join(new_text.split())
        if new_compact.startswith(old_compact) or old_compact.startswith(new_compact):
            return True
        committed_text = self._committed_text.get(old_id, "")
        if committed_text:
            if new_text.startswith(committed_text):
                return True
            committed_compact = "".join(committed_text.split())
            if committed_compact and new_compact.startswith(committed_compact):
                return True
        return False

    def _reconcile_lines(
        self,
        next_lines: list[dict[str, Any]],
        known_drop: int,
        known_keep: int,
        out_file: Optional[TextIO],
        emitted_now: list[TranscriptLine],
    ) -> list[TranscriptLine]:
        """Match `next_lines` to previous lines by identity, flushing only truly pruned ones."""
        old_parsed = [TranscriptLine.from_dict(raw) for raw in self.lines]
        next_parsed = [TranscriptLine.from_dict(raw) for raw in next_lines]

        old_to_new: dict[int, int] = {}
        new_to_old: dict[int, int] = {}

        for new_idx in range(known_keep):
            old_idx = known_drop + new_idx
            if 0 <= old_idx < len(old_parsed):
                old_to_new[old_idx] = new_idx
                new_to_old[new_idx] = old_idx

        search_start = known_drop + known_keep if known_keep > 0 else 0
        for new_idx in range(known_keep, len(next_parsed)):
            for old_idx in range(search_start, len(old_parsed)):
                if old_idx in old_to_new:
                    continue
                if self._lines_same_identity(
                    self._line_ids[old_idx],
                    old_parsed[old_idx],
                    next_parsed[new_idx],
                ):
                    old_to_new[old_idx] = new_idx
                    new_to_old[new_idx] = old_idx
                    search_start = old_idx + 1
                    break

        for old_idx, old_line in enumerate(old_parsed):
            if old_idx in old_to_new:
                continue
            old_id = self._line_ids[old_idx]
            self._flush_line(old_id, old_line, out_file=out_file, emitted_now=emitted_now)
            self._committed_len.pop(old_id, None)
            self._committed_text.pop(old_id, None)
            self._committed_sentences.pop(old_id, None)

        next_ids: list[int] = []
        for new_idx in range(len(next_lines)):
            if new_idx in new_to_old:
                next_ids.append(self._line_ids[new_to_old[new_idx]])
            else:
                next_ids.append(self._next_line_id)
                self._next_line_id += 1

        self.lines = next_lines
        self._line_ids = next_ids
        self._base_offset = self._line_ids[0] if self._line_ids else self._next_line_id
        return next_parsed

    def _safe_tail_offset(self, global_idx: int, text: str) -> int:
        committed_len = self._committed_len.get(global_idx, 0)
        if committed_len <= 0:
            return 0
        committed_text = self._committed_text.get(global_idx, "")
        if committed_text and text.startswith(committed_text):
            return committed_len
        if len(text) <= committed_len:
            return len(text)

        committed_sentences = self._committed_sentences.get(global_idx, 0)
        if committed_sentences > 0:
            lcp = 0
            for a, b in zip(committed_text, text):
                if a != b:
                    break
                lcp += 1
            count = 0
            for match in SENTENCE_END_RE.finditer(text):
                count += 1
                if count == committed_sentences:
                    end = match.end()
                    if lcp <= end <= committed_len + 8:
                        self._committed_len[global_idx] = end
                        self._committed_text[global_idx] = text[:end]
                        return end
                    break

        return min(len(text), committed_len)

    def _commit_prefix(
        self,
        global_idx: int,
        line: TranscriptLine,
        new_committed_len: int,
        segments: Sequence[str],
        out_file: Optional[TextIO],
        emitted_now: list[TranscriptLine],
        sentence_count_delta: int = 0,
    ) -> None:
        self._committed_len[global_idx] = new_committed_len
        self._committed_text[global_idx] = line.text[:new_committed_len]
        if sentence_count_delta:
            self._committed_sentences[global_idx] = (
                self._committed_sentences.get(global_idx, 0) + sentence_count_delta
            )
        for seg in segments:
            wall_time = (
                self.now_fn().strftime("%H:%M:%S")
                if self.timestamp_mode == "wall"
                else ""
            )
            out_line = TranscriptLine(
                start=line.start,
                end=line.end,
                text=seg,
                speaker=line.speaker,
                wall_time=wall_time,
            )
            emitted_now.append(out_line)
            if out_file is not None:
                formatted = format_line(
                    out_line,
                    timestamp_mode=self.timestamp_mode,
                    for_file=True,
                    now_fn=self.now_fn,
                )
                out_file.write(f"{formatted}\n")
                out_file.flush()

    def _flush_line(
        self,
        global_idx: int,
        line: TranscriptLine,
        out_file: Optional[TextIO],
        emitted_now: list[TranscriptLine],
    ) -> None:
        if line.is_skippable():
            return
        offset = self._safe_tail_offset(global_idx, line.text)
        tail = line.text[offset:]
        if not tail.strip():
            return

        sentences, consumed = _split_completed_sentences(tail)
        if sentences or consumed > 0:
            self._commit_prefix(
                global_idx=global_idx,
                line=line,
                new_committed_len=offset + consumed,
                segments=sentences,
                out_file=out_file,
                emitted_now=emitted_now,
                sentence_count_delta=len(sentences),
            )
            offset += consumed
            tail = line.text[offset:]

        rem = tail.strip()
        if rem and _has_lexical_content(rem):
            self._commit_prefix(
                global_idx=global_idx,
                line=line,
                new_committed_len=len(line.text),
                segments=[rem],
                out_file=out_file,
                emitted_now=emitted_now,
            )
        elif rem:
            self._committed_len[global_idx] = len(line.text)
            self._committed_text[global_idx] = line.text

    def apply(
        self,
        message: dict[str, Any],
        out_file: Optional[TextIO] = None,
    ) -> list[TranscriptLine]:
        """Apply a server message and return newly confirmed sentence lines.

        Supports `snapshot`, `diff` (with `lines_pruned`, `new_lines`, `n_lines`),
        and `full` payloads. Silence (`speaker == -2`) and empty lines are skipped.
        Unfinished active-line tails are exposed via `self.live_preview` until a
        sentence boundary, a subsequent line/silence marker, or `flush()`.
        """
        emitted_now: list[TranscriptLine] = []

        msg_type = message.get("type")
        if msg_type == "diff":
            pruned = int(message.get("lines_pruned") or 0)
            drop = min(max(0, pruned), len(self.lines))
            after_prune = self.lines[drop:]
            new_lines = [dict(item) for item in (message.get("new_lines") or [])]
            n_lines = message.get("n_lines")
            if n_lines is not None:
                # WhisperLiveKit DiffTracker includes updated trailing lines in new_lines.
                keep = min(len(after_prune), max(0, int(n_lines) - len(new_lines)))
                next_lines = after_prune[:keep] + new_lines
            else:
                keep = len(after_prune)
                next_lines = after_prune + new_lines
            parsed = self._reconcile_lines(
                next_lines,
                known_drop=drop,
                known_keep=keep,
                out_file=out_file,
                emitted_now=emitted_now,
            )
        elif msg_type == "snapshot":
            next_lines = [dict(item) for item in (message.get("lines") or [])]
            self.lines = next_lines
            self._base_offset = 0
            self._line_ids = list(range(len(next_lines)))
            self._next_line_id = len(next_lines)
            self._committed_len.clear()
            self._committed_text.clear()
            self._committed_sentences.clear()
            parsed = [TranscriptLine.from_dict(raw_line) for raw_line in self.lines]
        elif "lines" in message:
            next_lines = [dict(item) for item in (message.get("lines") or [])]
            parsed = self._reconcile_lines(
                next_lines,
                known_drop=0,
                known_keep=0,
                out_file=out_file,
                emitted_now=emitted_now,
            )
        else:
            parsed = [TranscriptLine.from_dict(raw_line) for raw_line in self.lines]

        if "buffer_transcription" in message:
            self.buffer_transcription = str(message.get("buffer_transcription") or "").strip()
        if "status" in message:
            self.status = str(message.get("status") or "")

        has_later_boundary = [False] * len(parsed)
        seen_later = False
        for idx in range(len(parsed) - 1, -1, -1):
            has_later_boundary[idx] = seen_later
            if parsed[idx].speaker == -2 or not parsed[idx].is_skippable():
                seen_later = True

        for idx, line in enumerate(parsed):
            if line.is_skippable():
                continue
            line_id = self._line_ids[idx]
            if has_later_boundary[idx]:
                self._flush_line(line_id, line, out_file=out_file, emitted_now=emitted_now)
            else:
                offset = self._safe_tail_offset(line_id, line.text)
                tail = line.text[offset:]
                if not tail.strip():
                    continue
                sentences, consumed = _split_completed_sentences(tail)
                if sentences or consumed > 0:
                    self._commit_prefix(
                        global_idx=line_id,
                        line=line,
                        new_committed_len=offset + consumed,
                        segments=sentences,
                        out_file=out_file,
                        emitted_now=emitted_now,
                        sentence_count_delta=len(sentences),
                    )

        active_tail = ""
        for idx in range(len(parsed) - 1, -1, -1):
            if not parsed[idx].is_skippable():
                if not has_later_boundary[idx]:
                    line_id = self._line_ids[idx]
                    offset = self._safe_tail_offset(line_id, parsed[idx].text)
                    active_tail = parsed[idx].text[offset:].strip()
                break

        preview_parts = [part for part in (active_tail, self.buffer_transcription) if part]
        self.live_preview = " ".join(preview_parts)

        return emitted_now

    def flush(self, out_file: Optional[TextIO] = None) -> list[TranscriptLine]:
        """Flush any uncommitted trailing text from remaining lines at session end."""
        emitted_now: list[TranscriptLine] = []
        for idx, raw_line in enumerate(self.lines):
            line = TranscriptLine.from_dict(raw_line)
            line_id = self._line_ids[idx] if idx < len(self._line_ids) else self._base_offset + idx
            self._flush_line(
                line_id,
                line,
                out_file=out_file,
                emitted_now=emitted_now,
            )
        self.live_preview = ""
        return emitted_now


class TerminalRenderer:
    """Renders confirmed lines and single-line TTY partial buffer updates."""

    def __init__(
        self,
        stream: Optional[TextIO] = None,
        is_tty: Optional[bool] = None,
        timestamp_mode: str = "wall",
        now_fn: Callable[[], datetime] = datetime.now,
    ) -> None:
        if timestamp_mode not in TIMESTAMP_MODES:
            raise ValueError(f"Unsupported timestamp_mode: {timestamp_mode!r}")
        self.stream = stream if stream is not None else sys.stdout
        self.is_tty = bool(self.stream.isatty()) if is_tty is None else is_tty
        self.timestamp_mode = timestamp_mode
        self.now_fn = now_fn
        self._has_partial = False

    def _clear_partial(self) -> None:
        if self.is_tty and self._has_partial:
            self.stream.write("\r\033[K")
            self._has_partial = False

    def write_lines(self, lines: Sequence[TranscriptLine], buffer_text: str = "") -> None:
        if not lines and not self.is_tty:
            return
        if lines:
            self._clear_partial()
            for line in lines:
                formatted = format_line(
                    line,
                    timestamp_mode=self.timestamp_mode,
                    for_file=False,
                    now_fn=self.now_fn,
                )
                self.stream.write(f"{formatted}\n")
            self.stream.flush()
        self.update_partial(buffer_text)

    def update_partial(self, buffer_text: str) -> None:
        if not self.is_tty:
            return
        text = " ".join(buffer_text.split())
        if not text:
            if self._has_partial:
                self._clear_partial()
                self.stream.flush()
            return
        cols = shutil.get_terminal_size((80, 24)).columns
        line_budget = max(1, cols - 1)
        prefix = "~ "
        prefix_w = display_width(prefix)
        if line_budget <= prefix_w:
            rendered = prefix[:line_budget]
        else:
            body = truncate_tail_to_width(text, line_budget - prefix_w)
            rendered = f"{prefix}{body}"
        self.stream.write(f"\r\033[K{rendered}")
        self.stream.flush()
        self._has_partial = True

    def finish(self) -> None:
        if self.is_tty and self._has_partial:
            self._clear_partial()
            self.stream.flush()


def build_ws_url(
    base_url: str,
    mode: str = "diff",
    language: Optional[str] = None,
    context: Optional[str] = None,
) -> str:
    """Build `/asr` WebSocket URL while preserving existing query parameters."""
    parts = urlsplit(base_url)
    params = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != "mode"]
    params.append(("mode", mode))

    if language:
        params = [(k, v) for k, v in params if k != "language"]
        params.append(("language", language))

    if context is not None:
        params = [(k, v) for k, v in params if k != "context"]
        params.append(("context", context))

    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), parts.fragment))


def resolve_binary(name: str) -> str:
    """Locate a binary in the local `.venv` first, then PATH / Homebrew fallback."""
    venv_candidate = Path(__file__).resolve().parent / ".venv" / "bin" / name
    if venv_candidate.is_file() and os.access(venv_candidate, os.X_OK):
        return str(venv_candidate)
    found = shutil.which(name)
    if found:
        return found
    homebrew_candidate = Path("/opt/homebrew/bin") / name
    if homebrew_candidate.is_file() and os.access(homebrew_candidate, os.X_OK):
        return str(homebrew_candidate)
    raise FileNotFoundError(f"Required executable '{name}' not found in .venv or PATH.")


def compute_pcm_chunk_bytes(chunk_ms: int) -> int:
    """Compute s16le 16kHz mono chunk byte size aligned to 2-byte samples."""
    raw = int(round(PCM_SAMPLE_RATE * PCM_BYTES_PER_SAMPLE * (chunk_ms / 1000.0)))
    return max(PCM_BYTES_PER_SAMPLE, raw - (raw % PCM_BYTES_PER_SAMPLE))


def build_ffmpeg_command(
    ffmpeg_bin: str,
    input_source: str,
    use_audio_worklet: bool,
    pacing: bool,
) -> list[str]:
    """Construct the ffmpeg transcoding command for PCM or WebM/Opus."""
    cmd = [
        ffmpeg_bin,
        "-hide_banner",
        "-loglevel",
        "error",
    ]
    if input_source == "pipe:0":
        # Bound pipe probing for fast stream startup without -fflags nobuffer
        # (which discards probed packets and drops initial/short audio).
        cmd.extend(
            [
                "-flags",
                "low_delay",
                "-probesize",
                "524288",
                "-analyzeduration",
                "500000",
            ]
        )
    if pacing:
        cmd.append("-re")
    cmd.extend(["-i", input_source, "-vn"])
    if use_audio_worklet:
        cmd.extend(["-f", "s16le", "-acodec", "pcm_s16le", "-ar", "16000", "-ac", "1", "pipe:1"])
    else:
        cmd.extend(["-f", "webm", "-c:a", "libopus", "-ar", "48000", "-ac", "1", "pipe:1"])
    return cmd


async def detect_is_live(
    yt_dlp_bin: str,
    url: str,
    cookies_from_browser: Optional[str] = None,
    timeout_sec: float = 15.0,
) -> Optional[bool]:
    """Return True if YouTube URL is live, False if VOD, or None on detection failure."""
    cmd = [yt_dlp_bin, "--no-playlist", "--print", "%(is_live)s"]
    if cookies_from_browser:
        cmd.extend(["--cookies-from-browser", cookies_from_browser])
    cmd.append(url)

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout_bytes, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return None

    if proc.returncode != 0:
        return None
    val = stdout_bytes.decode("utf-8", errors="replace").strip().splitlines()
    if not val:
        return None
    token = val[-1].strip().lower()
    if token == "true":
        return True
    if token == "false":
        return False
    return None


def build_yt_dlp_command(
    yt_dlp_bin: str,
    source: str,
    cookies_from_browser: Optional[str] = None,
) -> list[str]:
    """Construct the yt-dlp command for streaming bestaudio to stdout."""
    cmd = [yt_dlp_bin, "--no-playlist", "-f", "bestaudio/best", "-o", "-"]
    if cookies_from_browser:
        cmd.extend(["--cookies-from-browser", cookies_from_browser])
    cmd.append(source)
    return cmd


async def resolve_pacing_info(
    pacing_mode: str,
    source: Optional[str],
    audio_file: Optional[str],
    yt_dlp_bin: Optional[str],
    cookies_from_browser: Optional[str],
    log_verbose: Callable[[str], None],
) -> tuple[bool, Optional[bool]]:
    """Resolve whether ffmpeg should apply `-re` 1x pacing and return `(pacing, is_live)`."""
    if pacing_mode == "on":
        return True, (False if audio_file is not None else None)
    if pacing_mode == "off":
        return False, (False if audio_file is not None else None)
    if audio_file is not None:
        log_verbose("Pacing auto: local file detected -> enabling -re pacing.")
        return True, False
    assert source is not None and yt_dlp_bin is not None
    is_live = await detect_is_live(yt_dlp_bin, source, cookies_from_browser=cookies_from_browser)
    if is_live is True:
        log_verbose("Pacing auto: live stream detected -> disabling -re pacing.")
        return False, True
    if is_live is False:
        log_verbose("Pacing auto: VOD stream detected -> enabling -re pacing.")
        return True, False
    log_verbose("Pacing auto: live detection inconclusive -> falling back to -re pacing.")
    return True, None


async def resolve_pacing(
    pacing_mode: str,
    source: Optional[str],
    audio_file: Optional[str],
    yt_dlp_bin: Optional[str],
    cookies_from_browser: Optional[str],
    log_verbose: Callable[[str], None],
) -> bool:
    """Resolve whether ffmpeg should apply `-re` 1x pacing."""
    pacing, _ = await resolve_pacing_info(
        pacing_mode=pacing_mode,
        source=source,
        audio_file=audio_file,
        yt_dlp_bin=yt_dlp_bin,
        cookies_from_browser=cookies_from_browser,
        log_verbose=log_verbose,
    )
    return pacing


async def terminate_process(
    proc: Optional[asyncio.subprocess.Process],
    timeout: float = 3.0,
    force: bool = False,
) -> bool:
    """Gracefully terminate a subprocess and force-kill if it does not exit.

    Returns True if termination was initiated by this call, False if the process
    was absent or had already exited.
    """
    if proc is None or proc.returncode is not None:
        return False
    if force:
        try:
            proc.kill()
        except ProcessLookupError:
            return False
        await proc.wait()
        return True
    try:
        proc.terminate()
    except ProcessLookupError:
        return False
    try:
        await asyncio.wait_for(proc.wait(), timeout=timeout)
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except ProcessLookupError:
            return True
        await proc.wait()
    return True


async def read_stderr_tail(stream: Optional[asyncio.StreamReader], limit: int = 8192) -> str:
    """Drain stderr and keep the last `limit` bytes for diagnostics."""
    if stream is None:
        return ""
    buf = bytearray()
    while True:
        chunk = await stream.read(4096)
        if not chunk:
            break
        buf.extend(chunk)
        if len(buf) > limit:
            del buf[: len(buf) - limit]
    return bytes(buf).decode("utf-8", errors="replace").strip()


async def read_audio_chunk(
    stdout: asyncio.StreamReader,
    read_size: int,
    exact: bool,
) -> bytes:
    """Read an audio chunk from ffmpeg stdout (aligned for PCM, streaming for WebM)."""
    if not exact:
        return await stdout.read(read_size)

    buf = bytearray()
    while len(buf) < read_size:
        part = await stdout.read(read_size - len(buf))
        if not part:
            break
        buf.extend(part)
    # Keep s16le sample alignment if EOF happened mid-sample.
    if len(buf) > 1 and (len(buf) % PCM_BYTES_PER_SAMPLE) != 0:
        buf.pop()
    return bytes(buf)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream a YouTube live/VOD URL or local audio file to WhisperLiveKit (/asr)."
    )
    parser.add_argument(
        "source",
        nargs="?",
        help="YouTube live or VOD URL (omit when using --audio-file).",
    )
    parser.add_argument(
        "--audio-file",
        dest="audio_file",
        help="Local audio or video file path for testing instead of a YouTube URL.",
    )
    parser.add_argument(
        "--ws-url",
        default=DEFAULT_WS_URL,
        help=f"WhisperLiveKit /asr WebSocket URL (default: {DEFAULT_WS_URL}).",
    )
    parser.add_argument(
        "--mode",
        choices=("diff", "full"),
        default="diff",
        help="WhisperLiveKit output protocol mode (default: diff).",
    )
    parser.add_argument(
        "--language",
        default=None,
        help="Optional transcription language code (e.g. ko, en).",
    )
    parser.add_argument(
        "--context",
        default=None,
        help="Optional session prompt context (only sent when explicitly provided).",
    )
    parser.add_argument(
        "--pacing",
        choices=("auto", "on", "off"),
        default="auto",
        help="1x ffmpeg -re pacing mode (default: auto).",
    )
    parser.add_argument(
        "--cookies-from-browser",
        default=None,
        help="Browser name passed to yt-dlp --cookies-from-browser.",
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Append confirmed transcript lines to a UTF-8 file (formatted per --timestamp).",
    )
    parser.add_argument(
        "--timestamp",
        choices=TIMESTAMP_MODES,
        default="wall",
        help=(
            "Timestamp prefix for stdout and --out: "
            "'wall' for local [HH:MM:SS] (default), 'stream' for server timestamps, "
            "or 'none' to omit timestamps."
        ),
    )
    parser.add_argument(
        "--chunk-ms",
        type=int,
        default=100,
        help="Audio chunk duration in ms for PCM streaming (default: 100).",
    )
    parser.add_argument(
        "--max-duration",
        type=float,
        default=None,
        help="Stop streaming cleanly after SEC seconds and flush server buffers.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Log connection config, subprocess commands, and server status to stderr.",
    )

    args = parser.parse_args(argv)
    if bool(args.source) == bool(args.audio_file):
        parser.error("Provide either a positional `source` URL or `--audio-file PATH` (not both).")
    if args.chunk_ms <= 0:
        parser.error("--chunk-ms must be a positive integer.")
    if args.max_duration is not None and args.max_duration <= 0:
        parser.error("--max-duration must be greater than 0.")
    if args.audio_file and not Path(args.audio_file).is_file():
        parser.error(f"Audio file not found: {args.audio_file}")
    return args


async def run_pipeline(
    args: argparse.Namespace,
    now_fn: Callable[[], datetime] = datetime.now,
) -> int:
    def log_verbose(msg: str) -> None:
        if args.verbose:
            print(f"[verbose] {msg}", file=sys.stderr, flush=True)

    ffmpeg_bin = resolve_binary("ffmpeg")
    yt_dlp_bin = None if args.audio_file else resolve_binary("yt-dlp")

    ws_url = build_ws_url(
        args.ws_url,
        mode=args.mode,
        language=args.language,
        context=args.context,
    )
    log_verbose(f"Connecting to {ws_url}")

    pacing = await resolve_pacing(
        pacing_mode=args.pacing,
        source=args.source,
        audio_file=args.audio_file,
        yt_dlp_bin=yt_dlp_bin,
        cookies_from_browser=args.cookies_from_browser,
        log_verbose=log_verbose,
    )

    out_handle: Optional[TextIO] = None
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_handle = out_path.open("a", encoding="utf-8")

    timestamp_mode = getattr(args, "timestamp", "wall")
    renderer = TerminalRenderer(timestamp_mode=timestamp_mode, now_fn=now_fn)
    state = TranscriptState(timestamp_mode=timestamp_mode, now_fn=now_fn)
    stop_event = asyncio.Event()
    force_abort_event = asyncio.Event()
    intended_stop = False

    loop = asyncio.get_running_loop()

    def on_signal(signum: int) -> None:
        nonlocal intended_stop
        if not stop_event.is_set():
            log_verbose(f"Signal {signum} received; flushing and stopping cleanly...")
            intended_stop = True
            stop_event.set()
        elif not force_abort_event.is_set():
            log_verbose(f"Second signal {signum} received; aborting immediately...")
            intended_stop = True
            force_abort_event.set()

    installed_signals: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, on_signal, sig.value)
            installed_signals.append(sig)
        except NotImplementedError:
            pass

    yt_proc: Optional[asyncio.subprocess.Process] = None
    ff_proc: Optional[asyncio.subprocess.Process] = None
    yt_stderr_task: Optional[asyncio.Task[str]] = None
    ff_stderr_task: Optional[asyncio.Task[str]] = None
    timer_handle: Optional[asyncio.TimerHandle] = None
    exit_code = 0

    try:
        async with websockets.connect(ws_url, max_size=16 * 1024 * 1024) as ws:
            recv_first_task = asyncio.create_task(ws.recv())
            force_wait_task = asyncio.create_task(force_abort_event.wait())
            try:
                done, _ = await asyncio.wait(
                    {recv_first_task, force_wait_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not force_wait_task.done():
                    force_wait_task.cancel()
                await asyncio.gather(force_wait_task, return_exceptions=True)

            if force_abort_event.is_set() and recv_first_task not in done:
                recv_first_task.cancel()
                transport = getattr(ws, "transport", None)
                if transport is not None:
                    transport.abort()
                await asyncio.gather(recv_first_task, return_exceptions=True)
                return 130

            first_raw = recv_first_task.result()
            if isinstance(first_raw, bytes):
                raise RuntimeError("Expected initial JSON config from server, got binary frame.")
            config_msg = json.loads(first_raw)
            log_verbose(f"Server message: {config_msg}")

            if config_msg.get("type") == "error":
                err = config_msg.get("error") or "Server returned an error."
                print(f"Server error: {err}", file=sys.stderr)
                return 1

            if config_msg.get("type") != "config":
                raise RuntimeError(f"Expected initial 'config' message, got: {config_msg.get('type')!r}")

            context_cfg = config_msg.get("context")
            if isinstance(context_cfg, dict) and context_cfg.get("supported") is False:
                if args.context is not None or args.verbose:
                    backend_name = context_cfg.get("backend", "unknown")
                    print(
                        f"Warning: server backend ({backend_name}) reports context.supported=false.",
                        file=sys.stderr,
                    )

            use_audio_worklet = bool(config_msg.get("useAudioWorklet", False))
            pcm_chunk_bytes = compute_pcm_chunk_bytes(args.chunk_ms)
            read_size = pcm_chunk_bytes if use_audio_worklet else WEBM_READ_SIZE
            log_verbose(
                f"Audio mode: {'PCM s16le 16kHz' if use_audio_worklet else 'WebM/Opus 48kHz'} "
                f"(chunk_size={read_size}B, pacing={'on' if pacing else 'off'})"
            )

            if args.audio_file:
                ff_cmd = build_ffmpeg_command(
                    ffmpeg_bin=ffmpeg_bin,
                    input_source=args.audio_file,
                    use_audio_worklet=use_audio_worklet,
                    pacing=pacing,
                )
                log_verbose(f"Running ffmpeg: {' '.join(ff_cmd)}")
                ff_proc = await asyncio.create_subprocess_exec(
                    *ff_cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
            else:
                assert yt_dlp_bin is not None and args.source is not None
                yt_cmd = build_yt_dlp_command(
                    yt_dlp_bin=yt_dlp_bin,
                    source=args.source,
                    cookies_from_browser=args.cookies_from_browser,
                )
                ff_cmd = build_ffmpeg_command(
                    ffmpeg_bin=ffmpeg_bin,
                    input_source="pipe:0",
                    use_audio_worklet=use_audio_worklet,
                    pacing=pacing,
                )
                log_verbose(f"Running yt-dlp: {' '.join(yt_cmd)}")
                log_verbose(f"Running ffmpeg: {' '.join(ff_cmd)}")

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

            def on_max_duration() -> None:
                nonlocal intended_stop
                intended_stop = True
                stop_event.set()

            if args.max_duration is not None:
                timer_handle = loop.call_later(args.max_duration, on_max_duration)

            ff_terminated_by_us = False
            yt_terminated_by_us = False
            eof_sent = False

            async def send_eof() -> None:
                nonlocal eof_sent
                if not eof_sent and not force_abort_event.is_set():
                    eof_sent = True
                    log_verbose("Sending EOF (empty binary frame) to server.")
                    try:
                        await ws.send(b"")
                    except ConnectionClosed:
                        pass

            async def sender_loop() -> None:
                nonlocal ff_terminated_by_us, yt_terminated_by_us
                assert ff_proc is not None and ff_proc.stdout is not None
                try:
                    while not stop_event.is_set() and not force_abort_event.is_set():
                        read_task = asyncio.create_task(
                            read_audio_chunk(ff_proc.stdout, read_size, exact=use_audio_worklet)
                        )
                        stop_task = asyncio.create_task(stop_event.wait())
                        force_task = asyncio.create_task(force_abort_event.wait())
                        done, pending = await asyncio.wait(
                            {read_task, stop_task, force_task},
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        for p in pending:
                            p.cancel()
                        await asyncio.gather(*pending, return_exceptions=True)

                        if (stop_task in done or force_task in done) and read_task not in done:
                            break

                        chunk = read_task.result()
                        if not chunk:
                            break
                        await ws.send(chunk)
                except ConnectionClosed:
                    pass
                finally:
                    if not stop_event.is_set() and not force_abort_event.is_set():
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
                    force = force_abort_event.is_set()
                    if await terminate_process(ff_proc, force=force):
                        ff_terminated_by_us = True
                    if await terminate_process(yt_proc, force=force):
                        yt_terminated_by_us = True
                    await send_eof()

            async def receiver_loop() -> int:
                nonlocal intended_stop
                try:
                    async for raw_msg in ws:
                        if force_abort_event.is_set():
                            return 130
                        if isinstance(raw_msg, bytes):
                            continue
                        payload = json.loads(raw_msg)
                        msg_type = payload.get("type")

                        if msg_type == "ready_to_stop":
                            log_verbose("Server sent 'ready_to_stop'.")
                            flushed = state.flush(out_file=out_handle)
                            renderer.write_lines(flushed, state.live_preview)
                            return 0
                        if msg_type == "error" or payload.get("status") == "error":
                            err = payload.get("error") or "Server reported transcription error."
                            renderer.finish()
                            print(f"Server error: {err}", file=sys.stderr)
                            intended_stop = True
                            stop_event.set()
                            return 1

                        emitted = state.apply(payload, out_file=out_handle)
                        if args.verbose and payload.get("status"):
                            log_verbose(f"Status: {payload.get('status')}")
                        renderer.write_lines(emitted, state.live_preview)
                    if not force_abort_event.is_set():
                        flushed = state.flush(out_file=out_handle)
                        renderer.write_lines(flushed, state.live_preview)
                except ConnectionClosed as exc:
                    if force_abort_event.is_set():
                        return 130
                    if exc.code in (1000, 1001):
                        log_verbose(f"WebSocket closed cleanly (code={exc.code}).")
                        flushed = state.flush(out_file=out_handle)
                        renderer.write_lines(flushed, state.live_preview)
                        return 0
                    print(
                        f"WebSocket closed unexpectedly (code={exc.code}, reason={exc.reason!r}).",
                        file=sys.stderr,
                    )
                    intended_stop = True
                    stop_event.set()
                    return 1
                return 130 if force_abort_event.is_set() else exit_code

            sender_task = asyncio.create_task(sender_loop())
            receiver_task = asyncio.create_task(receiver_loop())
            force_wait_task = asyncio.create_task(force_abort_event.wait())
            try:
                await asyncio.wait(
                    {receiver_task, force_wait_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not force_wait_task.done():
                    force_wait_task.cancel()
                await asyncio.gather(force_wait_task, return_exceptions=True)

            if force_abort_event.is_set():
                receiver_task.cancel()
                sender_task.cancel()
                transport = getattr(ws, "transport", None)
                if transport is not None:
                    transport.abort()
                await asyncio.gather(receiver_task, sender_task, return_exceptions=True)
                return 130

            exit_code = receiver_task.result()
            stop_event.set()
            await asyncio.gather(sender_task, return_exceptions=True)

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

            if ff_stderr_task is not None:
                ff_err = await ff_stderr_task
                if ff_err and (args.verbose or ff_failed):
                    print(f"[ffmpeg] {ff_err}", file=sys.stderr)
                elif ff_failed and ff_proc is not None:
                    print(
                        f"[ffmpeg] Subprocess exited with code {ff_proc.returncode}.",
                        file=sys.stderr,
                    )
            elif ff_failed and ff_proc is not None:
                print(
                    f"[ffmpeg] Subprocess exited with code {ff_proc.returncode}.",
                    file=sys.stderr,
                )

            if yt_stderr_task is not None:
                yt_err = await yt_stderr_task
                if yt_err and (args.verbose or yt_failed):
                    print(f"[yt-dlp] {yt_err}", file=sys.stderr)
                elif yt_failed and yt_proc is not None:
                    print(
                        f"[yt-dlp] Subprocess exited with code {yt_proc.returncode}.",
                        file=sys.stderr,
                    )
            elif yt_failed and yt_proc is not None:
                print(
                    f"[yt-dlp] Subprocess exited with code {yt_proc.returncode}.",
                    file=sys.stderr,
                )

            if (ff_failed or yt_failed) and exit_code == 0:
                exit_code = 1

            return exit_code
    except ConnectionClosed as exc:
        print(
            f"WebSocket connection closed (code={exc.code}, reason={exc.reason!r}).",
            file=sys.stderr,
        )
        return 1
    except (OSError, WebSocketException) as exc:
        print(f"Connection error: {exc}", file=sys.stderr)
        return 1
    finally:
        if timer_handle is not None:
            timer_handle.cancel()
        for sig in installed_signals:
            loop.remove_signal_handler(sig)
        renderer.finish()
        stderr_tasks = [t for t in (ff_stderr_task, yt_stderr_task) if t is not None]
        for task in stderr_tasks:
            if not task.done():
                task.cancel()
        if stderr_tasks:
            await asyncio.gather(*stderr_tasks, return_exceptions=True)
        force = force_abort_event.is_set()
        await terminate_process(ff_proc, force=force)
        await terminate_process(yt_proc, force=force)
        if out_handle is not None:
            out_handle.flush()
            out_handle.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    try:
        return asyncio.run(run_pipeline(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())

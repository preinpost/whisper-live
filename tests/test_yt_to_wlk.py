"""Unit and local mock-server E2E tests for yt_to_wlk.py."""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime
from io import StringIO
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import websockets
from whisperlivekit.diff_protocol import DiffTracker
from whisperlivekit.timed_objects import FrontData, Segment

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import yt_to_wlk  # noqa: E402


class TranscriptStateTests(unittest.TestCase):
    """Verify snapshot, diff, full, incremental commits, silence filtering, and --out writing."""

    def test_snapshot_diff_pruning_and_last_line_update(self) -> None:
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        out_buf = StringIO()

        # 1. Initial snapshot with one silence marker and one unfinished line (no punctuation yet).
        emitted = state.apply(
            {
                "type": "snapshot",
                "seq": 1,
                "status": "active_transcription",
                "buffer_transcription": "잠시",
                "lines": [
                    {"speaker": -2, "text": "", "start": "0:00:00", "end": "0:00:01"},
                    {"speaker": 1, "text": " 안녕하세요", "start": "0:00:01", "end": "0:00:03"},
                ],
            },
            out_file=out_buf,
        )
        self.assertEqual(emitted, [])
        self.assertEqual(state.buffer_transcription, "잠시")
        self.assertEqual(state.live_preview, "안녕하세요 잠시")

        # 2. Diff updates the last line with a period and adds a new speaker-2 line.
        emitted = state.apply(
            {
                "type": "diff",
                "seq": 2,
                "status": "active_transcription",
                "n_lines": 3,
                "buffer_transcription": "",
                "new_lines": [
                    {"speaker": 1, "text": "안녕하세요.", "start": "0:00:01", "end": "0:00:03"},
                    {"speaker": 2, "text": "반갑습니다.", "start": "0:00:03", "end": "0:00:05"},
                ],
            },
            out_file=out_buf,
        )
        self.assertEqual(len(state.lines), 3)
        self.assertEqual(state.lines[1]["text"], "안녕하세요.")
        self.assertEqual(
            [line.format_console("stream") for line in emitted],
            [
                "[0:00:01] 안녕하세요.",
                "[0:00:03] [S2] 반갑습니다.",
            ],
        )
        self.assertEqual(state.live_preview, "")

        # 3. Diff prunes the first two lines and appends one new line without duplicating kept lines.
        emitted = state.apply(
            {
                "type": "diff",
                "seq": 3,
                "status": "active_transcription",
                "lines_pruned": 2,
                "n_lines": 2,
                "new_lines": [
                    {"speaker": 1, "text": "계속 진행합니다.", "start": "0:00:05", "end": "0:00:08"},
                ],
            },
            out_file=out_buf,
        )
        self.assertEqual(len(state.lines), 2)
        self.assertEqual(
            [line.format_console("stream") for line in emitted],
            [
                "[0:00:05] 계속 진행합니다.",
            ],
        )

        # 4. Repeating unchanged state emits nothing.
        emitted = state.apply(
            {
                "type": "diff",
                "seq": 4,
                "status": "active_transcription",
                "n_lines": 2,
            },
            out_file=out_buf,
        )
        self.assertEqual(emitted, [])

        # Verify --out format (no duplicate "안녕하세요" + "안녕하세요.").
        written = out_buf.getvalue().splitlines()
        self.assertEqual(
            written,
            [
                "[0:00:01 -> 0:00:03] 안녕하세요.",
                "[0:00:03 -> 0:00:05] [S2] 반갑습니다.",
                "[0:00:05 -> 0:00:08] 계속 진행합니다.",
            ],
        )

    def test_full_mode_deduplication_and_silence_skip(self) -> None:
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")

        first = state.apply(
            {
                "status": "active_transcription",
                "lines": [
                    {"speaker": -2, "text": None, "start": "0:00:00", "end": "0:00:01"},
                    {"speaker": 1, "text": "첫 번째 문장", "start": "0:00:01", "end": "0:00:02"},
                ],
                "buffer_transcription": "진행중",
            }
        )
        self.assertEqual(first, [])
        self.assertEqual(state.live_preview, "첫 번째 문장 진행중")

        # Next global_idx line arrives -> flushes previous unfinished line.
        second = state.apply(
            {
                "status": "active_transcription",
                "lines": [
                    {"speaker": -2, "text": "", "start": "0:00:00", "end": "0:00:01"},
                    {"speaker": 1, "text": "첫 번째 문장", "start": "0:00:01", "end": "0:00:02"},
                    {"speaker": 1, "text": "두 번째 문장", "start": "0:00:02", "end": "0:00:04"},
                ],
                "buffer_transcription": "",
            }
        )
        self.assertEqual([l.format_console("stream") for l in second], ["[0:00:01] 첫 번째 문장"])
        self.assertEqual(state.live_preview, "두 번째 문장")

        flushed = state.flush()
        self.assertEqual([l.format_console("stream") for l in flushed], ["[0:00:02] 두 번째 문장"])
        self.assertEqual(state.live_preview, "")
        self.assertEqual(state.flush(), [])

    def test_emitted_keys_pruned_when_base_offset_advances(self) -> None:
        state = yt_to_wlk.TranscriptState()
        state.apply(
            {
                "type": "snapshot",
                "lines": [
                    {"speaker": 1, "text": "첫 번째.", "start": "0:00:00", "end": "0:00:01"},
                    {"speaker": 1, "text": "두 번째.", "start": "0:00:01", "end": "0:00:02"},
                    {"speaker": 1, "text": "세 번째.", "start": "0:00:02", "end": "0:00:03"},
                ],
            }
        )
        self.assertEqual(sorted(state._committed_len.keys()), [0, 1, 2])

        state.apply(
            {
                "type": "diff",
                "lines_pruned": 2,
                "n_lines": 2,
                "new_lines": [
                    {"speaker": 1, "text": "네 번째.", "start": "0:00:03", "end": "0:00:04"},
                ],
            }
        )
        self.assertEqual(state._base_offset, 2)
        self.assertEqual(sorted(state._committed_len.keys()), [2, 3])
        self.assertNotIn(0, state._committed_len)
        self.assertNotIn(1, state._committed_len)

    def test_ytn_cumulative_append_emits_each_sentence_exactly_once(self) -> None:
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        out_buf = StringIO()
        emitted_console: list[str] = []

        ticks = [
            {
                "type": "snapshot",
                "lines": [
                    {
                        "speaker": 1,
                        "text": "더욱 커질 것으로 보입니다.",
                        "start": "0:00:00",
                        "end": "0:00:02",
                    }
                ],
                "buffer_transcription": "당장",
            },
            {
                "type": "diff",
                "n_lines": 1,
                "new_lines": [
                    {
                        "speaker": 1,
                        "text": "더욱 커질 것으로 보입니다. 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데",
                        "start": "0:00:00",
                        "end": "0:00:05",
                    }
                ],
                "buffer_transcription": "YTN",
            },
            {
                "type": "diff",
                "n_lines": 1,
                "new_lines": [
                    {
                        "speaker": 1,
                        "text": "더욱 커질 것으로 보입니다. 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다.",
                        "start": "0:00:00",
                        "end": "0:00:08",
                    }
                ],
                "buffer_transcription": "",
            },
        ]

        res1 = state.apply(ticks[0], out_file=out_buf)
        emitted_console.extend(l.format_console("stream") for l in res1)
        self.assertEqual([l.format_console("stream") for l in res1], ["[0:00:00] 더욱 커질 것으로 보입니다."])
        self.assertEqual(state.live_preview, "당장")

        res2 = state.apply(ticks[1], out_file=out_buf)
        emitted_console.extend(l.format_console("stream") for l in res2)
        self.assertEqual(res2, [])
        self.assertEqual(
            state.live_preview,
            "당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN",
        )

        res3 = state.apply(ticks[2], out_file=out_buf)
        emitted_console.extend(l.format_console("stream") for l in res3)
        self.assertEqual(
            [l.format_console("stream") for l in res3],
            ["[0:00:00] 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다."],
        )
        self.assertEqual(state.live_preview, "")

        self.assertEqual(
            emitted_console,
            [
                "[0:00:00] 더욱 커질 것으로 보입니다.",
                "[0:00:00] 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다.",
            ],
        )
        out_lines = out_buf.getvalue().splitlines()
        self.assertEqual(
            sum("더욱 커질 것으로 보입니다." in line for line in out_lines),
            1,
        )
        self.assertEqual(
            out_lines,
            [
                "[0:00:00 -> 0:00:02] 더욱 커질 것으로 보입니다.",
                "[0:00:00 -> 0:00:08] 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다.",
            ],
        )

    def test_sentence_splitting_decimals_abbreviations_and_silence_flush(self) -> None:
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")

        # Decimal 3.14 and abbreviation U.S.A. must not be split mid-token.
        emitted = state.apply(
            {
                "type": "snapshot",
                "lines": [
                    {
                        "speaker": 1,
                        "text": "원주율은 3.14입니다. U.S.A.에서 왔나요? 아직 이어지는 말",
                        "start": "0:00:00",
                        "end": "0:00:04",
                    }
                ],
                "buffer_transcription": "끝",
            }
        )
        self.assertEqual(
            [l.format_console("stream") for l in emitted],
            [
                "[0:00:00] 원주율은 3.14입니다.",
                "[0:00:00] U.S.A.에서 왔나요?",
            ],
        )
        self.assertEqual(state.live_preview, "아직 이어지는 말 끝")

        # Silence marker after line 0 flushes the unfinished tail without duplicating prior sentences.
        emitted2 = state.apply(
            {
                "type": "diff",
                "n_lines": 2,
                "new_lines": [
                    {
                        "speaker": 1,
                        "text": "원주율은 3.14입니다. U.S.A.에서 왔나요? 아직 이어지는 말",
                        "start": "0:00:00",
                        "end": "0:00:04",
                    },
                    {"speaker": -2, "text": "", "start": "0:00:04", "end": "0:00:06"},
                ],
                "buffer_transcription": "",
            }
        )
        self.assertEqual([l.format_console("stream") for l in emitted2], ["[0:00:00] 아직 이어지는 말"])
        self.assertEqual(state.live_preview, "")

    def test_prefix_revision_and_shortening_never_duplicate_committed_sentence(self) -> None:
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        first = state.apply(
            {
                "type": "snapshot",
                "lines": [
                    {"speaker": 1, "text": "더욱 커질 것으로 보입니다.", "start": "0:00:00", "end": "0:00:02"}
                ],
            }
        )
        self.assertEqual(len(first), 1)

        # Temporary shortening must not emit anything.
        shortened = state.apply(
            {
                "type": "diff",
                "n_lines": 1,
                "new_lines": [
                    {"speaker": 1, "text": "더욱 커질 것으로 보입니다", "start": "0:00:00", "end": "0:00:02"}
                ],
            }
        )
        self.assertEqual(shortened, [])

        # Slight spacing revision inside the already committed prefix + new sentence.
        revised = state.apply(
            {
                "type": "diff",
                "n_lines": 1,
                "new_lines": [
                    {
                        "speaker": 1,
                        "text": "더욱 커질것으로 보입니다. 다음 소식입니다.",
                        "start": "0:00:00",
                        "end": "0:00:04",
                    }
                ],
            }
        )
        self.assertEqual([l.format_console("stream") for l in revised], ["[0:00:00] 다음 소식입니다."])

    def test_real_diff_tracker_ytn_6_ticks_no_duplicates(self) -> None:
        tracker = DiffTracker()
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        out_buf = StringIO()

        tick_specs = [
            (
                2.50,
                "미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다.",
                "미 테리얼",
            ),
            (
                4.10,
                "미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다. 미 테리얼 연구소 방문 연구원은",
                "",
            ),
            (
                6.80,
                "미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다. 미 테리얼 연구소 방문 연구원은 이번 사안에 대해 심각한 우려를 지적했습니다.",
                "",
            ),
            (
                7.90,
                "미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다. 미 테리얼 연구소 방문 연구원은 이번 사안에 대해 심각한 우려를 지적했습니다. 이번 논란이",
                "",
            ),
            (
                10.20,
                "미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다. 미 테리얼 연구소 방문 연구원은 이번 사안에 대해 심각한 우려를 지적했습니다. 이번 논란이 국제 유가에도 영향을 미치고 있습니다.",
                "",
            ),
            (
                12.60,
                "미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다. 미 테리얼 연구소 방문 연구원은 이번 사안에 대해 심각한 우려를 지적했습니다. 이번 논란이 국제 유가에도 영향을 미치고 있습니다. 전문가들은 신중한 대응을 주문했습니다.",
                "",
            ),
        ]

        messages = [
            tracker.to_message(
                FrontData(
                    status="active_transcription",
                    lines=[Segment(start=0.03, end=end_sec, text=text, speaker=1)],
                    buffer_transcription=buf,
                )
            )
            for end_sec, text, buf in tick_specs
        ]

        # Confirm real DiffTracker emits lines_pruned=1 when the single line grows.
        self.assertEqual(messages[0]["type"], "snapshot")
        for msg in messages[1:]:
            self.assertEqual(msg["type"], "diff")
            self.assertEqual(msg.get("lines_pruned"), 1)
            self.assertEqual(msg["n_lines"], 1)

        per_tick_emitted: list[list[str]] = []
        per_tick_preview: list[str] = []
        for msg in messages:
            emitted = state.apply(msg, out_file=out_buf)
            per_tick_emitted.append([line.format_console("stream") for line in emitted])
            per_tick_preview.append(state.live_preview)

        self.assertEqual(
            per_tick_emitted,
            [
                ["[0:00:00.03] 미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다."],
                [],
                ["[0:00:00.03] 미 테리얼 연구소 방문 연구원은 이번 사안에 대해 심각한 우려를 지적했습니다."],
                [],
                ["[0:00:00.03] 이번 논란이 국제 유가에도 영향을 미치고 있습니다."],
                ["[0:00:00.03] 전문가들은 신중한 대응을 주문했습니다."],
            ],
        )
        self.assertEqual(
            per_tick_preview,
            [
                "미 테리얼",
                "미 테리얼 연구소 방문 연구원은",
                "",
                "이번 논란이",
                "",
                "",
            ],
        )

        out_lines = out_buf.getvalue().splitlines()
        self.assertEqual(
            out_lines,
            [
                "[0:00:00.03 -> 0:00:02.50] 미국에서 발생하고 있는 이란과의 갈등이 장기화되고 있습니다.",
                "[0:00:00.03 -> 0:00:06.80] 미 테리얼 연구소 방문 연구원은 이번 사안에 대해 심각한 우려를 지적했습니다.",
                "[0:00:00.03 -> 0:00:10.20] 이번 논란이 국제 유가에도 영향을 미치고 있습니다.",
                "[0:00:00.03 -> 0:00:12.60] 전문가들은 신중한 대응을 주문했습니다.",
            ],
        )

    def test_real_diff_tracker_multiline_and_retention_pruning(self) -> None:
        tracker = DiffTracker()
        state = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        out_buf = StringIO()

        # Tick 1: 2 lines (line 0 finished, line 1 unfinished).
        m1 = tracker.to_message(
            FrontData(
                status="active_transcription",
                lines=[
                    Segment(start=0.03, end=2.00, text="첫 번째 줄입니다.", speaker=1),
                    Segment(start=2.00, end=4.00, text="두 번째 줄 시작", speaker=1),
                ],
                buffer_transcription="",
            )
        )
        e1 = state.apply(m1, out_file=out_buf)
        self.assertEqual([l.format_console("stream") for l in e1], ["[0:00:00.03] 첫 번째 줄입니다."])
        self.assertEqual(state.live_preview, "두 번째 줄 시작")

        # Tick 2: line 0 unchanged, line 1 completes, line 2 starts unfinished.
        m2 = tracker.to_message(
            FrontData(
                status="active_transcription",
                lines=[
                    Segment(start=0.03, end=2.00, text="첫 번째 줄입니다.", speaker=1),
                    Segment(start=2.00, end=4.50, text="두 번째 줄 시작합니다.", speaker=1),
                    Segment(start=4.50, end=6.00, text="세 번째 줄 미완성", speaker=1),
                ],
                buffer_transcription="",
            )
        )
        e2 = state.apply(m2, out_file=out_buf)
        self.assertEqual([l.format_console("stream") for l in e2], ["[0:00:02.00] 두 번째 줄 시작합니다."])
        self.assertEqual(state.live_preview, "세 번째 줄 미완성")

        # Tick 3: retention drops lines 0 & 1 while line 2 ALSO grows (DiffTracker sends lines_pruned=3).
        m3 = tracker.to_message(
            FrontData(
                status="active_transcription",
                lines=[
                    Segment(start=4.50, end=7.00, text="세 번째 줄 미완성 끝.", speaker=1),
                    Segment(start=7.00, end=8.50, text="네 번째 줄 진행중", speaker=1),
                ],
                buffer_transcription="",
            )
        )
        self.assertEqual(m3.get("lines_pruned"), 3)
        e3 = state.apply(m3, out_file=out_buf)
        self.assertEqual([l.format_console("stream") for l in e3], ["[0:00:04.50] 세 번째 줄 미완성 끝."])
        self.assertEqual(state.live_preview, "네 번째 줄 진행중")
        self.assertEqual(len(state._committed_len), 1)
        self.assertEqual(len(state._committed_text), 1)
        self.assertEqual(len(state._committed_sentences), 1)

        # Tick 4: retention drops line 2 & unfinished line 3; line 3 tail must flush cleanly.
        m4 = tracker.to_message(
            FrontData(
                status="active_transcription",
                lines=[
                    Segment(start=9.00, end=11.00, text="다섯 번째 줄입니다.", speaker=1),
                ],
                buffer_transcription="",
            )
        )
        self.assertEqual(m4.get("lines_pruned"), 2)
        e4 = state.apply(m4, out_file=out_buf)
        self.assertEqual(
            [l.format_console("stream") for l in e4],
            [
                "[0:00:07.00] 네 번째 줄 진행중",
                "[0:00:09.00] 다섯 번째 줄입니다.",
            ],
        )
        self.assertEqual(state.live_preview, "")
        self.assertEqual(len(state._committed_len), 1)
        self.assertEqual(len(state._committed_text), 1)
        self.assertEqual(len(state._committed_sentences), 1)

        self.assertEqual(
            out_buf.getvalue().splitlines(),
            [
                "[0:00:00.03 -> 0:00:02.00] 첫 번째 줄입니다.",
                "[0:00:02.00 -> 0:00:04.50] 두 번째 줄 시작합니다.",
                "[0:00:04.50 -> 0:00:07.00] 세 번째 줄 미완성 끝.",
                "[0:00:07.00 -> 0:00:08.50] 네 번째 줄 진행중",
                "[0:00:09.00 -> 0:00:11.00] 다섯 번째 줄입니다.",
            ],
        )

    def test_empty_start_prefix_continuity_and_full_mode_retention_pruning(self) -> None:
        # 1. Empty `start` falls back to text prefix continuity when lines_pruned=1 arrives.
        state_empty_start = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        self.assertEqual(
            [
                l.format_console("stream")
                for l in state_empty_start.apply(
                    {
                        "type": "snapshot",
                        "lines": [{"speaker": 1, "start": "", "end": "", "text": "첫 문장입니다."}],
                    }
                )
            ],
            ["[?] 첫 문장입니다."],
        )
        self.assertEqual(
            state_empty_start.apply(
                {
                    "type": "diff",
                    "lines_pruned": 1,
                    "n_lines": 1,
                    "new_lines": [
                        {"speaker": 1, "start": "", "end": "", "text": "첫 문장입니다. 이어지는 꼬리"}
                    ],
                }
            ),
            [],
        )
        self.assertEqual(state_empty_start.live_preview, "이어지는 꼬리")
        self.assertEqual(
            [
                l.format_console("stream")
                for l in state_empty_start.apply(
                    {
                        "type": "diff",
                        "lines_pruned": 1,
                        "n_lines": 1,
                        "new_lines": [
                            {
                                "speaker": 1,
                                "start": "",
                                "end": "",
                                "text": "첫 문장입니다. 이어지는 꼬리 완성.",
                            }
                        ],
                    }
                )
            ],
            ["[?] 이어지는 꼬리 완성."],
        )

        # 2. Full mode with retention pruning preserves committed state and flushes pruned tails.
        state_full = yt_to_wlk.TranscriptState(timestamp_mode="stream")
        e1 = state_full.apply(
            {
                "status": "active_transcription",
                "lines": [
                    {"speaker": 1, "start": "0:00:00.03", "end": "0:00:02.00", "text": "가나다."},
                    {"speaker": 1, "start": "0:00:02.00", "end": "0:00:03.00", "text": "라마바 미완성"},
                ],
            }
        )
        self.assertEqual([l.format_console("stream") for l in e1], ["[0:00:00.03] 가나다."])
        e2 = state_full.apply(
            {
                "status": "active_transcription",
                "lines": [
                    {"speaker": 1, "start": "0:00:02.00", "end": "0:00:04.00", "text": "라마바 미완성 끝."},
                ],
            }
        )
        self.assertEqual([l.format_console("stream") for l in e2], ["[0:00:02.00] 라마바 미완성 끝."])
        self.assertEqual(len(state_full._committed_len), 1)


class TerminalRendererTests(unittest.TestCase):
    """Verify full-width Korean display width calculation and single-line TTY preview."""

    def test_display_width_and_truncate_tail_to_width(self) -> None:
        self.assertEqual(yt_to_wlk.display_width("가나다"), 6)
        self.assertEqual(yt_to_wlk.display_width("abc"), 3)
        self.assertEqual(yt_to_wlk.display_width("가a다"), 5)
        # Combining acute accent adds 0 width.
        self.assertEqual(yt_to_wlk.display_width("e\u0301"), 1)

        long_ko = "한글 전각 문자 길이 테스트입니다 매우 긴 문장이 들어와서 터미널 너비를 넘깁니다"
        truncated = yt_to_wlk.truncate_tail_to_width(long_ko, 25)
        self.assertTrue(truncated.startswith("…"))
        self.assertLessEqual(yt_to_wlk.display_width(truncated), 25)
        self.assertTrue(truncated.endswith("넘깁니다"))

    def test_tty_preview_never_exceeds_columns_minus_one_and_clears_before_lines(self) -> None:
        tty_buf = StringIO()
        renderer = yt_to_wlk.TerminalRenderer(
            stream=tty_buf,
            is_tty=True,
            timestamp_mode="stream",
        )
        cols = 40
        long_ko = "한글 전각 문자 길이 테스트입니다 매우 긴 문장이 들어와서 터미널 너비를 넘깁니다"

        with mock.patch("shutil.get_terminal_size", return_value=os.terminal_size((cols, 24))):
            renderer.update_partial(long_ko)
            first_write = tty_buf.getvalue()
            self.assertTrue(first_write.startswith("\r\033[K~ "))
            visible = first_write.removeprefix("\r\033[K")
            self.assertLessEqual(yt_to_wlk.display_width(visible), cols - 1)
            self.assertNotIn("\n", visible)

            tty_buf.truncate(0)
            tty_buf.seek(0)
            line = yt_to_wlk.TranscriptLine(start="0:00:00", end="0:00:02", text="확정 문장.")
            renderer.write_lines([line], "남은 버퍼")
            second_write = tty_buf.getvalue()
            self.assertTrue(second_write.startswith("\r\033[K[0:00:00] 확정 문장.\n\r\033[K~ 남은 버퍼"))

    def test_non_tty_never_outputs_partial_preview(self) -> None:
        buf = StringIO()
        fixed_now = lambda: datetime(2026, 11, 27, 12, 35, 18)
        renderer = yt_to_wlk.TerminalRenderer(stream=buf, is_tty=False, now_fn=fixed_now)
        renderer.write_lines([], "미확정 프리뷰")
        self.assertEqual(buf.getvalue(), "")
        renderer.write_lines(
            [yt_to_wlk.TranscriptLine(start="0:00:00", end="0:00:01", text="확정.")],
            "미확정 프리뷰",
        )
        self.assertEqual(buf.getvalue(), "[12:35:18] 확정.\n")

    def test_timestamp_modes_unit_stdout_and_out_file(self) -> None:
        fixed_now = lambda: datetime(2026, 11, 27, 12, 35, 18)
        sample_payload = {
            "type": "snapshot",
            "lines": [
                {"speaker": 1, "start": "0:00:01.00", "end": "0:00:02.50", "text": "첫 문장입니다."},
                {"speaker": 2, "start": "0:00:02.50", "end": "0:00:04.00", "text": "두 번째 문장입니다."},
            ],
        }

        cases = [
            (
                "wall",
                "[12:35:18] 첫 문장입니다.\n[12:35:18] [S2] 두 번째 문장입니다.\n",
                [
                    "[12:35:18] 첫 문장입니다.",
                    "[12:35:18] [S2] 두 번째 문장입니다.",
                ],
            ),
            (
                "stream",
                "[0:00:01.00] 첫 문장입니다.\n[0:00:02.50] [S2] 두 번째 문장입니다.\n",
                [
                    "[0:00:01.00 -> 0:00:02.50] 첫 문장입니다.",
                    "[0:00:02.50 -> 0:00:04.00] [S2] 두 번째 문장입니다.",
                ],
            ),
            (
                "none",
                "첫 문장입니다.\n[S2] 두 번째 문장입니다.\n",
                [
                    "첫 문장입니다.",
                    "[S2] 두 번째 문장입니다.",
                ],
            ),
        ]

        for mode, expected_stdout, expected_file_lines in cases:
            with self.subTest(mode=mode):
                out_buf = StringIO()
                stdout_buf = StringIO()
                state = yt_to_wlk.TranscriptState(timestamp_mode=mode, now_fn=fixed_now)
                renderer = yt_to_wlk.TerminalRenderer(
                    stream=stdout_buf,
                    is_tty=False,
                    timestamp_mode=mode,
                    now_fn=fixed_now,
                )
                emitted = state.apply(sample_payload, out_file=out_buf)
                renderer.write_lines(emitted, state.live_preview)
                self.assertEqual(stdout_buf.getvalue(), expected_stdout)
                self.assertEqual(out_buf.getvalue().splitlines(), expected_file_lines)

        # Verify wall_time is captured at commit time so stdout matches --out even if clock advances.
        ticks = iter([datetime(2026, 11, 27, 12, 35, 18), datetime(2026, 11, 27, 12, 35, 59)])
        state_tick = yt_to_wlk.TranscriptState(timestamp_mode="wall", now_fn=lambda: next(ticks))
        out_tick = StringIO()
        stdout_tick = StringIO()
        renderer_tick = yt_to_wlk.TerminalRenderer(
            stream=stdout_tick,
            is_tty=False,
            timestamp_mode="wall",
            now_fn=lambda: datetime(2026, 11, 27, 12, 36, 0),
        )
        emitted_tick = state_tick.apply(
            {
                "type": "snapshot",
                "lines": [{"speaker": 1, "start": "0:00:01.00", "end": "0:00:02.00", "text": "고정 시각."}],
            },
            out_file=out_tick,
        )
        renderer_tick.write_lines(emitted_tick)
        self.assertEqual(out_tick.getvalue(), "[12:35:18] 고정 시각.\n")
        self.assertEqual(stdout_tick.getvalue(), "[12:35:18] 고정 시각.\n")


class UrlAndCommandTests(unittest.TestCase):
    """Verify query construction, ffmpeg command flags, CLI args, and context opt-in safety."""

    def test_parse_args_timestamp_default_and_choices(self) -> None:
        default_args = yt_to_wlk.parse_args(["https://example.com/live"])
        self.assertEqual(default_args.timestamp, "wall")

        for mode in ("wall", "stream", "none"):
            args = yt_to_wlk.parse_args(["https://example.com/live", "--timestamp", mode])
            self.assertEqual(args.timestamp, mode)

        with contextlib.redirect_stderr(StringIO()):
            with self.assertRaises(SystemExit):
                yt_to_wlk.parse_args(["https://example.com/live", "--timestamp", "invalid"])

    def test_build_ws_url_omits_context_by_default(self) -> None:
        url = yt_to_wlk.build_ws_url("ws://127.0.0.1:8001/asr?token=abc", mode="diff", language="ko")
        self.assertIn("token=abc", url)
        self.assertIn("mode=diff", url)
        self.assertIn("language=ko", url)
        self.assertNotIn("context=", url)

        url_with_ctx = yt_to_wlk.build_ws_url(
            "ws://127.0.0.1:8001/asr",
            mode="full",
            context="도메인 용어",
        )
        self.assertIn("mode=full", url_with_ctx)
        self.assertIn("context=", url_with_ctx)

    def test_build_ffmpeg_command_includes_low_delay_flags_before_input(self) -> None:
        for pacing in (True, False):
            for pcm in (True, False):
                with self.subTest(source="pipe:0", pacing=pacing, pcm=pcm):
                    cmd = yt_to_wlk.build_ffmpeg_command(
                        ffmpeg_bin="ffmpeg",
                        input_source="pipe:0",
                        use_audio_worklet=pcm,
                        pacing=pacing,
                    )
                    input_idx = cmd.index("-i")
                    before_input = cmd[:input_idx]
                    self.assertNotIn("-fflags", before_input)
                    self.assertIn("-flags", before_input)
                    self.assertEqual(before_input[before_input.index("-flags") + 1], "low_delay")
                    self.assertIn("-probesize", before_input)
                    self.assertEqual(before_input[before_input.index("-probesize") + 1], "524288")
                    self.assertIn("-analyzeduration", before_input)
                    self.assertEqual(before_input[before_input.index("-analyzeduration") + 1], "500000")
                    if pacing:
                        self.assertIn("-re", before_input)
                    else:
                        self.assertNotIn("-re", cmd)

                with self.subTest(source="local.wav", pacing=pacing, pcm=pcm):
                    cmd = yt_to_wlk.build_ffmpeg_command(
                        ffmpeg_bin="ffmpeg",
                        input_source="local.wav",
                        use_audio_worklet=pcm,
                        pacing=pacing,
                    )
                    input_idx = cmd.index("-i")
                    before_input = cmd[:input_idx]
                    self.assertNotIn("-fflags", before_input)
                    self.assertNotIn("-flags", before_input)
                    self.assertNotIn("-probesize", before_input)
                    self.assertNotIn("-analyzeduration", before_input)
                    if pacing:
                        self.assertIn("-re", before_input)
                    else:
                        self.assertNotIn("-re", cmd)


class AsyncUnitTests(unittest.IsolatedAsyncioTestCase):
    """Unit tests for async helpers and resource cleanup."""

    async def test_detect_is_live_cases(self) -> None:
        cases = [
            (0, b"True\n", True),
            (0, b"False\n", False),
            (0, b"NA\n", None),
            (1, b"", None),
        ]
        for returncode, stdout_bytes, expected in cases:
            with self.subTest(returncode=returncode, stdout=stdout_bytes):
                fake_proc = mock.MagicMock()
                fake_proc.returncode = returncode
                fake_proc.communicate = mock.AsyncMock(return_value=(stdout_bytes, b""))

                with mock.patch("asyncio.create_subprocess_exec", return_value=fake_proc):
                    result = await yt_to_wlk.detect_is_live("yt-dlp", "https://example.com/watch?v=1")
                self.assertEqual(result, expected)

    async def test_pipe_fds_closed_when_yt_dlp_spawn_fails(self) -> None:
        closed_fds: list[int] = []

        class _FakeWs:
            async def recv(self) -> str:
                return json.dumps({"type": "config", "useAudioWorklet": True})

            async def close(self) -> None:
                return None

        @contextlib.asynccontextmanager
        async def _fake_connect(*args: object, **kwargs: object):
            yield _FakeWs()

        args = yt_to_wlk.parse_args(["https://example.com/live", "--pacing", "off"])

        with (
            mock.patch.object(yt_to_wlk, "resolve_binary", side_effect=lambda name: name),
            mock.patch("websockets.connect", side_effect=_fake_connect),
            mock.patch("os.pipe", return_value=(111, 222)),
            mock.patch("os.close", side_effect=lambda fd: closed_fds.append(fd)),
            mock.patch("asyncio.create_subprocess_exec", side_effect=OSError("spawn failed")),
        ):
            rc = await yt_to_wlk.run_pipeline(args)

        self.assertEqual(rc, 1)
        self.assertEqual(sorted(closed_fds), [111, 222])


class EndToEndMockServerTests(unittest.IsolatedAsyncioTestCase):
    """Run yt_to_wlk.py CLI end-to-end against local mock WebSocket /asr servers."""

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmpdir = tempfile.TemporaryDirectory()
        cls.tmp_path = Path(cls._tmpdir.name)
        cls.sample_wav = cls.tmp_path / "sample.wav"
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
                "sine=frequency=440:duration=0.5",
                "-ar",
                "16000",
                "-ac",
                "1",
                str(cls.sample_wav),
            ],
            check=True,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmpdir.cleanup()

    async def _run_cli(self, *cli_args: str) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(PROJECT_ROOT / "yt_to_wlk.py"),
            *cli_args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=15.0)
        return (
            proc.returncode or 0,
            stdout_b.decode("utf-8", errors="replace"),
            stderr_b.decode("utf-8", errors="replace"),
        )

    async def test_pcm_mode_e2e(self) -> None:
        received_chunks: list[bytes] = []
        received_eof = False
        query_paths: list[str] = []

        async def handler(websocket: websockets.ServerConnection) -> None:
            nonlocal received_eof
            query_paths.append(websocket.request.path if websocket.request else "")
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                        "context": {"supported": False, "backend": "qwen3-streaming"},
                    }
                )
            )
            await websocket.send(
                json.dumps(
                    {
                        "type": "snapshot",
                        "seq": 1,
                        "status": "active_transcription",
                        "lines": [
                            {"speaker": 1, "text": "테스트 음성", "start": "0:00:00", "end": "0:00:00.5"},
                        ],
                        "buffer_transcription": "대기",
                    }
                )
            )
            async for message in websocket:
                if isinstance(message, bytes):
                    if message == b"":
                        received_eof = True
                        await websocket.send(
                            json.dumps(
                                {
                                    "type": "diff",
                                    "seq": 2,
                                    "status": "active_transcription",
                                    "n_lines": 2,
                                    "new_lines": [
                                        {
                                            "speaker": 2,
                                            "text": "완료되었습니다.",
                                            "start": "0:00:00.5",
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
                    received_chunks.append(message)

        out_file = self.tmp_path / "pcm_transcript.txt"
        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rc, stdout, stderr = await self._run_cli(
                "--audio-file",
                str(self.sample_wav),
                "--ws-url",
                f"ws://127.0.0.1:{port}/asr",
                "--pacing",
                "off",
                "--language",
                "ko",
                "--timestamp",
                "stream",
                "--out",
                str(out_file),
            )

        self.assertEqual(rc, 0, msg=f"stderr={stderr}")
        self.assertTrue(received_eof)
        total_pcm_bytes = sum(len(c) for c in received_chunks)
        self.assertGreater(total_pcm_bytes, 0)
        # 0.5s of 16kHz mono s16le is ~16000 bytes.
        self.assertGreaterEqual(total_pcm_bytes, 8000)
        self.assertIn("mode=diff", query_paths[0])
        self.assertIn("language=ko", query_paths[0])
        self.assertNotIn("context=", query_paths[0])
        self.assertIn("[0:00:00] 테스트 음성", stdout)
        self.assertIn("[0:00:00.5] [S2] 완료되었습니다.", stdout)
        self.assertEqual(
            out_file.read_text(encoding="utf-8").splitlines(),
            [
                "[0:00:00 -> 0:00:00.5] 테스트 음성",
                "[0:00:00.5 -> 0:00:01] [S2] 완료되었습니다.",
            ],
        )

    async def test_webm_opus_fallback_e2e(self) -> None:
        received_chunks: list[bytes] = []
        received_eof = False

        async def handler(websocket: websockets.ServerConnection) -> None:
            nonlocal received_eof
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": False,
                        "mode": "diff",
                    }
                )
            )
            async for message in websocket:
                if isinstance(message, bytes):
                    if message == b"":
                        received_eof = True
                        await websocket.send(
                            json.dumps(
                                {
                                    "type": "snapshot",
                                    "seq": 1,
                                    "status": "active_transcription",
                                    "lines": [
                                        {"speaker": 1, "text": "WebM 확인", "start": "0:00:00", "end": "0:00:00.5"}
                                    ],
                                    "buffer_transcription": "",
                                }
                            )
                        )
                        await websocket.send(json.dumps({"type": "ready_to_stop"}))
                        await websocket.close(code=1000)
                        break
                    received_chunks.append(message)

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rc, stdout, stderr = await self._run_cli(
                "--audio-file",
                str(self.sample_wav),
                "--ws-url",
                f"ws://127.0.0.1:{port}/asr",
                "--pacing",
                "off",
            )

        self.assertEqual(rc, 0, msg=f"stderr={stderr}")
        self.assertTrue(received_eof)
        payload = b"".join(received_chunks)
        self.assertGreater(len(payload), 0)
        # WebM/EBML magic header
        self.assertIn(b"\x1a\x45\xdf\xa3", payload)
        self.assertRegex(stdout, r"^\[\d{2}:\d{2}:\d{2}\] WebM 확인$")

    async def test_ffmpeg_failure_returns_nonzero_even_on_ready_to_stop(self) -> None:
        bad_audio = self.tmp_path / "corrupt.wav"
        bad_audio.write_text("not a valid audio stream", encoding="utf-8")

        async def handler(websocket: websockets.ServerConnection) -> None:
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                    }
                )
            )
            async for message in websocket:
                if isinstance(message, bytes) and message == b"":
                    await websocket.send(json.dumps({"type": "ready_to_stop"}))
                    await websocket.close(code=1000)
                    break

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rc, _stdout, stderr = await self._run_cli(
                "--audio-file",
                str(bad_audio),
                "--ws-url",
                f"ws://127.0.0.1:{port}/asr",
                "--pacing",
                "off",
            )

        self.assertNotEqual(rc, 0)
        self.assertIn("[ffmpeg]", stderr)

    async def test_second_sigint_force_aborts_immediately(self) -> None:
        long_wav = self.tmp_path / "long_sample.wav"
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
                "sine=frequency=440:duration=5.0",
                "-ar",
                "16000",
                "-ac",
                "1",
                str(long_wav),
            ],
            check=True,
        )

        got_chunk = asyncio.Event()
        got_eof = asyncio.Event()
        release_server = asyncio.Event()

        async def handler(websocket: websockets.ServerConnection) -> None:
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                    }
                )
            )
            try:
                async for message in websocket:
                    if isinstance(message, bytes):
                        if message == b"":
                            got_eof.set()
                            # Intentionally stall and never send ready_to_stop.
                            await release_server.wait()
                            break
                        got_chunk.set()
            except websockets.ConnectionClosed:
                pass

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                str(PROJECT_ROOT / "yt_to_wlk.py"),
                "--audio-file",
                str(long_wav),
                "--ws-url",
                f"ws://127.0.0.1:{port}/asr",
                "--pacing",
                "on",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                await asyncio.wait_for(got_chunk.wait(), timeout=5.0)
                proc.send_signal(signal.SIGINT)
                await asyncio.wait_for(got_eof.wait(), timeout=5.0)

                t0 = time.monotonic()
                proc.send_signal(signal.SIGINT)
                await asyncio.wait_for(proc.wait(), timeout=2.0)
                elapsed = time.monotonic() - t0
            finally:
                release_server.set()
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()

        self.assertEqual(proc.returncode, 130)
        self.assertLess(elapsed, 2.0)

    async def test_max_duration_intended_stop_returns_zero(self) -> None:
        long_wav = self.tmp_path / "max_dur_sample.wav"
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
                "sine=frequency=440:duration=5.0",
                "-ar",
                "16000",
                "-ac",
                "1",
                str(long_wav),
            ],
            check=True,
        )

        async def handler(websocket: websockets.ServerConnection) -> None:
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                    }
                )
            )
            async for message in websocket:
                if isinstance(message, bytes) and message == b"":
                    await websocket.send(json.dumps({"type": "ready_to_stop"}))
                    await websocket.close(code=1000)
                    break

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rc, _stdout, stderr = await self._run_cli(
                "--audio-file",
                str(long_wav),
                "--ws-url",
                f"ws://127.0.0.1:{port}/asr",
                "--pacing",
                "on",
                "--max-duration",
                "0.3",
            )

        self.assertEqual(rc, 0, msg=f"stderr={stderr}")
        self.assertNotIn("[ffmpeg]", stderr)

    async def test_ytn_cumulative_line_no_duplicates_e2e(self) -> None:
        async def handler(websocket: websockets.ServerConnection) -> None:
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                    }
                )
            )
            await websocket.send(
                json.dumps(
                    {
                        "type": "snapshot",
                        "seq": 1,
                        "status": "active_transcription",
                        "lines": [
                            {
                                "speaker": 1,
                                "text": "더욱 커질 것으로 보입니다.",
                                "start": "0:00:00",
                                "end": "0:00:02",
                            }
                        ],
                        "buffer_transcription": "당장",
                    }
                )
            )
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
                                "text": "더욱 커질 것으로 보입니다. 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데",
                                "start": "0:00:00",
                                "end": "0:00:05",
                            }
                        ],
                        "buffer_transcription": "YTN",
                    }
                )
            )
            await websocket.send(
                json.dumps(
                    {
                        "type": "diff",
                        "seq": 3,
                        "status": "active_transcription",
                        "n_lines": 1,
                        "new_lines": [
                            {
                                "speaker": 1,
                                "text": "더욱 커질 것으로 보입니다. 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다.",
                                "start": "0:00:00",
                                "end": "0:00:08",
                            }
                        ],
                        "buffer_transcription": "",
                    }
                )
            )
            async for message in websocket:
                if isinstance(message, bytes) and message == b"":
                    await websocket.send(
                        json.dumps(
                            {
                                "type": "diff",
                                "seq": 4,
                                "status": "active_transcription",
                                "n_lines": 1,
                                "new_lines": [
                                    {
                                        "speaker": 1,
                                        "text": "더욱 커질 것으로 보입니다. 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다. 마지막 멘트",
                                        "start": "0:00:00",
                                        "end": "0:00:10",
                                    }
                                ],
                                "buffer_transcription": "",
                            }
                        )
                    )
                    await websocket.send(json.dumps({"type": "ready_to_stop"}))
                    await websocket.close(code=1000)
                    break

        out_file = self.tmp_path / "ytn_cumulative.txt"
        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            rc, stdout, stderr = await self._run_cli(
                "--audio-file",
                str(self.sample_wav),
                "--ws-url",
                f"ws://127.0.0.1:{port}/asr",
                "--pacing",
                "off",
                "--timestamp",
                "stream",
                "--out",
                str(out_file),
            )

        self.assertEqual(rc, 0, msg=f"stderr={stderr}")
        stdout_lines = stdout.splitlines()
        out_lines = out_file.read_text(encoding="utf-8").splitlines()
        self.assertEqual(
            stdout_lines,
            [
                "[0:00:00] 더욱 커질 것으로 보입니다.",
                "[0:00:00] 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다.",
                "[0:00:00] 마지막 멘트",
            ],
        )
        self.assertEqual(stdout_lines.count("[0:00:00] 더욱 커질 것으로 보입니다."), 1)
        self.assertEqual(
            sum("더욱 커질 것으로 보입니다." in line for line in out_lines),
            1,
        )
        self.assertEqual(
            out_lines,
            [
                "[0:00:00 -> 0:00:02] 더욱 커질 것으로 보입니다.",
                "[0:00:00 -> 0:00:08] 당장 다음 주 젠슨 황에 대한 의회 청문회가 열리는데 YTN 박영진입니다.",
                "[0:00:00 -> 0:00:10] 마지막 멘트",
            ],
        )

    async def test_timestamp_modes_e2e_cli_and_deterministic_wall(self) -> None:
        async def handler(websocket: websockets.ServerConnection) -> None:
            await websocket.send(
                json.dumps(
                    {
                        "type": "config",
                        "useAudioWorklet": True,
                        "mode": "diff",
                    }
                )
            )
            await websocket.send(
                json.dumps(
                    {
                        "type": "snapshot",
                        "seq": 1,
                        "status": "active_transcription",
                        "lines": [
                            {
                                "speaker": 1,
                                "text": "첫 번째 문장입니다.",
                                "start": "0:00:01.00",
                                "end": "0:00:02.50",
                            },
                            {
                                "speaker": 2,
                                "text": "두 번째 문장입니다.",
                                "start": "0:00:02.50",
                                "end": "0:00:04.00",
                            },
                        ],
                        "buffer_transcription": "",
                    }
                )
            )
            async for message in websocket:
                if isinstance(message, bytes) and message == b"":
                    await websocket.send(json.dumps({"type": "ready_to_stop"}))
                    await websocket.close(code=1000)
                    break

        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            ws_url = f"ws://127.0.0.1:{port}/asr"

            # 1. --timestamp wall (CLI subprocess)
            wall_out = self.tmp_path / "ts_wall.txt"
            rc, stdout, stderr = await self._run_cli(
                "--audio-file",
                str(self.sample_wav),
                "--ws-url",
                ws_url,
                "--pacing",
                "off",
                "--timestamp",
                "wall",
                "--out",
                str(wall_out),
            )
            self.assertEqual(rc, 0, msg=f"stderr={stderr}")
            wall_stdout_lines = stdout.splitlines()
            wall_file_lines = wall_out.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(wall_stdout_lines), 2)
            self.assertRegex(wall_stdout_lines[0], r"^\[\d{2}:\d{2}:\d{2}\] 첫 번째 문장입니다\.$")
            self.assertRegex(wall_stdout_lines[1], r"^\[\d{2}:\d{2}:\d{2}\] \[S2\] 두 번째 문장입니다\.$")
            self.assertEqual(wall_file_lines, wall_stdout_lines)

            # 2. Deterministic fixed-clock wall verification via run_pipeline
            wall_det_out = self.tmp_path / "ts_wall_det.txt"
            det_stdout = StringIO()
            args_wall = yt_to_wlk.parse_args(
                [
                    "--audio-file",
                    str(self.sample_wav),
                    "--ws-url",
                    ws_url,
                    "--pacing",
                    "off",
                    "--timestamp",
                    "wall",
                    "--out",
                    str(wall_det_out),
                ]
            )
            with contextlib.redirect_stdout(det_stdout):
                rc = await yt_to_wlk.run_pipeline(
                    args_wall,
                    now_fn=lambda: datetime(2026, 11, 27, 12, 35, 18),
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                det_stdout.getvalue().splitlines(),
                [
                    "[12:35:18] 첫 번째 문장입니다.",
                    "[12:35:18] [S2] 두 번째 문장입니다.",
                ],
            )
            self.assertEqual(
                wall_det_out.read_text(encoding="utf-8").splitlines(),
                [
                    "[12:35:18] 첫 번째 문장입니다.",
                    "[12:35:18] [S2] 두 번째 문장입니다.",
                ],
            )

            # 3. --timestamp stream (CLI subprocess)
            stream_out = self.tmp_path / "ts_stream.txt"
            rc, stdout, stderr = await self._run_cli(
                "--audio-file",
                str(self.sample_wav),
                "--ws-url",
                ws_url,
                "--pacing",
                "off",
                "--timestamp",
                "stream",
                "--out",
                str(stream_out),
            )
            self.assertEqual(rc, 0, msg=f"stderr={stderr}")
            self.assertEqual(
                stdout.splitlines(),
                [
                    "[0:00:01.00] 첫 번째 문장입니다.",
                    "[0:00:02.50] [S2] 두 번째 문장입니다.",
                ],
            )
            self.assertEqual(
                stream_out.read_text(encoding="utf-8").splitlines(),
                [
                    "[0:00:01.00 -> 0:00:02.50] 첫 번째 문장입니다.",
                    "[0:00:02.50 -> 0:00:04.00] [S2] 두 번째 문장입니다.",
                ],
            )

            # 4. --timestamp none (CLI subprocess)
            none_out = self.tmp_path / "ts_none.txt"
            rc, stdout, stderr = await self._run_cli(
                "--audio-file",
                str(self.sample_wav),
                "--ws-url",
                ws_url,
                "--pacing",
                "off",
                "--timestamp",
                "none",
                "--out",
                str(none_out),
            )
            self.assertEqual(rc, 0, msg=f"stderr={stderr}")
            self.assertEqual(
                stdout.splitlines(),
                [
                    "첫 번째 문장입니다.",
                    "[S2] 두 번째 문장입니다.",
                ],
            )
            self.assertEqual(
                none_out.read_text(encoding="utf-8").splitlines(),
                [
                    "첫 번째 문장입니다.",
                    "[S2] 두 번째 문장입니다.",
                ],
            )


class FfmpegContainerProbingTests(unittest.TestCase):
    """Verify build_ffmpeg_command decodes pipe:0 containers and short local WAVs."""

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmpdir = tempfile.TemporaryDirectory()
        cls.tmp_path = Path(cls._tmpdir.name)
        cls.ffmpeg = yt_to_wlk.resolve_binary("ffmpeg")

        cls.samples: dict[str, Path] = {}
        specs = {
            "wav_05s": [
                "-f", "lavfi", "-i", "sine=frequency=440:duration=0.5",
                "-ar", "16000", "-ac", "1", "sample.wav",
            ],
            "webm_opus": [
                "-f", "lavfi", "-i", "sine=frequency=440:duration=1.0",
                "-c:a", "libopus", "-f", "webm", "sample.webm",
            ],
            "mpegts_aac": [
                "-f", "lavfi", "-i", "sine=frequency=440:duration=1.0",
                "-c:a", "aac", "-f", "mpegts", "sample.ts",
            ],
            "mpegts_av": [
                "-f", "lavfi", "-i", "testsrc=size=320x240:rate=30:duration=1.0",
                "-f", "lavfi", "-i", "sine=frequency=440:duration=1.0",
                "-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac",
                "-f", "mpegts", "sample_av.ts",
            ],
            "matroska_aac": [
                "-f", "lavfi", "-i", "sine=frequency=440:duration=1.0",
                "-c:a", "aac", "-f", "matroska", "sample.mkv",
            ],
            "m4a_frag_aac": [
                "-f", "lavfi", "-i", "sine=frequency=440:duration=1.0",
                "-c:a", "aac", "-movflags", "frag_keyframe+empty_moov",
                "-f", "mp4", "sample.m4a",
            ],
        }
        for key, args in specs.items():
            out_path = cls.tmp_path / args[-1]
            subprocess.run(
                [cls.ffmpeg, "-y", "-hide_banner", "-loglevel", "error", *args[:-1], str(out_path)],
                check=True,
            )
            cls.samples[key] = out_path

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmpdir.cleanup()

    def test_pipe_containers_and_short_wav_produce_pcm_bytes(self) -> None:
        pipe_containers = ("webm_opus", "mpegts_aac", "mpegts_av", "matroska_aac", "m4a_frag_aac")
        for key in pipe_containers:
            with self.subTest(container=key):
                cmd = yt_to_wlk.build_ffmpeg_command(
                    ffmpeg_bin=self.ffmpeg,
                    input_source="pipe:0",
                    use_audio_worklet=True,
                    pacing=False,
                )
                res = subprocess.run(
                    cmd,
                    input=self.samples[key].read_bytes(),
                    capture_output=True,
                    timeout=15,
                )
                self.assertEqual(
                    res.returncode,
                    0,
                    msg=f"{key} stderr={res.stderr.decode('utf-8', errors='replace')}",
                )
                # 1.0s at 16kHz s16le mono is ~32000 bytes; ensure full stream decoded without dropping.
                self.assertGreaterEqual(len(res.stdout), 24000, msg=f"{key} emitted {len(res.stdout)}B")

        with self.subTest(container="wav_05s_file"):
            cmd = yt_to_wlk.build_ffmpeg_command(
                ffmpeg_bin=self.ffmpeg,
                input_source=str(self.samples["wav_05s"]),
                use_audio_worklet=True,
                pacing=False,
            )
            res = subprocess.run(cmd, capture_output=True, timeout=15)
            self.assertEqual(res.returncode, 0, msg=res.stderr.decode("utf-8", errors="replace"))
            self.assertEqual(len(res.stdout), 16000)


if __name__ == "__main__":
    unittest.main()

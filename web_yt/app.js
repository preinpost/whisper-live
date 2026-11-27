(() => {
  "use strict";

  const DEFAULT_YOUTUBE_URL = "https://www.youtube.com/@ytnnews24/live";

  const STORAGE_KEYS = {
    keywords: "yt_wlk_keywords",
    wsUrl: "yt_wlk_ws_url",
    pacing: "yt_wlk_pacing",
    language: "yt_wlk_language",
    cookies: "yt_wlk_cookies",
  };

  const STATUS_LABELS = {
    idle: "대기",
    connecting: "연결 중",
    streaming: "전사 중",
    stopping: "중지 중",
    error: "오류",
  };

  const els = {
    statusBadge: document.getElementById("statusBadge"),
    statusText: document.getElementById("statusText"),
    streamTypeBadge: document.getElementById("streamTypeBadge"),
    readonlyBadge: document.getElementById("readonlyBadge"),
    elapsedTimer: document.getElementById("elapsedTimer"),
    lineCount: document.getElementById("lineCount"),
    wsConnText: document.getElementById("wsConnText"),
    copyBtn: document.getElementById("copyBtn"),
    clearBtn: document.getElementById("clearBtn"),
    streamForm: document.getElementById("streamForm"),
    urlInput: document.getElementById("urlInput"),
    ytnPresetBtn: document.getElementById("ytnPresetBtn"),
    toggleStreamBtn: document.getElementById("toggleStreamBtn"),
    advancedToggleBtn: document.getElementById("advancedToggleBtn"),
    advancedPanel: document.getElementById("advancedPanel"),
    wsUrlInput: document.getElementById("wsUrlInput"),
    pacingSelect: document.getElementById("pacingSelect"),
    languageInput: document.getElementById("languageInput"),
    cookiesInput: document.getElementById("cookiesInput"),
    keywordInput: document.getElementById("keywordInput"),
    keywordMatchCount: document.getElementById("keywordMatchCount"),
    errorBanner: document.getElementById("errorBanner"),
    errorText: document.getElementById("errorText"),
    errorCloseBtn: document.getElementById("errorCloseBtn"),
    transcriptFeed: document.getElementById("transcriptFeed"),
    emptyState: document.getElementById("emptyState"),
    emptyDesc: document.getElementById("emptyDesc"),
    linesList: document.getElementById("linesList"),
    jumpLatestBtn: document.getElementById("jumpLatestBtn"),
    liveBar: document.getElementById("liveBar"),
    livePulse: document.getElementById("livePulse"),
    partialText: document.getElementById("partialText"),
  };

  const appState = {
    status: "idle",
    demo: false,
    readonly: false,
    url: "",
    wsUrl: "",
    isLive: null,
    startedAt: null,
    error: null,
    lines: [],
    partial: "",
    keywords: [],
    autoScroll: true,
    ws: null,
    reconnectDelayMs: 500,
    reconnectTimer: null,
    timerInterval: null,
  };

  let hasAttemptedAutoStart = false;

  function safeStorageGet(key) {
    try {
      return window.localStorage.getItem(key) || "";
    } catch (_err) {
      return "";
    }
  }

  function safeStorageSet(key, value) {
    try {
      window.localStorage.setItem(key, value);
    } catch (_err) {
      // Ignore storage quota / privacy mode errors.
    }
  }

  function parseKeywords(raw) {
    return raw
      .split(",")
      .map((item) => item.trim())
      .filter((item) => item.length > 0);
  }

  function formatDuration(totalSec) {
    const sec = Math.max(0, Math.floor(totalSec));
    const hours = Math.floor(sec / 3600);
    const mins = Math.floor((sec % 3600) / 60);
    const secs = sec % 60;
    const mm = String(mins).padStart(2, "0");
    const ss = String(secs).padStart(2, "0");
    if (hours > 0) {
      return `${String(hours).padStart(2, "0")}:${mm}:${ss}`;
    }
    return `${mm}:${ss}`;
  }

  function escapeRegExp(str) {
    return str.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  }

  function buildHighlightedFragment(text, keywords) {
    const frag = document.createDocumentFragment();
    if (!keywords.length) {
      frag.appendChild(document.createTextNode(text));
      return { fragment: frag, matched: false };
    }
    const sorted = [...keywords].sort((a, b) => b.length - a.length);
    const regex = new RegExp(`(${sorted.map(escapeRegExp).join("|")})`, "gi");
    let lastIndex = 0;
    let matched = false;
    let match;
    while ((match = regex.exec(text)) !== null) {
      matched = true;
      if (match.index > lastIndex) {
        frag.appendChild(document.createTextNode(text.slice(lastIndex, match.index)));
      }
      const mark = document.createElement("mark");
      mark.className = "kw-mark";
      mark.textContent = match[0];
      frag.appendChild(mark);
      lastIndex = regex.lastIndex;
    }
    if (lastIndex < text.length) {
      frag.appendChild(document.createTextNode(text.slice(lastIndex)));
    }
    return { fragment: frag, matched };
  }

  function createLineElement(line) {
    const li = document.createElement("li");
    li.className = "line-card";
    li.dataset.lineId = String(line.id);

    const timeEl = document.createElement("span");
    timeEl.className = "line-time";
    timeEl.textContent = `[${line.wall_time || "00:00:00"}]`;

    const bodyEl = document.createElement("div");
    bodyEl.className = "line-body";

    const speaker = Number(line.speaker || 1);
    if (speaker > 1) {
      const spTag = document.createElement("span");
      spTag.className = "speaker-tag";
      spTag.textContent = `S${speaker}`;
      bodyEl.appendChild(spTag);
    }

    const { fragment, matched } = buildHighlightedFragment(String(line.text || ""), appState.keywords);
    bodyEl.appendChild(fragment);
    if (matched) {
      li.classList.add("is-matched");
    }

    li.appendChild(timeEl);
    li.appendChild(bodyEl);
    return { element: li, matched };
  }

  function updateKeywordMatchBadge() {
    if (!appState.keywords.length) {
      els.keywordMatchCount.hidden = true;
      return;
    }
    const cards = els.linesList.querySelectorAll(".line-card.is-matched");
    els.keywordMatchCount.hidden = false;
    els.keywordMatchCount.textContent = `매칭 ${cards.length}건`;
  }

  function renderAllLines() {
    els.linesList.textContent = "";
    const frag = document.createDocumentFragment();
    for (const line of appState.lines) {
      const { element } = createLineElement(line);
      frag.appendChild(element);
    }
    els.linesList.appendChild(frag);
    els.emptyState.hidden = appState.lines.length > 0;
    els.lineCount.textContent = `${appState.lines.length}문장`;
    updateKeywordMatchBadge();
    if (appState.autoScroll) {
      scrollToBottom();
    }
  }

  function appendLine(line) {
    const exists = appState.lines.some((item) => item.id === line.id);
    if (exists) {
      return;
    }
    appState.lines.push(line);
    const { element } = createLineElement(line);
    els.linesList.appendChild(element);
    els.emptyState.hidden = true;
    els.lineCount.textContent = `${appState.lines.length}문장`;
    updateKeywordMatchBadge();
    if (appState.autoScroll) {
      scrollToBottom();
    }
  }

  function scrollToBottom() {
    els.transcriptFeed.scrollTop = els.transcriptFeed.scrollHeight;
    els.jumpLatestBtn.hidden = true;
  }

  function updateScrollState() {
    const el = els.transcriptFeed;
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    const atBottom = distanceFromBottom <= 48;
    appState.autoScroll = atBottom;
    els.jumpLatestBtn.hidden = atBottom || appState.lines.length === 0;
  }

  function renderPartial() {
    const text = (appState.partial || "").trim();
    const isLiveActive = Boolean(text) || appState.status === "streaming";
    if (els.liveBar) {
      els.liveBar.classList.toggle("is-active", isLiveActive);
      els.liveBar.classList.toggle("has-partial", Boolean(text));
    }
    if (text) {
      els.partialText.textContent = `~ ${text}`;
      els.partialText.classList.remove("partial-empty");
      els.livePulse.classList.add("active");
    } else {
      els.partialText.textContent =
        appState.status === "streaming" ? "음성 수신 대기 중..." : "음성 인식 대기 중...";
      els.partialText.classList.add("partial-empty");
      els.livePulse.classList.toggle("active", appState.status === "streaming");
    }
  }

  function updateTimer() {
    if (appState.startedAt && (appState.status === "streaming" || appState.status === "stopping")) {
      const elapsed = Date.now() / 1000 - appState.startedAt;
      els.elapsedTimer.textContent = formatDuration(elapsed);
    } else {
      els.elapsedTimer.textContent = "00:00";
    }
  }

  function renderStatus() {
    const status = appState.status || "idle";
    els.statusBadge.className = `status-badge status-${status}`;
    els.statusText.textContent = STATUS_LABELS[status] || status;

    if (appState.isLive === true) {
      els.streamTypeBadge.hidden = false;
      els.streamTypeBadge.textContent = "LIVE";
      els.streamTypeBadge.classList.remove("is-vod");
    } else if (appState.isLive === false && appState.url) {
      els.streamTypeBadge.hidden = false;
      els.streamTypeBadge.textContent = "VOD";
      els.streamTypeBadge.classList.add("is-vod");
    } else {
      els.streamTypeBadge.hidden = true;
    }

    const isActive = status === "connecting" || status === "streaming" || status === "stopping";
    if (isActive) {
      els.toggleStreamBtn.dataset.mode = "stop";
      els.toggleStreamBtn.textContent = status === "stopping" ? "중지 중..." : "중지";
      els.toggleStreamBtn.classList.remove("btn-primary");
      els.toggleStreamBtn.classList.add("btn-danger");
      els.toggleStreamBtn.disabled = status === "stopping";
    } else {
      els.toggleStreamBtn.dataset.mode = "start";
      els.toggleStreamBtn.textContent = "시작";
      els.toggleStreamBtn.classList.remove("btn-danger");
      els.toggleStreamBtn.classList.add("btn-primary");
      els.toggleStreamBtn.disabled = false;
    }

    if (appState.error) {
      els.errorText.textContent = appState.error;
      els.errorBanner.hidden = false;
    } else {
      els.errorBanner.hidden = true;
    }

    updateTimer();
    renderPartial();
  }

  function renderReadonlyMode() {
    const isReadonly = Boolean(appState.readonly);
    if (document.body) {
      document.body.classList.toggle("is-readonly", isReadonly);
    }
    if (els.readonlyBadge) {
      els.readonlyBadge.hidden = !isReadonly;
    }
    if (els.clearBtn) {
      els.clearBtn.hidden = isReadonly;
    }
    if (els.streamForm) {
      els.streamForm.hidden = isReadonly;
    }
    if (isReadonly && els.advancedPanel) {
      els.advancedPanel.hidden = true;
      if (els.advancedToggleBtn) {
        els.advancedToggleBtn.setAttribute("aria-expanded", "false");
      }
    }
    if (els.emptyDesc) {
      els.emptyDesc.textContent = isReadonly
        ? "관람 전용 모드입니다. 호스트가 방송 전사를 시작하면 확정된 문장이 실시간으로 표시됩니다."
        : "상단에 YouTube 라이브 또는 VOD 주소를 입력하거나 YTN 24시간 라이브 칩을 누른 뒤 시작 버튼을 눌러 주세요. 확정된 문장은 타임스탬프와 함께 실시간으로 누적됩니다.";
    }
  }

  function isAutoStartDisabledByQuery() {
    const params = new URLSearchParams(window.location.search);
    const val = (params.get("autostart") || "").trim().toLowerCase();
    return val === "0" || val === "false";
  }

  function maybeAutoStart() {
    if (hasAttemptedAutoStart) {
      return;
    }
    hasAttemptedAutoStart = true;

    if (appState.readonly) {
      return;
    }
    if (appState.status !== "idle") {
      return;
    }
    if (appState.demo) {
      return;
    }
    if (isAutoStartDisabledByQuery()) {
      return;
    }
    if (!els.urlInput.value.trim()) {
      return;
    }

    startStream();
  }

  function applySnapshot(snapshot) {
    appState.status = snapshot.status || "idle";
    appState.demo = Boolean(snapshot.demo);
    appState.readonly = Boolean(snapshot.readonly);
    appState.url = snapshot.url || "";
    appState.wsUrl = snapshot.ws_url || "";
    appState.isLive = snapshot.is_live ?? null;
    appState.startedAt = snapshot.started_at ?? null;
    appState.error = snapshot.error || null;
    appState.lines = Array.isArray(snapshot.lines) ? snapshot.lines.slice() : [];
    appState.partial = snapshot.partial || "";

    if (!appState.readonly) {
      if (appState.url) {
        const currentVal = els.urlInput.value.trim();
        const isActive =
          appState.status === "connecting" ||
          appState.status === "streaming" ||
          appState.status === "stopping";
        if (!currentVal || (isActive && currentVal === DEFAULT_YOUTUBE_URL)) {
          els.urlInput.value = appState.url;
        }
      }
      if (appState.wsUrl && !els.wsUrlInput.value) {
        els.wsUrlInput.value = appState.wsUrl;
      }
    }

    renderReadonlyMode();
    renderStatus();
    renderAllLines();
    maybeAutoStart();
  }

  function applyStatusEvent(evt) {
    appState.status = evt.status || "idle";
    if ("url" in evt) appState.url = evt.url || "";
    if ("ws_url" in evt) appState.wsUrl = evt.ws_url || "";
    if ("is_live" in evt) appState.isLive = evt.is_live ?? null;
    if ("started_at" in evt) appState.startedAt = evt.started_at ?? null;
    if ("error" in evt) appState.error = evt.error || null;
    renderStatus();
  }

  function setWsConnState(state, text) {
    els.wsConnText.textContent = text;
    els.wsConnText.className = `ws-conn-pill ${state}`;
  }

  async function fetchState() {
    try {
      const res = await fetch("/api/state", { cache: "no-store" });
      if (!res.ok) return;
      const snapshot = await res.json();
      applySnapshot(snapshot);
    } catch (_err) {
      // Retry via WebSocket reconnect loop.
    }
  }

  function scheduleReconnect() {
    if (appState.reconnectTimer !== null) {
      return;
    }
    const delay = appState.reconnectDelayMs;
    appState.reconnectDelayMs = Math.min(10000, Math.round(appState.reconnectDelayMs * 1.8));
    setWsConnState("reconnecting", "재연결 대기");
    appState.reconnectTimer = window.setTimeout(() => {
      appState.reconnectTimer = null;
      connectEventsWebSocket();
    }, delay);
  }

  function connectEventsWebSocket() {
    if (appState.ws && (appState.ws.readyState === WebSocket.OPEN || appState.ws.readyState === WebSocket.CONNECTING)) {
      return;
    }
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/ws/events`;
    const ws = new WebSocket(wsUrl);
    appState.ws = ws;

    ws.addEventListener("open", () => {
      appState.reconnectDelayMs = 500;
      setWsConnState("connected", "실시간 연결됨");
      fetchState();
    });

    ws.addEventListener("message", (event) => {
      let msg;
      try {
        msg = JSON.parse(event.data);
      } catch (_err) {
        return;
      }
      if (!msg || typeof msg !== "object") return;

      switch (msg.type) {
        case "snapshot":
          applySnapshot(msg);
          break;
        case "status":
          applyStatusEvent(msg);
          break;
        case "line":
          if (msg.line) {
            appendLine(msg.line);
          }
          break;
        case "partial":
          appState.partial = msg.text || "";
          renderPartial();
          break;
        case "error":
          appState.error = msg.error || "스트림 오류가 발생했습니다.";
          renderStatus();
          break;
        case "cleared":
          appState.lines = [];
          appState.partial = "";
          renderAllLines();
          renderPartial();
          break;
        default:
          break;
      }
    });

    ws.addEventListener("close", () => {
      appState.ws = null;
      scheduleReconnect();
    });

    ws.addEventListener("error", () => {
      ws.close();
    });
  }

  async function startStream() {
    if (appState.readonly) {
      return;
    }
    const url = els.urlInput.value.trim();
    if (!url) {
      appState.error = "YouTube URL을 입력해 주세요.";
      renderStatus();
      els.urlInput.focus();
      return;
    }

    appState.error = null;
    els.toggleStreamBtn.disabled = true;

    const payload = {
      url,
      ws_url: els.wsUrlInput.value.trim() || undefined,
      pacing: els.pacingSelect.value || "auto",
      language: els.languageInput.value.trim() || undefined,
      cookies_from_browser: els.cookiesInput.value.trim() || undefined,
    };

    try {
      const res = await fetch("/api/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const data = await res.json();
      if (!res.ok) {
        appState.error = data.detail || "스트림 시작에 실패했습니다.";
        renderStatus();
        return;
      }
      applySnapshot(data);
    } catch (err) {
      appState.error = `요청 오류: ${err && err.message ? err.message : "네트워크 오류"}`;
      renderStatus();
    }
  }

  async function stopStream() {
    if (appState.readonly) {
      return;
    }
    els.toggleStreamBtn.disabled = true;
    try {
      const res = await fetch("/api/stop", { method: "POST" });
      if (res.ok) {
        const data = await res.json();
        applySnapshot(data);
      }
    } catch (err) {
      appState.error = `중지 요청 실패: ${err && err.message ? err.message : "네트워크 오류"}`;
      renderStatus();
    }
  }

  async function clearTranscript() {
    if (appState.readonly) {
      return;
    }
    try {
      const res = await fetch("/api/clear", { method: "POST" });
      if (res.ok) {
        const data = await res.json();
        applySnapshot(data);
      }
    } catch (err) {
      appState.error = `초기화 실패: ${err && err.message ? err.message : "네트워크 오류"}`;
      renderStatus();
    }
  }

  async function copyTranscript() {
    if (!appState.lines.length) {
      return;
    }
    const text = appState.lines
      .map((line) => {
        const speaker = Number(line.speaker || 1);
        const body = speaker > 1 ? `[S${speaker}] ${line.text}` : line.text;
        return `[${line.wall_time || "00:00:00"}] ${body}`;
      })
      .join("\n");

    try {
      await navigator.clipboard.writeText(text);
      const prev = els.copyBtn.textContent;
      els.copyBtn.textContent = "복사됨 ✓";
      window.setTimeout(() => {
        els.copyBtn.textContent = prev;
      }, 1500);
    } catch (_err) {
      appState.error = "클립보드 복사가 차단되었습니다. TXT 저장을 이용해 주세요.";
      renderStatus();
    }
  }

  function initPreferences() {
    const savedKeywords = safeStorageGet(STORAGE_KEYS.keywords);
    if (savedKeywords) {
      els.keywordInput.value = savedKeywords;
      appState.keywords = parseKeywords(savedKeywords);
    }

    const savedWsUrl = safeStorageGet(STORAGE_KEYS.wsUrl);
    if (savedWsUrl) els.wsUrlInput.value = savedWsUrl;

    const savedPacing = safeStorageGet(STORAGE_KEYS.pacing);
    if (savedPacing && ["auto", "on", "off"].includes(savedPacing)) {
      els.pacingSelect.value = savedPacing;
    }

    const savedLang = safeStorageGet(STORAGE_KEYS.language);
    if (savedLang) els.languageInput.value = savedLang;

    const savedCookies = safeStorageGet(STORAGE_KEYS.cookies);
    if (savedCookies) els.cookiesInput.value = savedCookies;
  }

  function bindEvents() {
    els.streamForm.addEventListener("submit", (event) => {
      event.preventDefault();
      if (els.toggleStreamBtn.dataset.mode === "stop") {
        stopStream();
      } else {
        startStream();
      }
    });

    els.ytnPresetBtn.addEventListener("click", () => {
      els.urlInput.value = els.ytnPresetBtn.dataset.url || "";
      els.urlInput.focus();
    });

    els.advancedToggleBtn.addEventListener("click", () => {
      const nextHidden = !els.advancedPanel.hidden;
      els.advancedPanel.hidden = nextHidden;
      els.advancedToggleBtn.setAttribute("aria-expanded", String(!nextHidden));
    });

    els.wsUrlInput.addEventListener("input", () => {
      safeStorageSet(STORAGE_KEYS.wsUrl, els.wsUrlInput.value.trim());
    });
    els.pacingSelect.addEventListener("change", () => {
      safeStorageSet(STORAGE_KEYS.pacing, els.pacingSelect.value);
    });
    els.languageInput.addEventListener("input", () => {
      safeStorageSet(STORAGE_KEYS.language, els.languageInput.value.trim());
    });
    els.cookiesInput.addEventListener("input", () => {
      safeStorageSet(STORAGE_KEYS.cookies, els.cookiesInput.value.trim());
    });

    els.keywordInput.addEventListener("input", () => {
      const raw = els.keywordInput.value;
      safeStorageSet(STORAGE_KEYS.keywords, raw);
      appState.keywords = parseKeywords(raw);
      renderAllLines();
    });

    els.copyBtn.addEventListener("click", copyTranscript);
    els.clearBtn.addEventListener("click", clearTranscript);

    els.errorCloseBtn.addEventListener("click", () => {
      appState.error = null;
      els.errorBanner.hidden = true;
    });

    els.transcriptFeed.addEventListener("scroll", updateScrollState);
    els.jumpLatestBtn.addEventListener("click", () => {
      appState.autoScroll = true;
      scrollToBottom();
    });
  }

  function init() {
    initPreferences();
    bindEvents();
    appState.timerInterval = window.setInterval(updateTimer, 1000);
    fetchState();
    connectEventsWebSocket();
  }

  init();
})();

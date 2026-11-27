# YouTube Live / VOD → WhisperLiveKit 실시간 한국어 전사

YouTube 라이브/VOD 스트림 또는 로컬 오디오 파일에서 `yt-dlp`와 `ffmpeg`로 오디오를 추출해 `WhisperLiveKit` (`/asr`) WebSocket 서버로 실시간 스트리밍·전사하는 CLI 및 웹 뷰어 프로젝트입니다.

## 프로젝트 구성

- [`run_server.sh`](./run_server.sh): `.venv/bin/wlk` ASR 서버 실행 스크립트 (기본 포트 `8001`, `--pcm-input`, `qwen3-streaming`, `TeamUNIVA/qwen3_asr_1.7b_ko`)
- [`yt_to_wlk.py`](./yt_to_wlk.py): YouTube 라이브/VOD 및 로컬 오디오 → `/asr` CLI 실시간 전사 클라이언트
- [`yt_web.py`](./yt_web.py): YouTube 라이브/VOD 실시간 자막 웹 뷰어 서버 (기본 포트 `8002`, 기존 `:8001` WLK 서버에 연결)
- [`run_yt_web.sh`](./run_yt_web.sh): 실시간 자막 웹 뷰어 실행 스크립트
- [`web_yt/`](./web_yt/): 다크 브로드캐스트 스타일 실시간 자막·키워드 하이라이트 웹 UI (`index.html`, `styles.css`, `app.js`)
- [`requirements.txt`](./requirements.txt): 핵심 Python 패키지 의존성 목록
- [`tests/`](./tests/): CLI 파이프라인·프로토콜 단위/E2E 테스트([`test_yt_to_wlk.py`](./tests/test_yt_to_wlk.py)) 및 웹 뷰어 테스트([`test_yt_web.py`](./tests/test_yt_web.py))

## 설치 및 사전 요구사항

### 1. 시스템 필수 도구
- **Python 3.12+**
- **ffmpeg** (오디오 디코딩 및 16kHz mono PCM / WebM 변환)
  ```bash
  # macOS (Homebrew)
  brew install ffmpeg
  ```
- *(선택)* **Node.js**: JS 구문/자동 시작 로직 테스트 실행 시 필요
- *(선택)* **Tailscale**: 외부 HTTPS 공유(Serve/Funnel) 시 필요

### 2. Python 가상환경 및 패키지 설치
```bash
cd <repo-dir>
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## 사용 방법

### 터미널 1: WhisperLiveKit 서버 실행 (`:8001`)
```bash
cd <repo-dir>
./run_server.sh
```

기본 설정(`127.0.0.1:8001`, `qwen3-streaming`, `TeamUNIVA/qwen3_asr_1.7b_ko`, `ko`)을 환경변수로 변경하거나 백엔드/모델을 교체할 수 있습니다.
```bash
# 포트 변경 및 모델 교체 예시
PORT=8003 MODEL=TeamUNIVA/qwen3_asr_0.6b_ko ./run_server.sh

# Whisper 계열 백엔드로 교체 예시
BACKEND=faster-whisper MODEL=large-v3-turbo LANGUAGE=ko ./run_server.sh
```

### 방법 A: 브라우저 웹 뷰어로 보기 (`yt_web.py` / `run_yt_web.sh`, `:8002`)
터미널 1에 `./run_server.sh` (`ws://127.0.0.1:8001/asr`)가 실행 중인 상태에서, 터미널 2에 웹 뷰어를 실행합니다.
```bash
cd <repo-dir>
./run_yt_web.sh
```

1. 브라우저에서 `http://127.0.0.1:8002`를 엽니다.
2. 서버가 대기(`idle`) 상태이면 기본 프리셋(`YTN 24시간 라이브`) URL로 **접속 시 자동 시작**됩니다. (자동 시작을 끄려면 `?autostart=0` 쿼리를 붙여 접속하세요.)
3. 다른 YouTube 라이브/VOD URL을 입력하거나 고급 설정(WLK WS URL, `-re` 페이싱, 언어, 브라우저 쿠키)을 조정한 뒤 **시작/중지**를 제어할 수 있습니다.
4. 주요 기능:
   - 상단 고정 **실시간 인식 바** + 확정 문장 타임라인 자동 스크롤
   - **키워드 강조**: 쉼표(`,`)로 구분해 입력하면 매칭 문장과 키워드가 하이라이트되며, 설정은 브라우저 `localStorage`에 유지됩니다.
   - **TXT 저장**(`/api/download`) 및 **전체 복사**
5. 포트/WLK 주소 변경 및 데모 모드:
   ```bash
   # 포트 및 WLK 대상 주소 변경
   PORT=8003 WS_URL=ws://127.0.0.1:8001/asr ./run_yt_web.sh

   # WLK 서버 없이 샘플 자막 UI만 미리 보기
   ./run_yt_web.sh --demo
   ```

#### Tailscale Serve / Funnel로 원격·외부 공유 (`--readonly` + `--autostart-url`)
웹 뷰어 프론트엔드는 `https://` 페이지에서 자동으로 `wss://`(`/ws/events`)를 사용합니다.

- **내 Tailnet 기기 전용 공유 (Tailscale Serve)**:
  ```bash
  ./run_yt_web.sh
  # 별도 터미널에서:
  tailscale serve --bg 8002
  ```
- **외부 공개 공유 안전 모드 (Tailscale Funnel)**:
  외부에 공개할 때는 관람자가 스트림 URL을 바꾸거나 중지·초기화하지 못하도록 `--readonly`와 `--autostart-url`을 함께 사용하세요.
  ```bash
  ./run_yt_web.sh --readonly --autostart-url "https://www.youtube.com/@ytnnews24/live"
  # 별도 터미널에서:
  tailscale funnel --bg 8002
  ```
  `--readonly` 모드에서는 `/api/start`, `/api/stop`, `/api/clear`가 `403`으로 차단되고, 제어 UI가 숨겨지며, 내부 `ws_url`과 상세 오류 경로가 외부 응답에서 마스킹됩니다.

### 방법 B: CLI로 직접 전사 (`yt_to_wlk.py`)
터미널 2에서 브라우저 없이 터미널 출력 및 파일 저장만 실행할 수도 있습니다.
```bash
cd <repo-dir>
.venv/bin/python yt_to_wlk.py "https://www.youtube.com/watch?v=VIDEO_ID"
```

#### 주요 CLI 옵션
- `--out PATH`: 확정된 자막을 UTF-8 파일에 실시간 저장 (`--timestamp` 형식 따름)
- `--timestamp {wall,stream,none}`: 자막 앞 타임스탬프 형식 지정 (`wall`: 로컬 시각 `[HH:MM:SS]` 기본값, `stream`: 서버 타임스탬프, `none`: 생략)
- `--cookies-from-browser BROWSER`: 연령/로그인 제한 영상이나 멤버십 스트림용 브라우저 쿠키 전달 (`chrome`, `safari` 등)
- `--max-duration SEC`: 지정한 시간(초)만 스트리밍한 뒤 버퍼를 flush하고 정상 종료
- `--audio-file PATH`: YouTube URL 대신 로컬 오디오/영상 파일 테스트
- `--ws-url URL`: WLK 서버 주소 지정 (기본값 `ws://127.0.0.1:8001/asr`)
- `--pacing {auto,on,off}`: 1x 페이싱(`ffmpeg -re`) 제어 (`auto`는 라이브면 끔, VOD/로컬 파일이면 켬)
- `--language LANG`: 세션 언어 오버라이드 (예: `ko`, `en`)
- `--mode {diff,full}`: 응답 프로토콜 모드 (기본값 `diff`)
- `--verbose`: 연결 설정, 서브프로세스 명령, 서버 상태 로그 출력

예시:
```bash
.venv/bin/python yt_to_wlk.py \
  --cookies-from-browser chrome \
  --max-duration 30 \
  --out ./transcript.txt \
  --verbose \
  "https://www.youtube.com/watch?v=VIDEO_ID"
```

## 테스트 및 문법 검증

```bash
cd <repo-dir>
.venv/bin/python -m unittest discover -s tests -v
bash -n run_server.sh run_yt_web.sh
node --check web_yt/app.js
```

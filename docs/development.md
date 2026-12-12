# 개발과 검증

[프로젝트 소개](../README.md) · [설치와 운영](operations.md) · [공개 배포 점검](public-release-review.md)

저장소 최상위에서 명령을 실행합니다. 테스트에는 합성 이벤트·DBC와 격리된 로컬 서비스를 사용하세요.

| 경로 | 역할 |
| --- | --- |
| `compose/` | 서비스, 수집기 설정, Grafana 대시보드 원본 |
| `scripts/database/` | Greptime 설정·스키마와 Grafana 폴더 초기화 |
| `scripts/telemetry/` | 에이전트 활동 필드와 개인정보 필터 |
| `scripts/analytics/` | AI·로그 집계와 증분 복구 |
| `scripts/storage/` | 백업, 복구, 스토리지 지표와 호스트 안전장치 |
| `scripts/ingest/can/` | 임시 Pi 수신·디코드와 레거시 CAN OTLP 호환 |
| `plugins/` | 에이전트 플러그인과 설치기 |
| `tools/`, `tests/` | 생성, 데모, 회귀 검사와 저장소 실증 |

`scripts`는 Python namespace package입니다. 루트에서 `python -m scripts.<도메인>.<모듈>`로 실행합니다. 컨테이너에서도 같은 구조를 `/app/scripts/`에 마운트합니다.

## 배포 번들 생성

`compose.yaml`은 생성물입니다. 원본을 수정하고 아래 순서로 생성하세요. 원본과 생성물을 함께 반영합니다.

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install PyYAML==6.0.2

python tools/render.py \
  compose/core.yaml compose/database.yaml compose/ingest.yaml \
  compose/grafana.yaml compose/backup.yaml compose/can-receiver.yaml \
  --out compose.yaml

python tools/check_env.py
python -m tests.test_render
python -m tests.test_dashboards
python -m tests.test_grafana_folders

for profile in server backup can-receiver '*'; do
  docker compose --env-file .env.example --profile server --profile "$profile" config --quiet
done
```

프로필 검사는 예제 값으로 Compose 구조를 확인합니다. 런타임 자격 증명과 서비스 연결은 격리 통합 검사에서 확인하세요. Grafana 12.4.0의 `folder.grafana.app/v1beta1`과 고정 폴더 UID를 사용하므로 버전을 바꾸면 실제 provisioning과 쿼리를 확인합니다.

## CI와 회귀 검사

[Compose CI](../.github/workflows/compose.yml)는 운영 비밀 없이 생성물과 프로필, 비밀 탐지, 에이전트·저장소 회귀와 합성 런타임을 검사합니다. 고정 버전 Gitleaks는 현재 파일과 전체 공개 이력을 검사합니다. 아래 Gitleaks 명령은 운영 파일과 실제 자격 증명이 없는 공개 checkout에서만 실행하세요.

```bash
gitleaks dir . --redact=100 --ignore-gitleaks-allow
gitleaks git . --redact=100 --ignore-gitleaks-allow --log-opts="--all --full-history"

python -m tests.test_database
python -m tests.test_trace_privacy
python -m tests.test_activity
python -m tests.test_aggregate_scheduler
python -m tests.test_ai_incremental
python -m tests.test_storage_metrics
python -m tests.test_backup
python -m tests.test_can_backup
python -m tests.test_egress_guard
python -m tests.test_greptime_log_retention
```

증분 집계의 native Flight 검사는 `grpcio==1.84.0`, `pyarrow==25.0.1`, `protobuf==6.33.6`을 사용합니다. 세션이 날짜 경계를 넘거나 이벤트가 늦게 도착하는 경우, 실패 후 sequence fence를 보존하고 재실행한 결과가 전체 재계산과 일치하는지 확인합니다. 복구 경계와 실행 방법은 [AI 증분 집계](ai-incremental.md), 원본 보존 설정은 [OTel 보존](otel-retention.md)을 참고하세요.

### 코딩 에이전트 검증

플러그인을 변경했다면 Node.js 22 이상에서 기존 Node 회귀 suite를 실행합니다.

```bash
npm ci --prefix plugins --ignore-scripts --no-audit --no-fund
node --test tests/test_plugin_*.mjs
# 선택: 실제 Bun 호출자 검사 (신뢰할 수 있는 절대 경로)
DATALAKE_TEST_BUN=/absolute/path/to/bun node --test tests/test_plugin_*.mjs
# 선택: PATH에 없는 실제 Codex CLI로 native 설치 보존 검사
CODEX_BINARY=/absolute/path/to/codex node --test tests/test_plugin_codex.mjs
```

Node suite는 임시 private home/state와 합성 loopback HTTP를 사용합니다. 실제 Codex CLI가 없으면 native 설치 보존 검사가 skip됩니다. skip은 통과가 아니며 이유를 남기세요. 프로세스 소유권·0700/0600 검사는 POSIX/macOS/Linux 경계의 증거이지 Windows 지원 증거가 아닙니다.

모든 JavaScript 어댑터는 직접 HTTP 전송을 사용합니다. `send() === true`는 전체 collector ACK이며, `flush()`는 진행 중 요청만 기다립니다. 영속 outbox·분리 sender·backoff·완료 tombstone·전송 용량 상한은 없습니다. Hermes도 Python 훅에서 직접 전송합니다.

- 합성 loopback 수신으로 실제 OTLP wire identity·숫자 사용량·계층·개인정보 필터를 확인합니다.
- HTTP 거부·partial success·잘못된 응답·보류한 ACK의 timeout을 확인합니다. 실패 이벤트가 다음 동일 훅에서 자동 재전송되지 않아야 합니다.
- OMP·OpenCode의 이벤트 처리는 HTTP를 기다리지 않고, 정상 cleanup은 진행 중 요청을 기다립니다. 단기 Codex·Claude·AGY 훅은 전송 완료나 timeout 뒤 종료합니다.
- 관측 checkpoint·숫자 사용량 baseline과 중복 시도 방지를 확인합니다. checkpoint는 collector 저장 증거가 아닙니다. 기존 큐는 재생·변경하지 않고 새 전송 큐를 만들지 않아야 합니다.
- 메타데이터 checkpoint 잠금의 live owner 보존·죽은 owner 회수·symlink/hardlink 거부를 확인합니다. PID 재사용 fixture는 실제 OS PID 재사용을 강제한 검사가 아닙니다.
- Claude 직접 전송은 최대 4개씩 진행하고, 훅 시작부터 monotonic 3초 HTTP 예산을
  남은 wave에 나눕니다. 설정 timeout이 30초여도 wave 상한을 넘지 않습니다.
  예산 소진으로 시작하지 못한 이벤트에는 attempt receipt를 쓰지 않고 transcript
  checkpoint를 전진시키지 않습니다. 이미 시도한 이벤트는 재전송하지 않습니다.
- Trace privacy 서버는 socket worker 16개·동시 forward 8개로 제한하며 초과 요청은
  503으로 거절합니다. 기존 body 제한·이벤트/link 제거·인증 전달을 유지합니다.
  upstream과 socket의 10초는 I/O timeout이지 전체 요청의 절대 deadline이 아닙니다.
  느린 forward 중 metrics용 worker 여유는 두지만 모든 socket의 slow-client 점유까지
  무응답이 없다고 보장하지 않습니다.

callback/installer fixture와 실제 native host smoke는 별도 gate입니다. 이전 macOS native host smoke에서 ACK 전에 부모가 종료하고 별도 sender가 나중에 전달한 결과는 구 영속 전송 구현의 기록이며 현재 직접 전송의 증거가 아닙니다. 현재 직접 전송의 회귀·loopback 검증도 사용자 설치·재시작, 운영 DB 저장·집계, provider 청구, 모든 native host 경로를 증명하지 않습니다.

Node syntax와 LSP 검사는 구분하세요. LSP가 구성되지 않은 환경에서는 syntax·실행 검사 결과만 보고합니다. 실패·오프라인·강제 종료 시 직접 전송 이벤트는 유실될 수 있고 자동 재시도하지 않습니다. 설치본을 복사하는 Codex·Claude는 재설치하고, 실행 중인 장기 호스트는 정상 재시작·재로딩해야 변경이 적용됩니다. 기존 sender·큐는 소스 갱신으로 종료·이관·삭제하지 않습니다.

성능 수집 변경은 [지원 필드·upstream 핀](../plugins/README.md#성능-필드와-해석)을 기준으로 검사합니다. adapter fixture/실제 loopback, 실제 upstream 바이너리, 실제 provider 호출, 운영 배포는 서로 다른 gate입니다. 과거 직접 전송 suite의 아래 숫자는 이번 성능 기능의 최종 gate 결과가 아닙니다. 새 결과는 실제 실행한 명령·버전·skip·증거와 함께 별도로 기록하세요.

- shared serializer는 finite nonnegative ms·kind·명시 budget 정수, unknown/0, tier provenance를 검사해야 합니다. `ttft_ms`만 있거나 실제 tier를 요청값으로 채운 payload를 허용하지 않습니다.
- collector는 trace와 log의 native projection을 각각 실제 Alloy로 통과시켜 확인합니다. OMP seconds→ms와 native/provider별 timing kind, Claude native 요청 duration·speed/effort, Codex의 same-request duration 부재를 검사하고 임의 시간 조인으로 보충하지 않습니다.
- DB는 fresh·legacy·반복 migration에서 native Claude raw 사용량/ID 열을 포함한 20개 nullable 추가 열을 확인합니다. Grafana는 unknown을 0으로 채우지 않고 reported usage와 양의 명시 request duration으로만 request-total throughput을 계산해야 합니다.
- Claude interactive hook fixture는 stable prompt_id·turn/message ID·non-final batch 0만 인정하고 final-only CLI/SDK, 자동 prompt의 human-origin 오인, ambiguous correlation을 배제합니다. OpenCode ephemeral delta와 `step.streamed`/tool settle 분리, Hermes usage 없는 latency, AGY invocation-only/no estimated tokens도 검사합니다.

사용자 프로필에 설치하거나 native 사용량 소유권을 자동 변경하지 마세요. Claude display 훅과 AGY invocation 훅은 승인 후 재설치·재로딩해야 하며 서버 schema/collector/Grafana는 별도 배포 승인 대상입니다. 이 문서 변경으로 최종 성능 gate·live provider·운영 연결이 통과한 것은 아닙니다.

직접 전송 전환의 최종 macOS 검증은 실제 Codex CLI를 지정한 `node --test --test-concurrency=1 tests/test_plugin_*.mjs`에서 **84개 통과, 실패·skip 0개**였습니다. 별도 실행한 실제 adapter loopback smoke는 Codex·Claude·AGY 수신, OpenCode 비차단 전송·318ms timeout 종료, Hermes 중복 억제·실패 단일 시도를 확인했습니다. 운영 수집기로 보내거나 사용자 설치본을 갱신하지 않았습니다.

이번 성능 수집에서는 실제 OMP 18.11.0을 격리 scratch home에서 실행하고 OpenAI Responses SSE adapter를 합성 로컬 공급자에 연결해 plugin→실제 Alloy→Greptime 경로의 reported usage·TTFT·첫 text·provider duration·wire 요청 tier/effort를 확인했습니다. 이는 실제 upstream 바이너리와 합성 공급자의 로컬 증거이며 유료 vendor/model 성능, 운영 연결, live profile 설치 또는 전체 최종 gate 통과를 뜻하지 않습니다.

실제 Claude Code 2.1.289도 scratch CLI·합성 loopback Anthropic SSE·지속된 `source=native` 설치본으로 실행해 native `claude_code.llm_request`의 TTFT·first content·logical duration·요청 speed/effort·실제 harness version·reported usage가 Alloy를 통과하는 것을 확인했습니다. headless final-only display에는 상호작용 latency가 생기지 않는 것이 정상입니다. OpenCode2·AGY는 실제 adapter 이벤트/HTTP 검사이며 native 공급자 세션 검증이 아닙니다.

실제 Codex 0.160.0 `exec`도 격리 `CODEX_HOME`·합성 loopback Responses로 실행해 native OTLP→Alloy→Greptime의 reported input/output·cache·TTFT·effort를 확인했습니다. 이 native 경로는 input/output을 숫자 문자열로 보낼 수 있어 collector가 검증 후 정규화합니다. 비어 있는 generic completion은 rich completion과 시간 조인하지 않으며, 성능 화면에서 관측값 없는 행으로 제외합니다. 시험의 요청 fast 설정은 custom-model metadata 제약으로 거부되어 wire/native tier 모두 없었으므로 fast 실제 처리나 tier 수집 성공을 주장하지 않습니다. 이 결과도 유료 공급자·운영 검증이 아닙니다.

Hermes 플러그인을 변경했다면 별도 Python 테스트도 실행합니다. 이번 로컬 성능 수집 검증에서는 **core 21개와 native 3개가 통과**했습니다. native 검사는 핀된 `f42f579c` 소스와 격리 Python 3.14 환경의 실제 loader·normalizer·MoA 경로를 사용했습니다. 공급자 호출·운영 설치 검증은 아닙니다. `HERMES_SOURCE` 없이 실행하면 native 3개는 skip되므로 core·실제 HTTP·Node `serializeEvent()` ID oracle과 구분하세요. 필요한 체크아웃과 제약은 [Hermes 문서](../plugins/hermes/README.md#tests)를 참고하세요.

```bash
python3 -B -m unittest discover -s plugins/hermes/tests -v
```

### 임시 Pi CAN 호환

```bash
python -m pip install --only-binary=:all: cantools==40.7.1 \
  opentelemetry-proto==1.38.0 protobuf==6.33.6
python -m tests.test_can_prefetch
python -m tests.test_can_processes
python -m tests.test_can_receiver_compose
```

Docker 통합 검사는 합성 uploader 원본과 DBC·정의 JSON로 실제 receiver, worker, Greptime을 구동합니다. Pi 파일 v3와 레거시 OTLP의 수신·재시작·재전송, signal과 dirty ACK, checkpoint 및 파일 공간 회수를 확인합니다. [레거시 SQLite pending·성능 계약](can-pending.md)과 [합성 성능 비교](performance.md)에 재현 범위를 정리했습니다. 물리 CAN 장비나 운영 볼륨은 테스트에 연결하지 마세요.

CAN receiver의 합성 회귀는 `python -m pip install cantools==40.7.1 opentelemetry-proto==1.38.0` 후 `python -m tests.test_can_receiver`, `python -m tests.test_can_decoder`, `python -m tests.test_can_otlp_wire`로 실행합니다. 조밀한 frame의 bounded decode·부분 cursor 재개·중복 event ID, 10,000레코드/2 MiB wire 경계와 엄격한 metadata 검증을 포함합니다. `python -m tests.test_can_backup`과 `python -m tests.test_storage_metrics`는 일관 snapshot·fresh target·공간 부족·private mode 및 cached counter/unknown 지표를 확인합니다. 운영 DBC·원본·자격 증명은 사용하지 않습니다. 기존 wire privacy 런타임의 `opentelemetry-proto==1.39.1`은 별도 감사 컨테이너에 유지하며 receiver의 venv와 섞지 않습니다.

`python -m unittest tests.test_can_files`는 v3 수신 범위·세션 잠금·재전송과 전환 전 레거시 편입·회수 경계를 검사합니다. `python -m tests.test_can_receiver_compose`는 격리 GreptimeDB에서 Compose 기본 직접 worker와 레거시 OTLP, 실제 signal·dirty ACK 뒤 회수와 추가 수신을 확인합니다.

Compose `can-worker`는 기본 `work --file-direct`이며, 독립 세션은 여러 프로세스가 처리하되 같은 세션에는 동시에 한 작업만 배정합니다. 입력은 연속 수신 prefix의 완성된 줄까지입니다. 전체 signal·dirty ACK 뒤 `.decode.json`을 원자적으로 저장한 다음에만 원본을 회수합니다. checkpoint 앞의 실패는 같은 PK·시간·event ID로 replay하고, checkpoint 뒤의 실패는 이미 완료된 구간을 재해석하지 않고 회수만 이어갑니다. 마커가 없는 레거시 importer와 `/v1/logs`의 SQLite decode/outbox 경로는 직접 worker와 구분합니다.

```bash
python -m unittest tests.test_can_direct tests.test_can_direct_migrate
```

offline 회귀는 합성 v3 파일의 ACK·checkpoint·재시작 순서, 세션 간 실제 병렬 실행, Linux hole punching 및 전환 전 legacy 데이터의 offline preflight를 다룹니다. 레거시 `work --no-file-import`는 마커 전 decode/outbox drain용이며, import cursor 불일치나 미완료 punch는 기존 레거시 importer/reclaimer에서 먼저 해결합니다. 활성 epoch와 정의를 바꾸거나 복구된 prefix를 재해석하지 않습니다. 자세한 [전환·복구 절차](operations.md#기존-can-볼륨의-직접-파일-처리-전환)를 따릅니다.

`status.direct_file`은 마커가 있을 때만 나타나며 파일 모드 checkpoint의 집계입니다. storage-metrics의 기존 archive counter와 `can-backup` 통계로는 직접 파일 진행량을 알 수 없습니다(unknown). `can-backup`에는 `/data/files`나 그 checkpoint가 없으며, 직접 복구는 별도 오프라인 전체 볼륨 백업과 identity 검증이 필요합니다.

`python -m unittest tests.test_can_session_reclaim_process`는 별도 프로세스의 원본 회수 중 같은 세션은 보호되고 다른 세션은 저장되는지 실제 Linux 잠금과 hole punching으로 검사합니다.

Compose CI의 CAN 성능 비교는 base/head 커밋을 검증한 뒤 CAN 구현·관련 테스트·벤치 도구/의존성·패키지 초기화 파일·workflow 변경에만 실행합니다. `scripts/ingest/can/*`와 `tests/test_can*`는 직접 worker·migration 파일도 포함하지만, 이 벤치 자체는 레거시 SQLite `Archive.decode_once()` 비교이며 직접 파일 처리율을 재지 않습니다. 무관한 변경은 `not-applicable` artifact를 남기고 의존성 설치와 baseline 추출·벤치를 건너뜁니다. 잘못되거나 없는 커밋은 실패하며, 최초 push의 0 SHA만 baseline 없음으로 처리합니다. `python -m tests.test_can_decode_benchmark`는 임시 Git 저장소에서 실제 workflow 셸을 실행해 이 경계를 검사합니다.

`python -m tests.test_can_http_deadline`은 실제 loopback HTTP에서 요청별 절대
deadline, 같은 keep-alive socket의 timeout 초과 재사용, 느린 client 종료와
ACK 유실 후 원본 중복 제거를 검사합니다. deadline은 연결 전체 수명이 아니라
각 요청에 적용되며, idle 연결도 동일 timeout과 concurrency 제한을 받습니다.

성능 비교는 같은 row 집합·27개 column·event ID·정수 nanosecond를 검증한 뒤 수행하세요. SQL timestamp CAST와 정수 literal, native gRPC의 HTTP/protobuf body 및 encode/ACK 시간을 분리합니다. full ACK, ACK 유실 뒤 재전송 중복 제거, NULL/0/false/빈 문자열/Unicode, 잘못된 인증을 함께 확인하며 backend가 거부한 timestamp 경계는 성공 행 수에서 숨기지 않습니다. 소규모 로컬 fixture의 gRPC 우위나 index/cache query plan은 운영 처리량 증거가 아니며 의존성·운영 query 선택도를 확인하기 전 transport/index 기본값을 바꾸지 않습니다.

`python -m tests.test_can_encoding`은 실제 flush의 SQL/form bytes, UTF-8·특수문자,
정수 timestamp, byte budget 경계와 full signal/dirty ACK 이전 outbox 보존을
검사합니다. SQL cell은 한 번 인코딩하고 크기 판단과 최종 본문에 재사용합니다.
`python tools/benchmark_can_encoding.py --baseline-root <변경 전 checkout>
--rows 1,2000,20000 --repeats 3`은 두 실제 flush 경로를 교차 실행해 본문
SHA-256, CPU/wall 시간과 전체 child peak RSS를 비교합니다.

`python -m unittest tests.test_can_prefetch`는 세션 간 도착 순서, byte/page 경계,
부분 decode 재개와 cursor 충돌 시 rollback을 검사합니다.
`python -m unittest discover -s tests -p test_can_processes.py`는 분리된 `serve`·`work` 실프로세스로 독립 기동·순서 무관 처리·worker 중복/`re-decode` 상호배제·역할 lock·종료 내구성을 검사합니다.
Pi 저장소의 `can_collection.test_go_runtime`은 실제 Go v3 uploader를 서버 receiver에 연결해 upstream 프로토콜 계약을 검사합니다. 이 전환은 Pi wire나 저장 후 ACK를 변경하지 않으며, 합성 검사 추가로 운영 배포·재기동 또는 처리율 검증이 이루어진 것은 아닙니다.
`python tools/benchmark_can_decode.py --baseline-root <변경 전 checkout>
--cases xsession_contig,xsession_roundrobin,xsession_uneven --chunks 12000
--repeats 3`으로 1/4/100/400개 세션의 실제 읽기 증폭과 처리 시간을 비교합니다.

## 합성 런타임 통합 검사

Python 3.12 이상, 실행 중인 로컬 Docker와 Compose 2.24.4 이상이 필요합니다. 원본을 바꿨다면 번들을 먼저 재생성합니다.

```bash
python3 tools/demo.py start
python3 tools/demo.py check
python3 tools/demo.py status
python3 tools/demo.py stop
```

`start`는 File 저장소와 별도 볼륨, 합성 자격 증명, loopback 포트를 사용합니다. `check`는 OTLP wire와 DB의 개인정보 필터, 실제 집계, Grafana 조회, DB 중지 중 수신한 이벤트의 Alloy 큐 복구와 빈 볼륨 복원 결과를 검사합니다. 복원 검사 중 데모가 잠시 중지되고 완료 후 다시 시작됩니다. 실패했다면 같은 state의 `stop`으로 소유 자원만 정리합니다. 자격 증명과 state 파일은 비공개로 보관하세요.

로컬 MinIO에서 S3 쓰기·복원과 예약 집계 중 다운로드를 확인하려면 아래 명령을 사용합니다. 실행마다 같은 `--state` 값을 전달하세요.

```bash
python3 tools/demo.py start --storage S3 --state /tmp/datalake-s3-demo
python3 tools/demo.py check --state /tmp/datalake-s3-demo
python3 tools/demo.py stop --state /tmp/datalake-s3-demo
```

## 저장소 비용 예산 검사

`storage-cost-budget`은 격리된 backup/restore와 CAN archive fixture를 평가합니다. `greptime-storage-budget`은 실제 GreptimeDB·MinIO에서 cold/warm 조회, 파일 크기와 복구 시나리오를 검사합니다. 두 검사는 공개 합성 데이터로 실행하며 [비용 정책](../config/cost-budget.json)의 절대 상한과 유효한 기준 트리가 있을 때 상대 회귀 기준을 적용합니다. 합성 결과를 실제 공급자 청구액이나 운영 배포의 증거로 사용하지 마세요.

```bash
python tools/benchmark_backup_retention.py \
  --baseline-root /path/to/base-checkout \
  --json-out /tmp/storage-cost-measurements.json
python tools/check_cost_budget.py \
  --measurements /tmp/storage-cost-measurements.json \
  --budget config/cost-budget.json \
  --baseline-budget /tmp/base-cost-budget.json \
  --summary-out /tmp/storage-cost-summary.md

python tools/benchmark_greptime_storage.py \
  --baseline-root /path/to/base-checkout --rows 20000 \
  --budget config/cost-budget.json \
  --json-out /tmp/greptime-storage-budget.json
```

기준 정책이 없는 경우 첫 checker의 `--baseline-budget`을 빼고, 기준 트리 자체가 없는 경우 benchmark에 `--no-baseline`을 사용합니다. 기준 SHA를 조회하지 못한 오류는 먼저 해결하세요. 공유 SST 재사용, checksum, lock, 복원 검증과 승인된 retention 작업은 [백업 세대 보존](backup-retention.md)을 참고하세요.

### 조회 외 S3 다운로드 실증

`benchmark_greptime_egress.py`는 로컬 GreptimeDB 1.2.1·MinIO와 HTTP meter를 격리해 띄웁니다. `PyYAML`과 `boto3`가 필요합니다. 수집·flush·캐시·컴팩션·집계·재시작·백업의 S3 응답량을 관측하고, 사용자 조회와 재해 복원 비용을 따로 기록합니다. metadata·확인된 payload·분류할 수 없는 GET과 LIST를 함께 확인하세요.

```bash
python3 tools/benchmark_greptime_egress.py \
  --rows 200000 --json-out /tmp/datalake-egress-proof.json
python3 tools/benchmark_greptime_egress.py \
  --s3-only --rows 200000 --large-cache 128MiB \
  --json-out /tmp/datalake-s3-primary-proof.json
python3 tools/benchmark_greptime_egress.py --background-only --rows 200000 \
  --json-out /tmp/datalake-background-proof.json
python3 tools/benchmark_greptime_egress.py --maintenance-only --rows 20000 \
  --json-out /tmp/datalake-native-maintenance.json
```

기본·background 모드는 일반 시계열 요약과 오프라인 백업을 검사합니다. maintenance 모드는 compaction 전후·캐시 유실·TTL·scan 한도를 검증합니다. 실제 Docker lease와 재시작 차단은 Linux에서 `python -m tests.test_egress_guard --docker`로 확인합니다.

### 실험적 S3-primary 로컬 입력 엔진

`tools/greptime_local.patch`는 별도 시험용입니다. S3를 주 저장소로 두고 활성 SST·Puffin 입력을 비퇴출 로컬 mirror에 보관합니다. cache와 달리 로컬 입력이 유실되면 해당 작업이 실패하므로 mirror와 catalog/WAL을 함께 복구해야 합니다. 일반 조회는 S3를 읽을 수 있습니다.

```bash
python -m pip install PyYAML==6.0.2 boto3==1.43.98 \
  grpcio==1.84.0 pyarrow==25.0.1 protobuf==6.33.6 \
  opentelemetry-proto==1.38.0
python3 tools/build_greptime_local.py build --jobs 2
python3 tools/build_greptime_local.py build --jobs 2 --native-tests
python3 tools/benchmark_greptime_egress.py --local-input-only \
  --greptime-image "${GREPTIME_LOCAL_IMAGE:?빌드 결과 이미지 태그를 지정하세요}" \
  --rows 20000 --json-out /tmp/datalake-local-input-proof.json
```

시험 프로젝트에서는 `-f compose.yaml -f tools/greptime_local/compose.yaml`을 명시합니다. mirror 용량과 출력 reserve를 설정하고 `AGG_LOCAL_SST_ONLY=1`에서 실제 로컬 SQL·Flight endpoint를 검증하세요. 집계 결과는 AI·활동·도구·로그 출력을 일반 실행과 비교합니다. 기존 운영 이력을 이관하려면 별도의 로컬 입력 복구가 필요합니다.

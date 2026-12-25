# 설치와 운영

[doda_datalake 소개](../README.md) · [개발과 검증](development.md)

이 문서의 명령은 별도 안내가 없으면 저장소 최상위 디렉터리에서 실행합니다.

## 서버 시작하기

### 1. 준비

- Docker Engine과 Docker Compose 2.24.4 이상.
- 이미지 다운로드와 초기 Python 의존성 설치가 가능한 네트워크.
- S3 호환 버킷과 접근 자격 증명. 로컬 시험만 할 때는 `File` 저장소를 사용할 수 있습니다.
- Git으로 받은 저장소 또는 생성된 `compose.yaml`과 `.env.example`.

다음 명령은 저장소 최상위 디렉터리에서 실행합니다. **이미 `.env`가 있으면 복사하지 말고 기존 파일을 편집하세요.**

```bash
cp .env.example .env
chmod 600 .env
```

`.env`를 편집해 다음 항목을 설정하세요. 비밀번호를 셸 명령 인자나 Git에 남기지 마세요.

| 설정 | 의미 |
| --- | --- |
| `COMPOSE_PROFILES=server` | 기본 서버 서비스 활성화 |
| `GREPTIME_DB=datalake`, `GREPTIME_USER=datalake` | DB 이름·계정. 예제의 명시적 값을 유지하세요. |
| `GREPTIME_PASSWORD` | DB 비밀번호, 필수 |
| `GF_ADMIN_PASSWORD` | Grafana 초기 관리자 비밀번호, 필수 |
| `OTLP_USER`, `OTLP_PASSWORD` | OTLP 수집 인증, 둘 다 필수 |
| `GREPTIME_STORAGE_TYPE=S3` | 기본 저장소. 로컬 시험은 `File` |
| `S3_ENDPOINT_URL` | 버킷 이름을 붙이지 않은 HTTPS API endpoint |
| `S3_BUCKET`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | DB 저장 버킷과 접근 자격 증명 |
| `S3_REGION` | 리전. 일부 Backblaze endpoint만 자동 추론 |
| `S3_ROOT=greptime` | DB 객체 prefix |
| `GREPTIME_WRITE_CACHE_SIZE=10GiB` | S3 디스크 쓰기 캐시 상한. 서버 디스크 여유에 맞춰 조정하세요. |
| `GREPTIME_PAGE_CACHE_SIZE=512MB` | 메모리 페이지 캐시 |
| `GREPTIME_WRITE_BUFFER_SIZE=128MB` | 전역 쓰기 버퍼 |
| `GREPTIME_MIN_COMPACTION_INTERVAL=30m` | region별 자동 컴팩션 예약의 최소 간격 |

S3 디스크 쓰기 캐시 상한의 기본값은 10GiB이며, 실제 점유량은 데이터 수요에 따라 증가합니다. 변경은 설정 파일 재생성과 GreptimeDB 재기동 후 적용됩니다.

#### S3 주 저장소에서 다운로드 줄이기

기본 경로는 **S3의 장기 이력과 제한된 로컬 작업 캐시를 함께 사용하면서 정기 요약과 자동 유지보수를 수행하는 것**입니다. stock GreptimeDB 1.2.1, S3 주 저장소, WAL syncwrite는 유지합니다. 로컬 캐시가 전체 보존 이력을 담을 필요는 없으며 전체 이력 mirror를 만들지 않습니다.

- `server`의 `aggregate`는 기본 300초 간격으로 AI 사용량·세션·도구와 일별 로그를 요약합니다. 세션이 자정을 넘거나 이벤트가 늦게 도착할 수 있으므로 [증분 집계의 발견·복구 경계](ai-incremental.md)를 따릅니다.
- `min_compaction_interval=30m`, `schedule_compaction_after_edit=true`로 자동 컴팩션 예약의 최소 간격을 둡니다. 이 설정은 모든 테이블에 적용되며 입력이 계속되는 동안에도 컴팩션이 실행될 수 있습니다. 입력 종료 감지나 유예 시한이 아니고, 간격 만료만으로 새 예약을 보장하지 않습니다. flush·파일 추가 등 후속 계기와 엔진의 후보 조건이 필요합니다. 수동 compaction과 이미 진행 중인 작업에도 일괄 정지 보장은 없습니다.
- 시작 시 인덱스 선다운로드는 끄고(`preload_index_cache=false`), 읽은 파일의 캐시 재사용을 위한 refill은 켭니다(`enable_refill_cache_on_read=true`). refill을 끄면 반복 조회에서 같은 파일의 범위 GET이 늘어날 수 있습니다. 반대로 일부 데이터만 읽는 첫 조회에서는 전체 파일 refill이 다운로드를 늘릴 수 있으므로, 모든 조회가 더 저렴해진다는 뜻은 아닙니다.
- 스키마 초기화는 각 테이블의 `DESCRIBE`로 확인하며, 재배포 때 raw 테이블의 `SELECT 1 ... LIMIT 1`을 실행하지 않습니다. manifest·백업 완료 기록 등 metadata/control 읽기는 남을 수 있습니다.
- 전체 버킷 inventory는 `STORAGE_METRICS_INTERVAL_SEC=0`으로 기본 비활성화합니다. 로컬 디스크·수집·저장된 status 메트릭은 유지하고 버킷 총량은 unknown으로 남깁니다. 필요하면 양수 간격(예: `3600`)으로 명시적으로 켜되, 기존 `.env`에 이미 양수가 있으면 그 값이 우선합니다. 버킷 inventory가 없을 때 무료 allowance/비용 전망은 정확한 버킷 크기에 기반한 값이 아닙니다.

기존 환경에서 `GREPTIME_MIN_COMPACTION_INTERVAL`을 명시했다면 설정값이 기본값보다 우선합니다. 컴팩션을 미루면 **SST 파일·중복 버전·만료 파일의 공간과 조회 비용이 증가할 수 있습니다.** 같은 조회 범위에 겹치는 SST가 많아지면 동시 조회 파일 한도에 도달할 수 있으므로 파일 겹침·조회 오류·디스크 여유를 함께 관찰하세요. 기본 30분은 다운로드나 파일 수의 상한이 아닙니다. 엔진 TTL은 엄격한 삭제 기한을 보장하는 수단이 아니므로 용량·파일 수·조회 지연과 별도로 실제 보존 요구를 확인하세요.

고정 버전의 [자동 컴팩션 간격 검사와 수동 요청 경로](https://github.com/GreptimeTeam/greptimedb/blob/179ff8e5099d35e217a5ffeb6e4096405824dd6c/src/mito2/src/worker/handle_compaction.rs)를 기준으로 한 정책입니다. 이후 엔진 버전으로 올릴 때는 이 경계와 로컬 실증을 다시 확인하세요.

집계를 한 번 수동으로 실행하려면 유지보수 창에서 DB·스키마가 준비됐고 정기 스케줄러가 멈췄는지 확인하세요. 아래 명령은 의존 서비스를 시작하지 않고 한 번 집계한 뒤 종료합니다.

```bash
docker compose --env-file .env --profile server \
  run --rm --no-deps -e AGG_RUN_ONCE=1 aggregate
```

`greptime-data`의 영속 디스크 캐시에는 flush·자동 compaction 출력이 저장되고 S3로 업로드됩니다. 별도 동기화기나 전체 객체 GET 검증은 추가하지 않습니다. `GREPTIME_PAGE_CACHE_SIZE`는 메모리 캐시이므로 디스크 캐시 용량을 대신하지 못합니다.

GreptimeDB 1.2.1의 [디스크 캐시 분할](https://github.com/GreptimeTeam/greptimedb/blob/179ff8e5099d35e217a5ffeb6e4096405824dd6c/src/mito2/src/cache/file_cache.rs#L292-L301)은 Parquet와 Puffin 인덱스에 별도 예산을 배정합니다. 기본 10GiB는 Parquet 약 8GiB와 인덱스 약 2GiB여서 **10GiB SST 전체를 상주시키는 설정이 아닙니다.** 동시에 처리하는 입력과 새 compaction 출력, 다른 테이블 및 잔존 캐시 파일을 고려해 작업 집합에 맞춰 조정하세요. WAL·로그·임시 파일 공간도 별도로 필요하므로 캐시 상한은 전체 로컬 디스크 상한이 아닙니다. 기본 page cache 512MB·write buffer 128MB·디스크 쓰기 캐시 10GiB와 기존 명시적 override를 유지하며, 작은 로컬 실험의 캐시 크기를 운영 권장값으로 적용하지 않습니다.

작업 캐시에 없는 차가운 이력, 과거 입력의 재전송·수정, 집계·컴팩션 및 재시작·복구는 S3 다운로드를 발생시킬 수 있습니다. 캐시 크기가 보존 이력보다 작아도 운영할 수 있지만, 모든 작업의 cache hit나 egress 0·특정 절감률·청구 상한을 보장하지 않습니다.

`greptime-data` 볼륨과 `/data/cache/object/write`를 재배포·재시작 사이에 보존하세요. 캐시를 지우거나 볼륨을 교체하면 집계·compaction만으로도 다시 다운로드할 수 있습니다. 재시작 시 캐시 복구는 비동기이므로 파일 보존만으로 즉시 cache hit를 보장하지 않습니다. 저장소 종류·endpoint·버킷·prefix는 변경하지 않습니다.

적용 전에는 [로컬 S3 실증](development.md#조회-외-s3-다운로드-실증)을 실행하고, 허용된 운영 재기동 후에는 실제 수집·집계·compaction 중 `opendal_operation_bytes_sum{operation="read",scheme="s3"}` 증가량을 관찰하세요. 캐시 부족·유실은 다시 다운로드하는 정상 복구 경로이므로 이 구성은 비용의 절대 상한이 아닙니다.

#### 호스트 다운로드 차단기

`scripts/storage/egress_guard.py`는 Compose 밖에서 실행하는 선택적 안전장치입니다. 한국 시간 하루의 DB native S3 read가 **50 GB 이상이면 Telegram 경고만**, **200 GB 이상이면 프로젝트 전체 정지와 긴급 알림**을 실행합니다. **KST 달력월 2400 GiB**에 도달해도 정지하며 다음 날 수동 재개로 우회할 수 없습니다. GB는 1,000,000,000 byte, GiB는 1,073,741,824 byte입니다. 정상 조회와 반복 다운로드는 구분하지 않습니다. 계측 중단·카운터 초기화·DB 인스턴스 변경도 프로젝트를 중지하고 잠급니다. `backup`과 `can-backup`은 DB 계측에 포함되지 않으므로 감시 중 실행하면 프로젝트를 중지합니다. 해당 작업에는 별도로 승인하고 계측하는 유지보수 창이 필요합니다.

계측 요청의 일시적인 연결 오류·timeout·URLError·HTTP 429/5xx는 유효한 최초 관측 이후 연속 두 번까지 허용하며, **세 번째 연속 실패 또는 마지막 유효 관측 이후 60초 초과**이면 중지합니다. 아래 예시는 socket timeout 10초를 유지합니다. 정상 복구 시 기존 series별 기준값을 유지해 공백 중 증가분도 합산하며, 60초를 넘긴 정상 응답도 가능한 증가분을 먼저 합산한 뒤 중지합니다. HTTP 401/403/404, 잘못되거나 누락·오래된·캐시된 계측, 카운터/series 초기화, 인스턴스 변경 및 저장소·예산 이상은 즉시 차단합니다. 최초 관측 전에는 명시적으로 승인한 startup grace만 허용하고 만료 후 첫 실패에 차단합니다. 실패 관측은 일반 lease를 갱신하지 않습니다. 재시도 중에도 기존 주기로 대기하며, 안전한 실패 횟수·마지막 유효 관측의 나이를 journal에 남깁니다. 차단 시 `state.json`에는 예외 원문과 실패 횟수·시각·관측 나이를 보존하되 알림에는 URL·인증정보를 넣지 않습니다.

차단 중에도 매 회차 프로젝트를 다시 조회하되, 실행·일시정지·재시작 중인 컨테이너만 정지 대상으로 삼습니다. 이미 종료된 컨테이너에 정지를 반복 요청하지 않으며, 정지 도중 새로 생성된 컨테이너를 잡는 마지막 재조회와 감시 주기는 유지합니다.

**이 장치는 사업자 청구액이나 엄격한 네트워크 바이트 상한을 보장하지 않습니다.** 감지·종료 지연과 호스트/Docker 장애 동안 추가 다운로드가 가능합니다. 월간 합성 CI 예산을 실제 계정의 허용량으로 사용하지 마세요. 자동 GitOps 동기화도 별도로 중지해야 하며, `redeployAfterSync=false`만으로 재기동을 막을 수는 없습니다.

원본 TTL은 자동으로 줄이지 않습니다. 저장 예산은 `arm` 또는 차단된 상태의 `unblock`에 **새로 측정한 버킷 inventory 바이트**를 `--storage-used-bytes`로 전달해야 시작됩니다. 미확인 값을 0으로 입력하지 마세요. 기존 SDK의 `bucket_inventory()`로 측정할 수 있으며 LIST 비용·동시 쓰기 여부를 먼저 확인하세요. 이 기준값에 native S3 write 증가량을 보수적으로 더하고 삭제량은 빼지 않습니다. 첫 관측·명시적 재바인딩에서는 현재 write counter 전체를 더하므로 기존 객체와 중복 계산될 수 있습니다. 기본 `--storage-limit-bytes`는 1200 GiB이며, 실제 남은 계정 용량이 아닙니다. 저장 예산 도달·write 계측 누락·미확인 기준값은 lease 발급을 막습니다. DB `/data` 볼륨의 여유 공간도 매 관측 확인하며 기본 `--min-free-bytes`는 1 GiB입니다. 폴링·종료 지연 중 초과 쓰기가 가능하고, 외부 비협조 writer·버킷 과거 버전·사업자 청구량은 이 장치의 보장 범위 밖입니다.

Linux Docker 호스트에 스크립트를 설치하고 root 소유 `0700` 영속 디렉터리를 준비합니다. 사용량·날짜·알림 성공 기록은 재시작에도 유지됩니다. KST 자정 이후 첫 관측은 일일 사용량만, 월초 첫 관측은 월간 사용량도 초기화하며 경계를 걸친 증가분은 새 기간에 전부 합산합니다. 전체 누적값은 보존합니다. 정지된 프로젝트는 날짜가 바뀌어도 자동 재개하지 않습니다. 월간 ledger가 없는 기존 version 2 상태는 알려진 lifetime 사용량을 해당 월에 보수적으로 이관합니다. 저장 기준값은 별도로 측정·입력해야 합니다.

Telegram 봇 토큰과 수신자 `chat_id`는 저장소 밖의 root 소유 `0600` JSON 파일 `/etc/datalake-egress-telegram.json`에 `token`(문자열), `chat_id`(정수)로 저장합니다. 혼동을 막기 위해 설정 확인용 테스트 문자는 보내지 않습니다. 사용량 경고는 단계별 하루 한 번이며, 보호 차단은 사용량과 무관하게 별도의 긴급 알림을 보냅니다. 소프트 경고를 이미 보냈어도 차단 알림은 생략하지 않으며, 정지 미확인에서 정지 확인으로 바뀌면 다시 알립니다. 같은 상태의 전송 실패는 60초 뒤 재시도하고, 수동 재개 뒤 새 차단은 새로 알립니다. 정지는 알림보다 먼저 실행하므로 Telegram 장애가 차단을 지연시키지 않습니다. 원인은 고정된 분류만 전송하며 상세 예외는 호스트의 `state.json`에 남깁니다. 전송 성공 직후 상태 저장 전에 프로세스가 죽으면 중복 알림이 발생할 수 있습니다.

수동 `trip`은 `--telegram-config`를 전달하면 정지 결과를 한 번 전송하며 자체 재시도 루프는 없습니다. systemd의 계획정지는 아래 `prepare-stop`과 `trip --systemd-stop`을 함께 사용합니다. 살아 있는 MAINPID에서 기록한 INVOCATION_ID가 현재 종료와 일치하고 SERVICE_RESULT가 success이며 실제 정지까지 확인된 경우에만 알림을 생략합니다. 예고 없는 종료는 exit 0·SIGTERM도 알리고, watchdog·기존 보호 차단·정지 실패도 계속 긴급 알림을 보냅니다. 상태 파일이 손상됐거나 호스트·네트워크가 중단되면 알림은 보장하지 않습니다.

긴급 알림은 제목에 실제 차단 분류를 넣고 `중단 요건`을 별도로 표시합니다. 관측 공백은 실제 간격과 허용 간격, 응답 timeout은 설정된 제한시간, HTTP 오류는 상태 코드를 표시하며 카운터 감소·계열 누락·캐시/오래된 응답·인스턴스 변경·감시기 종료를 구분합니다. 관측 지연은 일일 다운로드가 소프트 한도 미만이어도 차단되는 별도 조건입니다. `monitor_limits`와 차단 당시 `observation_gap_seconds`를 영속 상태에 보존하되 원문 예외·URL·자격 증명은 전송하지 않습니다. 알림 개선은 차단 기준이나 예산을 완화하지 않습니다.

차단마다 영속 `block_episode`를 부여하며, 전송 성공은 그 회차에만 기록합니다.
전송 중 수동 재개·재차단이 발생해도 이전 알림이 새 차단을 전달 완료로
처리하지 않습니다. 기존 version 2 상태에는 사용량을 보존한 채 회차 ID를 추가합니다.

기존 누적 예산의 version 1 상태는 자동 초기화하거나 조용히 변환하지 않습니다. 교체 전 상태를 비공개 백업하고 version 2의 `day`, `day_used_bytes`, `alerted`를 명시적으로 이관하세요. 기존 `used_bytes`, `last`, `sample_at`, `instance`, `blocked`는 보존하고 `budget_bytes`는 제거합니다. 일별 이력이 없으면 이관 당일에 기존 누적값을 보수적으로 전부 합산하고 그 한계를 기록합니다.

```sh
install -d -m 700 /var/lib/datalake-egress
python3 /usr/local/libexec/datalake-egress-guard.py \
  --state-dir /var/lib/datalake-egress arm \
  --project datalake --storage-used-bytes "${STORAGE_USED_BYTES:?측정한 버킷 바이트를 설정하세요}"
python3 /usr/local/libexec/datalake-egress-guard.py \
  --state-dir /var/lib/datalake-egress trip --project datalake
```

실제 Compose 프로젝트 이름을 사용하세요. `.env`에는 `GREPTIME_EGRESS_GUARD_ENABLED=true`, `GREPTIME_EGRESS_GUARD_DIR=/var/lib/datalake-egress`를 설정합니다. 활성화하면 `db-init`뿐 아니라 DB의 매 시작·재생성 때 호스트 감시기가 갱신한 lease를 확인합니다. 유효한 lease가 없으면 DB를 실행하지 않습니다.

기존 설치를 전환할 때는 프로젝트를 차단한 상태에서 fresh inventory를 측정하고 `unblock --storage-used-bytes "$STORAGE_USED_BYTES"`로 저장 ledger를 초기화하세요. 한도에 도달한 저장 ledger는 단순 재개로 지울 수 없습니다. 알려진 기존 데이터를 보존한 채 용량을 확보하거나 승인된 예산을 조정한 후에만 재측정합니다. 월간 사용량은 이 저장 ledger 갱신으로 초기화되지 않습니다. `STORAGE_COST_MAX_MONTHLY_OVERAGE_USD=0`은 여전히 대시보드 정책이며 무료 잔여량의 증명이 아닙니다.

호스트 systemd unit 예시는 다음과 같습니다. URL의 포트는 해당 프로젝트 DB의 실제 loopback 공개 포트여야 합니다.

```ini
[Unit]
Description=Datalake daily S3 read guard
Requires=docker.service
After=docker.service

[Service]
Type=notify
NotifyAccess=main
User=root
ExecStart=/usr/bin/python3 /usr/local/libexec/datalake-egress-guard.py --state-dir /var/lib/datalake-egress run --metrics-url http://127.0.0.1:4000/metrics --interval 2 --timeout 10 --grace 10 --telegram-config /etc/datalake-egress-telegram.json
ExecStop=/usr/bin/python3 /usr/local/libexec/datalake-egress-guard.py --state-dir /var/lib/datalake-egress prepare-stop
ExecStopPost=/usr/bin/python3 /usr/local/libexec/datalake-egress-guard.py --state-dir /var/lib/datalake-egress trip --systemd-stop --project datalake --grace 10 --telegram-config /etc/datalake-egress-telegram.json
WatchdogSec=300
TimeoutStartSec=300
TimeoutStopSec=150
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
```

`ExecStopPost`는 감시기 종료 때 lease를 폐기하고, 상태 파일이 손상되어도 명시한 프로젝트를 중지합니다. watchdog은 완료된 감시 루프의 알림이 끊기면 감시기를 종료합니다. 300초는 Docker 명령의 장애 타임아웃을 포함한 값이며 이 기간의 다운로드를 제한하는 값은 아닙니다.

선택적으로 호스트의 정상 종료만 구분할 수 있습니다. 감시기의 `trip --systemd-stop`에 `--resume-services`로 실행 중이어야 하는 서비스 이름을 쉼표로 연결해 지정합니다. systemd가 종료 중이고 직전 관측이 정상이며 지정 서비스만 실행 중일 때 프로젝트 정지 성공 후 부팅 ID와 차단 회차를 남깁니다. 다음 부팅에서 감시기가 준비된 뒤 호스트의 별도 기동 절차가 `unblock --planned-boot PROJECT --resume-services LIST`를 같은 목록으로 한 번 호출할 수 있습니다. 사용량 검사와 lease 발급 조건은 동일합니다. 수동 정지·감시 실패·예산 차단은 자동 해제하지 않습니다. 이 기능은 기본적으로 꺼져 있습니다.

이미지·의존성을 준비하고 감시기를 먼저 실행한 다음, 승인된 재가동 직전에 `unblock --startup-seconds 120`을 실행합니다. 당일 200 GB에 도달한 상태에서는 해제할 수 없습니다. 다음 날에도 수동 해제가 필요합니다. `unblock`은 lease를 즉시 발급하지 않습니다. 감시기의 다음 관측에서 `/var/lib/datalake-egress/lease`가 현재 Unix 시각보다 큰 값으로 갱신된 것을 확인한 뒤 DB를 시작하세요. 그 전에 시작하면 preflight나 DB가 기동을 거부합니다. DB 기동 후 다른 서비스를 단계적으로 올릴 때는 이미 완료된 의존 작업을 다시 실행해 DB를 재시작하지 않도록 `up -d --no-deps <service>`를 사용하고, 필요한 의존 작업의 성공을 먼저 확인하세요. `arm`·`unblock` 모두 `--state-dir /var/lib/datalake-egress`가 필요합니다. `unblock`은 전체 누적값과 당일 사용량을 지우지 않으며 첫 native counter도 전액 합산합니다. `arm`은 기존 상태를 덮어쓰지 않습니다. 상태 파일을 삭제해 예산을 초기화하지 말고 `status`로 일일·전체 누적 사용량과 잠금 이유를 확인하세요.

별도의 [실험적 로컬 입력 엔진](development.md#실험적-s3-primary-로컬-입력-엔진)은 S3 주 저장소를 유지하면서 활성 SST·인덱스를 비퇴출 로컬 mirror에 보존합니다. 기본 이미지·기본 집계 정책과는 별개이며 기존 운영 볼륨에 자동 적용하지 않습니다. 로컬 입력이나 출력 여유가 부족하면 S3 fallback 대신 실패하므로 보존 이력에 맞는 디스크가 필요합니다. `AGG_LOCAL_SST_ONLY=1`만 기존 stock 이미지에 설정하면 지원 endpoint가 없어 집계가 실패합니다.

`File` 모드에서는 S3 설정을 사용하지 않지만 DB·Grafana·OTLP 인증은 여전히 필수입니다. `GREPTIME_PASSWORD`에는 `=`과 개행을 넣을 수 없습니다. dotenv 값에 `$`가 있으면 작은따옴표로 감싸 Compose 변수 치환을 방지하세요.

**사용 중인 볼륨에서 저장소 종류·endpoint·버킷·prefix를 바꾸지 마세요.** 저장소 식별자가 달라지면 preflight가 기동을 거부합니다. 변경은 백업 후 새 볼륨으로 복원하는 방식으로 진행합니다.

#### Greptime 파일 로그 3일 보관

선택적 호스트 타이머는 Greptime 컨테이너의 `/data/logs`에서 시간별 일반·오류·지연 쿼리 파일 중 마지막 수정 후 72시간이 지난 일반 파일만 삭제합니다. 실행 중인 Greptime이 열어 둔 파일, 다른 이름·하위 디렉터리·심볼릭 링크는 보존합니다. Docker 검사나 `/proc` 조회에 실패하면 파일을 삭제하지 않습니다. 과거 파일 삭제는 되돌릴 수 없으므로 설정 전에 보존할 진단 자료를 따로 확보하세요.

5분마다 실행하므로 정상 동작 중에도 72시간 경계 뒤 다음 실행까지 남을 수 있고, 호스트 중단이나 실행 실패 시 더 오래 남습니다. 열린 오래된 파일은 닫힌 뒤에 정리합니다. 이 정책은 파일 크기 상한이 아니며, 호스트 전체가 공유하는 Docker `journald` 로그나 DB 데이터에는 적용되지 않습니다.

호스트에서 기존 파일을 덮어쓰기 전에 내용을 확인하고, 실제 Greptime 컨테이너 이름이 기본값 `datalake-greptimedb-1`과 다르면 설치한 서비스의 인수를 수정하세요.

```bash
sudo install -m 0644 scripts/storage/greptime_log_retention.py /usr/local/libexec/datalake-greptime-log-retention.py
sudo install -m 0644 scripts/storage/datalake-greptime-log-retention.service /etc/systemd/system/
sudo install -m 0644 scripts/storage/datalake-greptime-log-retention.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now datalake-greptime-log-retention.timer
sudo systemctl start datalake-greptime-log-retention.service
systemctl list-timers datalake-greptime-log-retention.timer
journalctl -u datalake-greptime-log-retention.service -n 20
```

`removed`, `allocated_bytes`, `skipped_open`은 각 실행의 삭제 건수·삭제 대상이 사용하던 블록 바이트·열려 있어 보류한 건수입니다. 다른 프로세스가 삭제된 파일을 열고 있으면 파일 시스템 공간 반환이 지연될 수 있습니다.

### 2. 설정 검사와 기동

`storage-metrics`는 CAN 원본 볼륨을 읽기 전용으로 관찰합니다. 외부 볼륨은 Compose가 만들거나 삭제하지 않으므로 첫 기동 전에 준비하세요. CAN 수집을 사용하지 않으면 빈 볼륨이며 해당 지표는 unknown입니다. 아래는 기본 이름입니다. 기존 배포에서는 서비스에 연결된 볼륨을 확인하고 그 이름을 재사용하세요.

```bash
docker volume create datalake_can-receiver-raw
```

아래 일괄 기동은 이미 준비된 프로필에만 적용합니다. `can-receiver`를 처음 켜거나 기존 SQLite 파일 편입 볼륨을 새 worker로 전환할 때는 일괄 기동·자동 동기화 전에 [Pi CAN 수신 절차](#임시-pi-can-수신)를 따르세요.

```bash
docker compose --env-file .env config --quiet
docker compose --env-file .env up -d
docker compose --env-file .env ps -a
docker compose --env-file .env logs --tail 100 db-init db-schema alloy
```

`config --quiet`는 Compose 구조 검사입니다. 비밀번호·스토리지 설정의 실제 유효성이나 DB 연결 성공까지 검증하지는 않습니다. `--quiet` 없는 `config` 출력에는 비밀값이 포함될 수 있으므로 공유하지 마세요.

`db-init`, `db-schema`, `backup-deps`는 초기화 작업이므로 **`Exited (0)`이 정상**입니다. 상시 서비스가 실행 중인지와 초기화 로그를 함께 확인하세요. Grafana가 열린다는 사실만으로 실제 데이터 수집이 증명되지는 않습니다.

### 3. 접속

| 용도 | 기본 호스트 주소 | 인증 |
| --- | --- | --- |
| Grafana | `http://127.0.0.1:3000` | `GF_ADMIN_USER` 기본값 `admin` / 설정한 비밀번호 |
| Greptime HTTP / SQL | `http://127.0.0.1:4000` | DB 계정 |
| Greptime MySQL 프로토콜 | `127.0.0.1:4002` | DB 계정 |
| OTLP HTTP | `http://127.0.0.1:4318` | `OTLP_USER` / `OTLP_PASSWORD` Basic 인증 |
| OTLP gRPC | `127.0.0.1:4317` | OTLP 인증 |

호스트 포트는 `.env`의 `*_PORT`로 바꿀 수 있습니다. 기본 바인딩은 모두 loopback이며 **다른 컴퓨터에서 직접 접근할 수 없습니다.** 원격 접속에는 SSH 터널, 암호화된 사설망 또는 HTTPS 인증 경계를 사용하세요. `0.0.0.0`으로 바꾸어 인터넷에 노출하지 마세요. Basic 인증만으로 HTTP 전송이 암호화되지는 않습니다.

Arcane 등 Compose 관리 도구에서도 같은 `compose.yaml`과 환경변수를 사용합니다. 자동 동기화·재배포는 서비스 전체에 영향을 줄 수 있으므로, 단일 서비스 수정이라고 의존 서비스가 재실행되지 않는다고 가정하지 마세요.

## 수집원 연결

### 코딩 에이전트

[플러그인 설치·연결 가이드](../plugins/README.md)에 Codex, OMP, opencode2, Claude Code와 AGY CLI 연결 절차가 있습니다. Hermes는 [별도 native 플러그인 가이드](../plugins/hermes/README.md)를 사용하며 공통 설치기가 활성화하지 않습니다. 공통 설치기에는 Node.js 22 이상이 필요합니다. 설치·설정 명령은 기본으로 미리보기를 실행하며 `--apply`로 변경을 적용합니다.

- 플러그인은 세션·토큰·도구 실행 **메타데이터**를 전송합니다. 프롬프트, 답변·추론 원문, 도구 인자·결과, 파일 내용은 전송 대상에서 제외합니다.
- 에이전트 장비에는 수집 주소와 OTLP 인증만 전달합니다.
- OMP와 opencode2는 설치 후에도 저장소 경로를 참조합니다. 저장소를 이동·삭제하지 마세요.
- 플러그인 설치 후 클라이언트를 재시작하고 실제 새 세션을 확인해야 합니다. Codex는 훅 신뢰 승인도 필요합니다.
- JavaScript·Hermes 플러그인은 호스트 또는 훅 프로세스 안에서 직접 HTTP 전송합니다. 영속 전송 큐·별도 sender·자동 재시도는 없으며 실패·오프라인·강제 종료 시 유실될 수 있습니다. 서버 Alloy 큐는 서버에 도착하지 못한 데이터를 복구하지 못합니다.
- 설치본을 복사하는 Codex·Claude는 재설치하고, 장기 실행 호스트는 재시작하거나 다시 불러옵니다. 수집 확인에는 실제 collector ACK와 DB의 새 기록을 사용하세요.
- 성능 필드의 지원 범위·단위·upstream 핀은 [6개 harness 비교 계약](../plugins/README.md#성능-필드와-해석)을 따릅니다. NULL/누락은 unknown이고 관측된 0과 다릅니다. 요청 tier·실제 provider echo·fallback 가능한 harness tier를 합치지 말고, TTFT kind·첫 text·hook display-ready를 구분하세요. request-total output throughput은 같은 기록의 보고 output / 양의 명시 duration이며 generation TPS가 아닙니다.
- Claude는 같은 홈·설정으로 `--source plugin|native`를 선택해 재설치하고 재로딩해야 새 display 훅이 등록됩니다. 선택은 `config-path.json`에 보존되며 native 설정은 자동 활성화하지 않습니다. AGY도 invocation 훅 등록을 위해 재설치·재시작이 필요합니다. OMP·OpenCode2는 실행 호스트/서버 재로딩, Hermes는 승인된 설치본 재복사·재시작이 필요합니다. live profile 설치는 별도 사용자 선택입니다.

### 임시 Pi CAN 수신

`can-receiver`는 기존 Pi uploader용 임시 서버 프로필입니다. 원본 수신(`can-receiver`, `serve`)과 디코딩·적재(`can-worker`, `work --file-direct`)를 별도 서비스·프로세스로 실행합니다. 이 프로필의 기본 worker는 Pi 파일을 SQLite에 편입하지 않고 Greptime에 직접 적재하며, `/v1/logs`는 같은 worker 안의 별도 레거시 SQLite 경로로 계속 지원합니다. Pi에서 실행하는 capture/uploader는 `tesla-obd`에서 관리합니다. 공개 Git에는 DBC, companion evidence JSON, 실제 원본·샘플·차량 식별자·자격 증명을 넣지 않습니다.

서버의 비공개 `.env`에 `COMPOSE_PROFILES=server,can-receiver`, `CAN_OTLP_USER`, `CAN_OTLP_PASSWORD`, `CAN_VEHICLE`, `CAN_COLLECTOR_ID`를 설정합니다. 기존 uploader의 인증·identity를 그대로 유지하세요. `GREPTIME_HTTP_URL` 기본값은 컨테이너 네트워크의 `http://greptimedb:4000`이며 `GREPTIME_DB/USER/PASSWORD`는 **서버에만** 둡니다. receiver는 CAN 수신 인증·identity만 사용하고 Greptime 자격 증명·DBC 없이 기동하며, worker는 Greptime 연결·DBC 정의만 사용하고 수신 포트·CAN 인증 없이 기동합니다. 차량에는 수신 주소와 CAN 인증만 전달합니다. 빈 인증·identity는 inactive profile의 구조 검사를 허용하지만 실제 receiver 기동은 거부됩니다.

#### 새 볼륨 준비

두 볼륨은 external이므로 Compose가 생성하지 않습니다. 다음은 **새 설치의 기본 이름** 예제입니다. `.env`에서 `CAN_RECEIVER_RAW_VOLUME` 또는 `CAN_RECEIVER_DEFINITIONS_VOLUME`을 변경했다면 명령에도 동일한 이름을 사용하세요. 기존 raw 볼륨을 초기화하는 명령이 아닙니다.

```bash
docker volume create datalake_can-receiver-raw
docker volume create datalake_can-receiver-definitions
docker run --rm --user 0:0 -v datalake_can-receiver-raw:/data \
  -v datalake_can-receiver-definitions:/definitions \
  python:3.12.8-slim-bookworm sh -ec \
  'chown 10001:10001 /data /definitions; chmod 0700 /data /definitions'
```

운영자가 외부에서 확보한 private DBC와 companion 정의 JSON의 **정확한 원본 바이트**를 각각 `/definitions/observed.dbc`, `/definitions/observed.json`으로 공급합니다. 아래 `/private/path/...`는 실제 비공개 파일 경로로 바꾸되 Git으로 복사하지 마세요. receiver를 시작하기 전에만 실행합니다.

```bash
docker create --name can-definitions-load --user 0:0 \
  -v datalake_can-receiver-definitions:/definitions \
  python:3.12.8-slim-bookworm sh -ec \
  'chown 10001:10001 /definitions/observed.dbc /definitions/observed.json; chmod 0600 /definitions/observed.dbc /definitions/observed.json'
docker cp /private/path/observed.dbc can-definitions-load:/definitions/observed.dbc
docker cp /private/path/observed.json can-definitions-load:/definitions/observed.json
docker start -a can-definitions-load
docker rm can-definitions-load
```

볼륨 루트는 UID/GID `10001:10001`, `0700`, 정의 파일은 같은 소유자의 `0600`입니다. 서비스는 UID/GID `10001:10001`로 실행하고 루트 파일시스템과 마운트한 정의·코드·venv는 읽기 전용입니다. `/data/raw.sqlite3`는 레거시 OTLP 처리 캐시이며 기본 상한은 256 MiB입니다. DBC와 companion JSON은 SHA-256 및 활성 decode epoch와 함께 고정합니다. 줄바꿈·재직렬화만으로도 epoch가 달라질 수 있으므로 운영 중 정의를 덮어쓰지 마세요.

아래는 **새 볼륨**의 첫 기동 순서입니다. 기존 볼륨에는 [오프라인 전환 절차](#기존-can-볼륨의-직접-파일-처리-전환)를 먼저 적용합니다.

```bash
docker compose --env-file .env --profile can-receiver config --quiet
docker compose --env-file .env --profile can-receiver up -d can-worker
docker compose --env-file .env --profile can-receiver exec can-worker \
  /opt/venv/bin/python -m scripts.ingest.can.can_receiver status --database /data/raw.sqlite3
# worker 기동 및 status의 direct_file 확인 후
docker compose --env-file .env --profile can-receiver up -d --no-deps can-receiver
```

`can-receiver-deps`는 inline 코드를 `receiver-code` 볼륨에 준비하고 pinned 의존성을 설치합니다. PyPI 네트워크는 첫 설치와 의존성 변경 시 필요합니다. 코드 변경 시 deps·receiver·worker 세 서비스의 revision label을 함께 갱신하세요. 정상 운영에서는 두 역할을 독립 재시작할 수 있습니다. worker 공백 동안 파일은 `/data/files`에, OTLP 원본은 SQLite에 남습니다. 동일 볼륨에서 같은 역할을 중복 실행하거나 worker와 `re-decode`를 동시에 시작할 수 없습니다. host endpoint는 기본 `127.0.0.1:4319`의 `/v1/files` 또는 `/v1/logs`입니다. 기존 SSH 터널과 CAN Basic 인증을 유지하고 공개 인터페이스로 바인딩하지 마세요. Basic 인증은 HTTP 전송을 암호화하지 않습니다. Alloy AI privacy ingress는 raw CAN 수신 경로가 아닙니다.

**파일 잠금 방식이 바뀌는 버전 전환에서는 예외입니다.** receiver와 worker를 모두 종료한 뒤 `can-receiver-deps`로 코드를 교체하고 두 역할을 시작하세요. 전역 잠금 버전과 세션별 잠금 버전을 동시에 실행하면 수신과 원본 회수가 서로를 보호하지 못합니다.

#### Pi 원본 파일 직접 수신

Pi uploader는 `/v1/files/<session_id>/<filename>`에 원본 bytes를 직접 보냅니다.
허용 파일은 `capture.json`, `serial_chunks.jsonl`, `events.jsonl`이며 동일한 Basic 인증과
`X-CAN-Vehicle`·`X-CAN-Collector` 경계를 적용합니다. v3 `GET`은 `version`, `session_id`,
`file`, 연속적으로 내구성 있게 수신한 prefix 끝인 `offset`, 그 밖의 검증된 내구성 범위
`ranges`를 반환합니다. 범위는 정렬되고 겹치지 않으며 없으면 `[]`입니다.
`PUT`은 `X-CAN-Offset`, `Content-Type: application/octet-stream`과 원본 길이 + 32인
`Content-Length`를 사용합니다. 본문은 정확한 원본 bytes와 그 SHA-256 원시 32바이트 footer입니다.
일반 범위의 원본은 설정된 수신 상한 이하이며, offset 0에서 원자적으로 교체하는
`capture.json`은 최대 64 KiB입니다. 빈 파일도 SHA-256(empty)을 보냅니다. 서버는 digest와 요청 경계를 검증하고
바이트와 수신 원장을 내구성 있게 저장한 뒤 ACK합니다. PUT 응답은 GET 상태에 실제 수락한
`accepted_offset`, `accepted_length`를 더합니다. SHA는 base64 해독 결과가 아닌 파일 bytes에 적용됩니다.
v2에서 이관한 prefix와 과거 회수된 바이트는 SHA 검증 증거가 아니며, Pi 삭제 전 서버 전체
원본을 재대조하지 않습니다.

이 전환은 Pi의 v3 프로토콜, receiver의 내구성 ACK 조건, Pi의 완전 ACK된 비활성 원본 삭제 조건을 바꾸지 않습니다. receiver는 원본과 수신 메타데이터를 `/data/files`에 저장하며 JSONL·CAN은 해석하지 않습니다. worker는 capture 메타데이터가 준비된 뒤 연속 수신 prefix의 완성된 serial JSONL 줄만 읽습니다. 앞에 빈틈이 있거나 줄이 끝나지 않으면 뒤쪽 범위를 먼저 처리하지 않습니다. `capture.json`과 `events.jsonl`은 보존합니다.

수신 ACK는 서버 원본 저장 경계입니다. 디코드, Greptime의 signal·dirty ACK, checkpoint, 디스크 블록 회수는 별도 경계입니다.

같은 파일의 겹치지 않는 범위도 병렬로 수신하며 완료 순서는 다를 수 있습니다. 수신 예약·원장과 원본 회수는 같은 세션의 프로세스 간 잠금으로 조정합니다. 네트워크 수신과 해시 계산 전체를 세션 잠금으로 직렬화하지 않습니다.

Pi `run`/`upload --chunk-bytes N`과 서버 `serve --max-chunk-bytes N`은 양의 정수
바이트 수이며 기본값은 각각 4194304(4 MiB)입니다. 서버 최대값은 송신 청크 크기 이상이어야
합니다. Pi `run`/`upload --parallel N`과 서버 `serve --concurrency N`은 각각 양의 동시
요청 수를 설정하며 기본값은 둘 다 8입니다. 범위 크기와 동시 요청 수는 측정된 최적값이나
처리량 보장이 아닌 조정 가능한 출발점입니다. 수집·네트워크·서버·저장 공간의 실제 여유를
관찰하며 조정하세요.

worker는 세션별로 한 작업만 실행해 순서와 parser 상태를 지키고 서로 다른 세션은 여러 프로세스에서 처리합니다. Compose의 `CAN_FILE_WORKERS`(기본 4)는 이 병렬도를 설정합니다. 한 세션의 처리량을 그 수만큼 높이는 옵션은 아닙니다. Pi 파일 본문·디코드 위치·downstream ACK·회수 기록에는 SQLite outbox나 cursor를 사용하지 않습니다.

별개인 **v2 → v3 프로토콜 전환**에서는 v3가 v2에 자동 fallback하지 않습니다. 전환 시 capture는 계속 두고
기존 uploader를 중지한 다음 receiver와 worker를 함께 중지·교체하고 v3 uploader를 시작합니다.
Pi identity 상태, `.committed`, 원본 및 archive·cursor·outbox를 보존합니다. 기존 v2 offset은
과거 ACK 위치로 이관할 뿐 SHA 일치를 증명하지 않고, 이미 회수된 바이트도 복원하지 않습니다.
이전 SQLite spool의 import cursor는 서버 ACK가 아니므로 재개 위치로 쓰지 않습니다.
기존 `/v1/logs`는 이전 클라이언트·복구 재전송용 수신 계약으로 계속 지원합니다.

v3의 연속되지 않은 수신 범위가 남은 상태에서 v2 receiver로 롤백하면 이전 복구가 ACK된
데이터를 잘라낼 수 있습니다. **직접 파일 모드로 표시되지 않은 볼륨에만** 해당하는 오프라인 롤백에서도 writer를 멈추고 모든 범위가 연속 prefix로 합쳐졌거나 검증된 절차로 안전하게 변환된 것을 확인해야 합니다.

#### 직접 디코드, checkpoint 및 원본 회수

직접 worker는 입력 identity를 고정하는 offset 0 checkpoint를 먼저 저장합니다. 처리 위치는 signal과 `vehicle_signal_dirty` 갱신의 전체 ACK를 받은 뒤에만 세션별 `.decode.json`에 원자적으로 기록하고, 파일과 부모 디렉터리를 동기화합니다. checkpoint에는 byte offset, 다음 순번·시각, parser 상태, epoch, serial 파일 dev/inode와 회수 위치가 포함됩니다. 이 checkpoint가 내구성 있게 저장된 뒤에만 Linux hole punching으로 완료된 serial prefix의 블록을 회수합니다. 파일 논리 크기와 v3 수신 ACK offset은 유지하며, 회수된 범위의 재전송은 `409`로 거절합니다.

checkpoint 저장 전에 실패하면 같은 줄을 같은 Greptime PK·정수 ns timestamp·event ID로 재시도합니다. 저장 후 회수 전후에 실패하면 이미 ACK된 구간을 재해석하지 않고 checkpoint가 증명하는 범위의 회수를 마칩니다. 미처리·미ACK·부분 줄은 회수하지 않습니다. 정의·파일 identity·checkpoint가 맞지 않으면 상태를 초기화하지 않습니다. 회수한 바이트는 복원할 수 없고 Greptime 신호는 raw frame의 대체본이 아닙니다. SQLite 캐시 한도나 Pi의 protobuf 큐 한도는 서버 `/data/files` 용량을 제한하지 않으므로 별도로 디스크 여유를 감시하세요.

CLI `status`와 receiver `/status`의 `direct_file`은 직접 모드 마커가 있는 경우에만 나타납니다. `decoded_chunks`, `acked_rows`, `acked_bytes`, `reclaimed_bytes`는 세션 식별자 없이 checkpoint를 합산한 값입니다. `committed_bytes`는 연속 수신량, `acked_bytes`는 downstream ACK된 serial prefix입니다. `decode_backlog_bytes`와 `reclaim_backlog_bytes`는 확인할 수 있는 범위의 바이트입니다. `isolated_sessions`는 이 합계·검사에서 제외한 격리 세션 수(0 또는 1)만 표시합니다. `complete=false`는 격리되지 않은 비어 있지 않은 세션의 checkpoint가 없거나 읽기·검사 오류가 있음을 뜻하므로 이 합계를 완전한 전체값으로 해석하지 마세요. 기존 SQLite `status` 필드, storage-metrics의 archive 지표와 `can-backup` counter에서 **직접 파일 진행량은 unknown**입니다. 레거시 counter에 남은 전환 전 값이나 0을 직접 모드의 진행·적체·복구 지표로 쓰지 마세요.

#### 레거시 `/v1/logs` SQLite 원본 처리 캐시

`serve`와 `work`의 `--raw-cache-mib` 및 Compose의 `CAN_RAW_CACHE_MIB` 기본값은 **256 MiB**입니다. SQLite 본체는 모든 쓰기 연결의 `max_page_count`로 제한합니다. 수신은 디코딩·outbox용 25% 공간을 남기고, 부족하면 `503 raw_cache_full`로 거절하여 클라이언트가 재시도하게 합니다. 디스크 전체 용량과 `/data/files` 크기의 상한은 아닙니다.

worker는 signal·dirty 알림의 전체 ACK로 outbox가 비었을 때, 모든 등록 epoch가 디코딩한 원본 prefix를 호출당 최대 10,000청크씩 정리합니다. ACK 유실 재시도용 tail은 세션별 최대 10,000청크를 유지하되, 전체 raw payload가 DB 상한의 ¼을 넘으면 짧은 세션을 포함한 완료 prefix도 추가 정리합니다. 미처리 원본은 이 예산 때문에 삭제하지 않으며, 한 번에 정리할 수 없는 초과분은 다음 호출에서 계속 회수합니다. parser tail·미완료 청크·실패 outbox와 세션 순번은 유지합니다. 신호를 만들지 않는 원본도 주기적으로 정리합니다.

캐시 모드는 `auto_vacuum=FULL`로 commit 시 파일의 빈 페이지를 회수하고, `DELETE` journal로 WAL의 별도 누적을 피합니다. rollback journal은 트랜잭션 동안 임시 공간을 사용합니다. 기존 DB에 처음 적용하면 `VACUUM`으로 형식을 변환하므로 두 역할을 멈추고 충분한 임시 디스크 공간을 확보하세요. 기존 미처리 DB가 상한보다 크면 시작을 거부하며 자동 삭제하지 않습니다.

`status.raw_chunks`는 누적 수신량, `retained_raw_chunks`는 실제 보존 청크, `pruned_chunks`는 정리량, `raw_bytes`는 보존 중인 payload bytes입니다. `max_database_bytes`는 설정된 본체 상한입니다. 정리된 순번의 인증된 재전송은 새로 저장하지 않고 ACK합니다. 해당 원본은 이미 없어 bytes 충돌 비교를 할 수 없으며, 보존 중인 순번의 충돌 검증은 유지합니다.

정리된 과거의 새 epoch 재해석은 `re-decode_requires_unpruned_raw`로 거절합니다. `--raw-cache-mib 0`은 SQLite 캐시의 크기 제한과 자동 정리를 끕니다. 기본 `re-decode`와 프로그램에서 직접 만든 `Archive`는 SQLite의 무제한 모드이며, 정리된 원본을 복구하지는 못합니다.

CAN OTLP 요청은 최대 10,000레코드이며, 요청 본문은 gzip 해제 후에도 2 MiB 이하여야 합니다. 레코드 상한과 바이트 상한을 모두 만족해야 수신합니다.

디코딩은 쓰기 잠금 밖에서 최대 1,000청크·2,000출력 행을 준비하고, 청크 사이의 경과 시간이 50ms를 넘으면 다음 commit으로 넘깁니다. 조밀한 청크도 parser 상태와 frame 경계 cursor로 이어서 처리하므로 한 청크의 모든 신호를 메모리에 펼치지 않습니다. commit 전 각 세션의 기존 cursor·상태를 다시 확인하며, parser 상태·decode cursor·outbox는 한 트랜잭션에서 함께 commit하거나 rollback합니다. 개별 frame·commit 시간을 포함한 엄격한 50ms 상한은 아니며 `synchronous=FULL`은 유지합니다.

단일 ordered 디코더와 단일 업로드 워커는 같은 영속 outbox를 독립적으로 처리합니다. Greptime 응답이 지연되어도 디코딩은 계속됩니다. 업로드는 최대 20,000행과 URL-encoded HTTP body 4 MiB를 모두 만족하는 가장 긴 순서 보존 prefix를 전송하며, 배치를 채우려고 기다리지 않습니다. `--outbox-limit`은 1–20,000행, `--max-body-bytes`는 body byte 예산입니다. 한 행만으로 byte 예산을 초과하면 `greptime_row_too_large`로 남기고 해당 행을 건너뛰거나 삭제하지 않습니다. DB 요청의 `--greptime-timeout` 기본값은 60초이며, `serve`의 ingress socket `--http-timeout` 기본값 15초와 별개입니다. `--greptime-timeout`·`--outbox-limit`·`--max-body-bytes`·outbox watermark·재시도 간격은 `work` 옵션입니다. 전체 행 수가 ACK된 배치만 outbox에서 제거하고, 오류·부분 ACK·`greptime_timeout`은 배치 전체를 보존합니다. 정수 nanosecond는 `TIMESTAMP(9)` 대상 column에 정수 literal로 전달하여 정밀도를 유지하면서 GreptimeDB 1.2.1의 literal INSERT fast path를 사용합니다. 정상 종료는 진행 중인 업로드 완료 또는 DB timeout까지 archive 소유권을 유지합니다. SQLite 원본의 수신 ACK는 Greptime 저장 완료를 뜻하지 않습니다.
빈 outbox를 조회한 직후 디코더가 새 행을 추가해도 크기 초과로 분류하지 않고 다음 검사에서 처리합니다.

signal 행의 전체 ACK 뒤 같은 시간창의 `vehicle_signal_dirty` 갱신까지 ACK되어야 outbox에서 제거합니다. 알림 실패는 `dirty_notify_failure`로 남고 signal 재전송은 같은 event ID로 중복 제거됩니다. 이 알림은 Pi worker의 ACK 계약에 포함됩니다. 서버의 정기 집계는 CAN 알림을 소비하지 않습니다.

레거시 `status` 필드는 영속 누적 counter와 indexed cursor를 사용하며 원본 전체를 매번 세지 않습니다. `last_receive_ns`, `last_decode_ns`, `last_full_ack_ns`는 각각 SQLite raw 수신·해석·signal 및 dirty 알림 전체 ACK 시각입니다. storage-metrics는 raw volume을 read-only로 읽어 SQLite raw/WAL/outbox, 파일시스템 여유와 제한된 오류 종류를 노출합니다. 누락·읽기 실패는 unknown이고 빈 정상 레거시 큐만 0입니다. SQLite 수신·디코드 commit 전 기본 64 MiB 여유에 staged write 예산을 더해 확인하며, 부족하면 `archive_disk_reserve`로 거부하고 기존 raw/outbox를 보존합니다. 이미 ACK된 outbox는 공간을 회수할 수 있도록 이 reserve 때문에 삭제가 막히지 않습니다.
아카이브 파일의 크기·수정 시각은 scrape마다 한 번의 `stat` 결과에서 함께 읽습니다. SQLite 지표는 매번 새 읽기 전용 스냅샷으로 조회하며, 지표를 캐시하지 않습니다.
`status`의 레거시 집계는 트리거 유지 `decode_epoch_state` 한 테이블과 영속 counter(`raw_chunks`, `sessions_total`, `outbox_rows`)만 읽습니다(O(보존 epoch 수), SQLite 세션/raw/decode 전체 스캔 없음). `active_epoch`는 `register_epoch`가 선택한 명시적 epoch이며 최신 rowid 추정이 아닙니다. `remaining_chunks`는 영속 전체 raw에서 epoch 처리량을 뺀 파생값이므로 raw 수신은 배치당 한 번의 counter 증가만 수행합니다. 각 epoch는 현재 처리 backlog(`active_backlog_chunks`)·이전 epoch 잔여(`retained_backlog_chunks`)를 구분하며, `decoded_rows_exact`는 완료 행에 미완료 dense 청크의 이미 방출된 `partial_rows`를 더한 값입니다(처리 청크 수는 그대로). 세션별 신호 합계는 명시적 상세 조회(`status --detail`)에서만 집계합니다. exporter 라벨은 고정된 `active`/`retained`, 단계, 오류 종류만 사용하며 epoch·세션·차량 식별자를 노출하지 않습니다.

#### 레거시 CAN SQLite 백업과 복원

DB 오프라인 백업과 별개입니다. `can-backup`은 실행 중인 receiver·worker의 SQLite read transaction을 고정해 backup API로 복사하고 정의 바이트·epoch·cursor·outbox를 함께 검증합니다. live receiver·worker나 DB를 중지할 필요가 없습니다. `CAN_STORAGE_TYPE=File`은 로컬 보관만 하며, off-host 보관에는 `CAN_STORAGE_TYPE=S3`와 기존 S3 설정, live prefix와 겹치지 않는 `CAN_S3_BACKUP_PREFIX`를 지정합니다. tar·SHA256 sidecar·manifest·COMPLETE는 명시적 `ChecksumSHA256` PUT 응답과 HEAD checksum·크기로 검증합니다. 서버 checksum 부재·불일치·미지원은 로컬 archive를 보존하고 실패하며 metadata-only 성공이나 검증용 전체 GET fallback은 없습니다. 원격 자동 GC는 하지 않으며 복원 다운로드와 로컬 SHA256 검증은 유지합니다.

스냅샷 SHA-256은 SQLite 사본을 tar에 넣으면서 계산해 해시만을 위한 전체 재읽기를 생략합니다. 고정 스냅샷 복사, 압축 archive의 별도 해시, 크기 제한과 복원 검증은 유지합니다.

**`can-backup`은 레거시 SQLite와 정의만 백업합니다.** `/data/files`의 직접 수신 파일·수신 원장·`.decode.json` 및 볼륨 루트의 `.can-file-mode.json`은 포함하지 않습니다. DB 백업이나 `can-backup` 성공을 직접 파일 복구 또는 Pi 원본 삭제의 근거로 쓰지 마세요.

```bash
docker compose --env-file .env --profile backup run --rm can-backup backup
# 새 복원 대상 두 볼륨에 writer가 없음을 확인한 뒤 실행합니다.
BACKUP_OFFLINE_CONFIRMED=1 \
  docker compose --env-file .env --profile backup run --rm can-backup restore
```

복원 대상은 `CAN_RESTORE_RAW_VOLUME`과 `CAN_RESTORE_DEFS_VOLUME`의 **별도 빈 볼륨**입니다. 기본 이름은 `${COMPOSE_PROJECT_NAME}_can-restore-raw`와 `${COMPOSE_PROJECT_NAME}_can-restore-defs`입니다. 레거시 SQLite 복원 전용이며 직접 파일 볼륨을 대체할 수 없습니다. `CAN_BACKUP_FILE`로 완료 백업을 선택할 수 있습니다. CAN 복원의 offline 확인은 두 대상에 대한 확인이며 live 원본의 WAL·소유권 lock은 유지할 수 있습니다. 원본과 같은 대상, 기존 파일이 있는 대상, 사용 중인 대상에는 복원하지 않습니다. 원본의 UID/GID와 `0700` 디렉터리·`0600` 파일 모드를 유지하세요.

복원본의 정의 SHA·연속 seq·epoch·cursor·outbox를 확인한 뒤 운영 볼륨과 분리한 레거시 receiver·worker로 검증하세요. 운영 archive 인계 시 두 역할을 먼저 종료하고 구·신 writer를 병렬 실행하지 마세요. `CAN_BACKUP_RESERVE_BYTES`와 `BACKUP_RESERVE_BYTES`는 각각 CAN·DB staging 예산에 추가할 여유 byte이며 기본 64 MiB입니다. 백업은 snapshot과 압축 작업 공간, 복원은 archive와 해제 파일에 필요한 공간을 사전 검사합니다. 공간 부족을 발견하면 기존 원본·복원 대상 데이터를 변경하지 않습니다.

복원 중 DB나 definition 파일의 복사가 실패하면 이번 작업이 만든 부분 파일을
정리합니다. 공간·I/O 오류를 해결한 뒤 같은 명령으로 재시도할 수 있습니다.
정리 자체가 파일시스템 오류로 실패해 잔여 파일이 있으면 기존 non-empty 거부는
유지되므로, 대상 상태를 확인하기 전 강제로 덮어쓰지 마세요.

복원끼리는 raw·definitions 대상 디렉터리의 POSIX inode 잠금을 빈 대상 검사부터
최종 rollback까지 유지합니다. 둘 중 한 대상만 공유해도 경쟁 복원을 거부하며,
실패한 작업이 다른 복원의 결과를 삭제하지 않습니다. receiver/worker의
offline 확인은 별도 조건이며, 이 잠금을 사용하지 않는 외부 writer는 보호하지 않습니다.

`python -m tests.test_can_receiver_compose`는 별도 Docker 프로젝트와 합성 정의로 실제 receiver·worker 및 GreptimeDB를 시작합니다. OTLP 영속 ACK·재시작, 파일 수신과 실제 signal·dirty ACK, 처리 후 공간 회수·offset 유지, 재전송과 추가 적재를 검사한 뒤 소유 볼륨만 제거합니다. 운영 원본과 자격 증명을 사용하지 않습니다.

#### 직접 파일 복구용 오프라인 전체 볼륨 백업

receiver, worker, 그 밖의 raw 볼륨 writer를 모두 정상 종료한 상태에서 raw 볼륨 전체를 파일시스템 수준으로 백업하세요. SQLite와 journal, capture·serial·events, 수신 원장과 메타데이터 버전, `.decode.json`, `.can-file-mode.json`을 같은 시점에 확보합니다. sparse extent와 소유권·private 모드를 보존하고 정확히 같은 정의 바이트·SHA-256·epoch를 별도로 보관하세요. Greptime도 [오프라인 DB 백업](#백업) 절차로 같은 복구 지점에서 확보하세요. checkpoint는 DB가 해당 prefix를 ACK했다는 기록이므로 더 오래된 Greptime 복원본과 조합하면 이미 회수되어 재전송할 수 없는 행을 잃을 수 있습니다.

재기동 전 원본이 아닌 격리 환경에서 백업 무결성, 수신 원장·checkpoint, 정의 pin과 Greptime 복구 지점을 확인합니다. checkpoint에는 `st_dev`/`st_ino`가 들어 있으므로 일반 파일 복사나 새 볼륨에 tar를 푼 결과는 직접 복원본으로 사용할 수 없습니다. 파일 identity가 유지됨을 실제로 검증한 복원만 사용하세요. 불일치 시 원본을 보존하고 기동을 중지합니다. identity를 수동으로 바꾸거나 checkpoint·마커를 제거하지 마세요. 백업 이후 Pi가 ACK받고 삭제한 원본이나 이미 hole punching된 원본은 이 복구로 다시 생기지 않습니다.

#### 기존 CAN 볼륨의 직접 파일 처리 전환

1. 운영 배포 전 격리된 Linux raw 볼륨에서 해당 파일시스템의 hole punching, 실제 Greptime signal·dirty ACK, checkpoint 재시작, 백업 복구를 검증하세요. 승인된 유지보수 창에서만 작업하고 자동 GitOps 동기화가 중간에 서비스를 올리지 않게 하세요. 기존 raw·definitions 볼륨 이름, private 권한, 인증·identity, 정의 두 파일의 정확한 SHA-256, 활성 epoch를 기록하고 기존 상태의 복구용 백업을 확보합니다.
2. 마커를 쓰기 전, import cursor와 SQLite session의 수신 cursor가 다르거나 완료되지 않은 hole-punch intent가 있으면 **기존 파일 편입·회수가 포함된 레거시 worker**로 먼저 해결합니다. 기존 OTLP에서 먼저 수락한 부분은 동일한 원본을 `/v1/files`로 수신해 importer가 따라잡도록 합니다. 바이트·metadata가 충돌하면 승인된 백업이나 송신 원본을 확인하고, 이미 ACK된 파일이나 SQLite cursor를 덮어쓰지 마세요.
3. 서버의 receiver와 레거시 worker를 정상 종료합니다. capture는 계속해도 되며 수신 공백 중 Pi 원본·진행 상태와 OTLP spool을 보존합니다. 추가 파일 편입 없이 이미 수락한 SQLite decode/outbox를 비워야 한다면, **마커가 없는 상태에서만** 새 Compose worker 명령의 `--file-direct`와 `--session-workers`를 빼고 `work --no-file-import`로 단독 실행합니다. 같은 raw·정의 볼륨 및 Greptime 설정을 쓰고 signal·dirty ACK가 끝난 뒤 이 worker도 정상 종료합니다. 이 모드는 파일 cursor를 따라잡거나 미완료 punch를 끝내는 데 쓰지 않습니다.
4. 오프라인 전체 raw 볼륨과 같은 지점의 Greptime 백업을 확보합니다. 기존 볼륨과 SQLite·파일 원본을 그대로 사용하고 코드·정의를 고정합니다. receiver가 정지한 상태에서 Compose `can-worker`만 먼저 시작합니다. `work --file-direct`의 startup preflight는 파일 편입 이력이 있으면 편입·수락·디코드 cursor(과거 등록 epoch 포함)의 일치, partial 부재, 전체 SQLite outbox drain, capture·수신 원장·파일 identity·회수 기록을 확인합니다. 기존 활성 epoch가 있으면 정확히 같은 정의와 epoch가 필요합니다. import 이력이 없는 파일의 미처리 수신 prefix는 직접 worker가 이어서 처리합니다. preflight가 성공해야 checkpoint와 `/data/.can-file-mode.json`으로 직접 모드를 확정하고 직접 작업을 시작합니다.
5. preflight가 실패하면 receiver를 닫아 둔 채 worker를 멈추고 원인을 해결합니다. 마커 전의 cursor·punch 문제는 레거시 경로에서 해결하고 epoch·정의·identity 불일치는 정확한 원본과 상태를 복구합니다. checkpoint·마커 저장 중 I/O 오류가 나면 레거시 처리를 다시 시작하지 말고 저장장치를 점검한 뒤 그대로 preflight를 재시도합니다. 마커와 `status.direct_file`, worker 기동을 확인하고 receiver를 시작한 뒤 기존 uploader의 v3 ACK, 별도의 Greptime 적재·checkpoint 전진·블록 회수를 각각 확인합니다.

파일 편입 cursor보다 SQLite 수락 cursor가 앞선 것으로 확인된 과거 세션 하나만, 별도 승인 후 private `.env`의 `CAN_FILE_ISOLATE=vehicle/collector/session`으로 지정할 수 있습니다. 기본값은 빈 값이며, 세 항목이 모두 정확히 일치하는 단일 세션만 해당합니다. 그 세션의 기존 수락분을 등록된 epoch에서 끝까지 디코드하고 signal·dirty ACK를 마쳐 전체 outbox가 비어 있어야 하며, 미완료 디코드·회수 기록이 없어야 합니다. 나머지 파일의 preflight 조건은 그대로 적용됩니다. 실제 식별자는 저장소나 로그에 남기지 마세요.

승인된 격리는 직접 모드 마커에 기록됩니다. 이후 환경변수를 지워도 격리가 해제되지 않으며, 다른 값으로 바꿔 다시 시작할 수 없습니다. 격리 세션에는 새 checkpoint를 만들거나 직접 디코드·회수하지 않고, 기존 파일·SQLite·Greptime 기록을 보존합니다. 격리 세션의 `/v1/files` 및 `/v1/logs` 업로드는 거절하며 다른 세션은 계속 처리합니다. 불일치를 없애려고 원본을 삭제하거나 원장·cursor·마커를 고치지 마세요.

**마커가 있으면 구 worker, standalone `work`/`work --no-file-import`, `re-decode`를 실행하지 마세요.** 기존 SQLite와 raw 볼륨을 지우거나 마커를 제거해 이전 모드로 되돌리지 않습니다. 복구한 이력은 새 epoch로 재해석하지 않으며 동일 정의와 활성 epoch에서 checkpoint 이후를 이어갑니다. `/v1/logs`는 독립적인 레거시 세션을 위한 호환 경로입니다. 직접 파일 세션을 OTLP로 바꿔 보내면 동일한 진행 상태를 공유하지 않습니다.

완전한 OTLP ACK는 **서버 raw SQLite의 durable 수락**이지 Greptime commit이 아닙니다. downstream 장애 시 raw와 outbox가 남으며, ACK는 차량 원본 삭제 허가가 아닙니다. SQLite는 위 처리 캐시 정책에 따라 완료 원본만 정리합니다. epoch·정수 nanosecond·quality를 유지하며 `reported_unverified` 등을 집계 편의를 위해 `valid`로 바꾸지 않습니다.

레거시 SQLite 디코더는 세션별 cursor와 기존 `(session, seq)` 인덱스로 후보를 찾아 원본 도착 순서로 처리합니다. 직접 파일 디코더의 진행은 이 cursor나 조회 최적화와 별개입니다.

#### 레거시 CAN outbox 대기열 제한

- decoded outbox 행 수와 canonical UTF-8 바이트에 high/low watermark를 둡니다. 기본값은 행 20000/15000, 바이트 32/24 MiB이며 `CAN_OUTBOX_HIGH_ROWS/LOW_ROWS/HIGH_BYTES/LOW_BYTES`(`work` 플래그 `--outbox-high-rows` 등)로 조정합니다. high에서 **decode만 pause**하고 raw 수신은 기존 reserve/인증/원자적 commit 정책 그대로 계속 받습니다.
- 경계 진동 방지: pause 중에는 행·바이트가 모두 low 이하로 내려가야 재개합니다. 이미 staged된 batch는 최대 한 `DECODE_ROW_BUDGET` batch만큼 high를 초과할 수 있습니다(문서화된 최대 overshoot). ACK 삭제·checkpoint 여유는 disk reserve가 그대로 담당하며, 이 기능은 raw 전체 저장량을 무한히 안전하게 만들지 않습니다.
- commit→wake 힌트(`accept→decode`, `decode→upload`, full-ACK 삭제→decode)는 idle sleep만 건너뛰는 최적화입니다. 분리 실행에서는 `accept→decode` 힌트가 프로세스를 넘지 않으므로(수신 프로세스 내 threading.Event), worker는 주기적 영속 상태 재조회로 새 raw를 발견합니다. `decode→upload`와 full-ACK→decode 힌트는 worker 내부에서 그대로 동작합니다. SQLite 상태가 최종 근거이므로 notify 유실·restart·race에서도 주기적 테이블 재조회로 진행합니다. 실패한 downstream은 자체 retry 간격으로만 재시도하고 신규 raw 알림마다 busy retry하지 않습니다.
- 바이트 카운터(`archive_meta.outbox_bytes`)는 decode-insert와 delete(flush full-ACK) 각각과 같은 transaction에서 유지되며, rollback 시 함께 취소됩니다. 기존 archive는 기동 시 outbox 테이블에서 1회 backfill합니다(`Archive` init의 `_migrate_outbox_bytes`). 핫패스 사용량(`outbox_usage()`)은 archive_meta 카운터를 읽고, 정합 검증용 전체 스캔은 `outbox_table_usage()`를 사용합니다.
- 측정 harness(부모 실행): `python -m unittest discover -s tests -p test_can_backpressure.py`, 저유량 accept→decode→full ACK p50/p95/p99와 장애 중 DB/WAL/outbox 증가·회복 drain rate·raw 수신 지연 비교는 `tools/benchmark_can_pipeline.py` harness로 수행합니다.

## 기존 환경에서 이전

기본 프로필은 `server`입니다. 기존 Pi uploader를 계속 받는 서버는 `server,can-receiver`를 사용합니다. 기존 설정에서 `home`, `mqtt`, `vehicle`, `fleet`, `redecode` 프로필과 이에 해당하는 환경변수·override를 정리합니다. 먼저 아래 순서로 중지 대상과 데이터를 확인하세요.

1. 배포 전에 현재 Compose 프로필, 실행 중인 서비스, 외부 생산자와 대상 볼륨·버킷·prefix를 확인합니다. Fleet 수신기 `tesla-fleet-recorder`, Home Assistant 스크랩 서비스 `alloy-home`, MQTT consumer `telegraf` 등 종료할 경로의 입력을 멈추고 미전송 outbox·버퍼·원본을 확인합니다. Compose 정의가 빠져도 이전 컨테이너나 외부 송신기는 계속 동작할 수 있으므로 해당 컨테이너를 이름과 역할로 확인해 정지합니다. 공용 MQTT 브로커나 Home Assistant 본체를 종료할 필요는 없습니다.
2. 검증된 [오프라인 DB 백업](#백업)을 확보하고 별도 프로젝트에서 복원해 필요한 이력을 확인합니다. 외부 원본, 레거시 CAN SQLite와 직접 파일 볼륨은 각자의 방식으로 별도 백업합니다. 백업에 포함되지 않은 외부 버킷·볼륨까지 복구할 수 있다고 가정하지 마세요.
3. 기존 데이터의 실제 소유권은 읽기 전용 `SHOW TABLES`, `SHOW CREATE TABLE`, 송신 설정과 다운스트림 조회 목록으로 확인합니다. 퇴역한 전용 테이블 후보는 `vehicle_event`, `vehicle_analysis`, `vehicle_agg`, `trip_summary`, `charge_session`, `vehicle_identity`, `vehicle_aggregate_checkpoint`, `home_agg`, `mqtt_consumer`입니다. 이전 수집기가 동적으로 만든 HA/MQTT 테이블 이름과 prefix는 설치마다 다를 수 있습니다. 배포 후에도 기존 테이블은 남습니다.
4. `vehicle_signal`과 `vehicle_signal_dirty`는 Pi worker의 적재·ACK에 필요합니다. CAN이 섞인 테이블 전체를 삭제하지 마세요. 에이전트의 `opentelemetry_traces`, `opentelemetry_logs`, AI 집계·상태와 `raw_retention_watermark`, OTLP 메트릭 및 인프라 수집기가 동적으로 쓰는 Prometheus 메트릭, 실제 백업 세대·공유 SST도 보존합니다. 이름 접두어·최근 데이터 부재만으로 소유권을 판단하지 마세요.
5. 기존 데이터 삭제가 필요한 경우, 보존 기한·대상 테이블이나 행의 출처·시간 범위·참조 여부를 확인하고 승인된 대상만 별도 작업으로 처리합니다. 활성 테이블에 과거 Fleet/VSS와 CAN이 섞여 있다면 먼저 읽기 전용으로 대상 범위와 다음 수집 경계를 검증하세요. 확인할 수 없는 행은 보존합니다. 버킷 prefix·볼륨·논리 테이블을 일괄 삭제하거나 수집 종료를 근거로 보존 기한을 자동 변경하지 마세요. S3 백업 정리는 [세대 보존 정책](backup-retention.md)을 따릅니다.
6. 기동 후 새 에이전트 이벤트의 수신·집계와 운영 지표를 확인합니다. Pi 호환 경로를 쓰는 환경에서는 새 파일의 수신 ACK, Greptime의 signal·dirty 저장, worker checkpoint 전진을 각각 확인하세요. 관측 시각이 과거인 재전송은 해당 세션의 실제 시간 범위에서 조회합니다. 저장소·볼륨과 백업 세대가 유지되었는지도 확인하세요.

## Grafana와 데이터 해석

| 폴더 | 대시보드 |
| --- | --- |
| Datalake | 에이전트 현황 |
| AI | AI 사용량, AI 도구, AI 세션, AI 응답 성능 |
| 운영 | Datalake 상태, Greptime 엔진 운영, 수집기 운영, 저장소 운영 |

`grafana-folders`는 Grafana 준비 후 폴더 API로 계층을 맞춥니다. 기존 AI·운영 대시보드의 UID는 유지합니다. 초기화 작업은 기존 홈·차량 폴더에서 비어 있는 폴더만 정리합니다. 퇴역한 대시보드가 남으면 현재 provisioning에 해당 UID가 없는지 확인한 뒤 승인된 대시보드만 Grafana에서 정리하세요.

- AI 비용은 클라이언트 보고값을 우선하고 적용 가능한 LiteLLM 공개 단가로 보충합니다. 미산정 비용은 NULL이며 추정 합계의 범위는 표본에 따라 달라집니다.
- `기록 없음`은 미관측입니다. 수집 연결, 시간 범위와 필터를 확인하세요. AI 성능 필드의 단위·출처는 [플러그인 수집 계약](../plugins/README.md#성능-필드와-해석)을 따릅니다.
- 기본 `OTEL_TTL`은 빈 값으로 원본 OTel을 무기한 보존합니다. 보존 기간을 줄이면 기존 데이터도 만료될 수 있습니다. 적용 전에 [OTel 보존 절차](otel-retention.md)를 확인하세요.
- 집계 상태는 `backup-data` 볼륨의 `/ops/aggregate-status.json`에 기록하며 storage-metrics가 읽습니다. 마지막 성공 시각은 집계 실행의 신선도를 보여 줍니다. 오래된 성공이나 `running` 값은 현재 컨테이너 상태와 함께 확인하세요. 각 section의 실패는 해당 section과 전체 pass에 기록하며 다음 주기에 다시 시도합니다.
- 복원 성공 시각은 오프라인 무결성 확인과 파일 복원이 끝난 시각입니다. DB 기동, SQL 조회, 새 데이터 수집까지 별도로 확인하세요.

## 백업과 복구

**DB 쓰기를 멈춘 뒤 수행하는 오프라인 작업입니다.** 운영 중인 DB를 복사하는 백업이나 주기 실행 스케줄러는 제공하지 않습니다. 외부 생산자도 정지·버퍼링하고, GitOps 자동 재기동이 백업 중 DB를 시작하지 않도록 조정하세요.

### 백업

서버의 기존 Compose 프로젝트와 `.env`로 실행합니다.

```bash
docker compose --env-file .env stop
BACKUP_OFFLINE_CONFIRMED=1 docker compose --env-file .env --profile backup run --rm backup backup
# 백업 결과와 종료 코드를 확인한 다음 재기동
docker compose --env-file .env up -d
```

`BACKUP_OFFLINE_CONFIRMED=1`은 실제 정지를 대신하지 않습니다. 스크립트는 DB가 응답하면 작업을 거부합니다.

- 백업 범위는 `greptime-data`, `greptime-etc`와 S3 모드의 SST 객체입니다. **Grafana 사용자 설정, Alloy 큐, `.env`, Pi spool과 CAN receiver raw 볼륨은 포함되지 않습니다.** 직접 파일은 [오프라인 전체 볼륨 백업](#직접-파일-복구용-오프라인-전체-볼륨-백업)이 따로 필요합니다.
- S3 모드는 SST를 `<S3_BACKUP_PREFIX>/_sst/` 공유 pool에 증분 저장합니다. 첫 실행에는 기존 SST를 모두 서버 측 COPY하고, 이후에는 bucket·live root/key·크기·원본 ETag가 같은 SST를 재사용해 신규 identity만 복사합니다. 각 세대의 manifest/COMPLETE는 전체 복원 목록을 담으므로 이전 세대 archive를 순차 적용하지 않습니다. 기존 full SST 백업도 복원할 수 있습니다. WAL·설정 tar와 DB offline 조건은 그대로입니다.
- S3 SST는 소스 identity로 주소화한 공유 pool에 HEAD → 조건부 서버 측 COPY → HEAD 검증으로 보관합니다. 비교 가능한 서버 checksum은 대조하지만 primary SST의 checksum 부재는 조건부 identity COPY를 허용하며 내용 digest 증명은 아닙니다. 새 per-SST `.json` 없이 검증된 COMPLETE inventory를 guard당 한 번 읽어 재사용하고, 정규 pool 키로 orphan·GC 재시도를 발견합니다. 원본/복사본 전체 GET은 하지 않습니다. archive·sidecar·manifest·완료 표식 PUT은 응답과 HEAD의 명시적 `ChecksumSHA256` 일치를 요구하며 미지원은 로컬을 보존하고 실패합니다(GET fallback 없음). live prefix와 `S3_BACKUP_PREFIX`는 겹치면 안 됩니다.
- backup/retention은 `_locks/` claim으로 직렬화하고 복원은 세대 `refs/`로 참조를 보호합니다. 승인된 retention만 남은 세대가 참조하지 않는 pool 객체를 정리합니다. 강제 종료 시 남은 claim/ref는 자동 만료시키지 않으며, 소유 작업의 종료를 확인하기 전에는 제거하지 마세요. 공급자의 강한 LIST/GET 일관성이 전제입니다.
- retention/GC의 같은 잠금·평가 단계에서는 상위 prefix 조회에 포함된 SST pool 목록을 함께 사용합니다. 세대 삭제 뒤에는 새 목록으로 다시 평가하며, 참조 보호·보조 객체 검증·삭제 후 확인은 생략하지 않습니다.
- inventory JSON(`manifest.json`의 archive 내/원격 사본과 `COMPLETE`)은 **각각 비압축 UTF-8 64 MiB 이하**여야 합니다. 백업 생성과 로컬·원격 복원에 같은 한도를 적용하며 초과한 백업은 성공으로 보고하지 않습니다. 8,000개 이상의 SST도 이 바이트 한도 안이면 복원할 수 있습니다. checksum sidecar는 1 MiB 이하입니다. JSON 읽기는 한도와 chunk 크기로 제한하고 원격 응답 스트림은 성공·실패 모두 닫습니다. **archive 전체나 SST 데이터 총량에는 이 JSON 한도를 적용하지 않습니다.**
- `BACKUP_KEEP=7`과 `CAN_BACKUP_KEEP=7`은 실패 업로드를 포함한 **로컬 보관 세대의 하드 상한**입니다. 성공 뒤 기존 archive를 자동 삭제하지 않고 다음 생성을 거절합니다. 로컬 바이트는 각각 기본 100 GiB이며 `BACKUP_LOCAL_MAX_BYTES`와 `CAN_BACKUP_LOCAL_MAX_BYTES`로 조정합니다. 공유 SST 백업·retention의 잠금은 같은 backup prefix에만 적용하며, CAN 업로드나 다른 prefix의 작업을 버킷 단위로 직렬화하지 않습니다. 원격 저장량 하드 상한은 제공하지 않습니다. 자동 retention 평가·삭제는 없고 별도 승인된 명시적 `retention enforce`만 세대 retirement·미참조 pool GC를 수행합니다. [원격 보존 정책](backup-retention.md)을 확인하고 복구 prefix에 임의 만료 lifecycle을 설정하지 마세요.

### 새 프로젝트로 복원

기존 프로젝트는 정지한 채 두고 **미사용 프로젝트 이름**과 빈 대상 볼륨을 사용하세요. S3 모드에서는 같은 스토리지 설정으로 원격 백업을 가져올 수 있습니다. `BACKUP_FILE`은 백업 ID/이름으로 지정할 수 있으며, 생략하면 최신 완료 백업을 선택합니다.

```bash
COMPOSE_PROJECT_NAME=datalake-recovery BACKUP_OFFLINE_CONFIRMED=1 \
  docker compose --env-file .env --profile backup run --rm backup restore
# 복원 성공을 확인한 뒤 동일한 프로젝트 이름으로 시작
COMPOSE_PROJECT_NAME=datalake-recovery docker compose --env-file .env up -d
```

복원은 비어 있지 않은 대상 볼륨을 거부하며 강제 덮어쓰기 옵션은 없습니다. 같은 S3 live prefix를 쓰는 기존 DB와 복원 DB를 동시에 실행하지 마세요. 복원 후 현재 `.env`로 인증 설정이 다시 생성됩니다.

File/S3 모두 로컬 대상 디렉터리의 POSIX inode 잠금을 빈 대상 검사 전에 잡고
설치·rollback이 끝날 때까지 유지합니다. 경로 별칭이나 겹치는 대상도 잠금으로
검사하며, 대상 안에 별도 lock 파일을 남기지 않습니다. 잠금을 지원하는
파일시스템과 같은 잠금 규칙을 사용하는 복원 도구가 필요합니다.

동일 버킷·정규화된 S3 live root의 복원은 원격 claim으로 직렬화합니다.
backup prefix가 달라도 같은 live root라면 두 번째 복원을 거부하며, claim은
원격 SST 처리부터 로컬 설치와 실패 rollback이 끝날 때까지 유지됩니다.
버킷의 `.datalake-restore-locks/`는 예약된 control 경로이므로 live/backup
prefix로 사용하지 마세요. 이 보호는 강한 PUT/LIST 일관성과 모든 복원 도구의
같은 프로토콜 사용을 전제로 합니다. 강제 종료로 남은 claim은 소유 프로세스가
끝났음을 독립적으로 확인한 뒤에만 수동 제거하세요. 서로 겹치는 별도 root나
실행 중인 외부 DB writer까지 보호하지 않으므로 기존 offline 조건은 유지됩니다.

성공한 복원은 백업 볼륨의 `BACKUP_DIR/restore-verification.json`에 `{timestamp_seconds, backup_id}`를 atomic 교체로 기록합니다. 이는 archive SHA256·크기, SST HEAD identity·크기(기존 SHA256 형식의 SST 백업은 종전 hash 검증)와 대상 파일 복원이 끝났다는 **마지막 오프라인 성공 기록**이며, DB 재기동·SQL 조회·데이터 수집이 정상이라는 증거가 아닙니다. 실패하면 이전 성공 기록을 유지하고 파일이 없으면 검증 이력은 unknown입니다. 최신 복원 시도가 성공했다는 뜻으로 해석하지 말고 종료 코드도 확인하세요.

`File` 모드에서 같은 호스트의 백업을 사용하려면 기존 백업 볼륨의 실제 이름을 `BACKUP_VOLUME_NAME`에, `BACKUP_VOLUME_EXTERNAL=true`를 복구용 환경설정에 지정하세요. 다른 호스트로 옮길 때는 백업 archive와 checksum도 안전하게 이전해야 합니다.

**`docker compose down -v`는 복구 절차가 아닙니다.** 사용 중인 데이터 볼륨을 삭제하지 마세요.

## 문제 해결

| 증상 | 먼저 확인할 항목 |
| --- | --- |
| 서버가 시작되지 않음 | `db-init`, `db-schema` 종료 코드·로그, 필수 인증, S3 HTTPS endpoint·region |
| 초기화 컨테이너가 종료됨 | `Exited (0)`이면 정상. 상시 서비스와 구분 |
| 원격에서 Grafana/수집기에 접속 불가 | loopback 바인딩, SSH 터널, 실제 포트, 방화벽 |
| OTLP 401 | DB/Grafana 계정이 아닌 `OTLP_USER` / `OTLP_PASSWORD` 사용 여부 |
| 플러그인 설치 후 데이터 없음 | 재시작·훅 승인, 에이전트 장비 기준 endpoint, 실제 새 세션, 집계 주기 |
| Pi에서 ACK를 받았으나 DB에서 신호가 안 보임 | `can-worker` 로그, `status.direct_file`의 decode backlog, 실제 관측 시간으로 좁힌 SQL 조회 |
| 저장소 변경 후 preflight 거부 | 기존 볼륨에 다른 스토리지를 연결했는지 확인. 강제 우회 대신 새 볼륨 복원 |
| 백업·복원 거부 | DB 실제 정지, 오프라인 확인 플래그, 빈 복원 대상, S3 객체 충돌 |

진단 로그를 공유할 때도 토큰·비밀번호·인증 헤더·개인 데이터가 포함되지 않았는지 확인하세요.

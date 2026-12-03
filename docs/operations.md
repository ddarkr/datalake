# 설치와 운영

[doda_datalake 소개](../README.md) · [개발과 검증](development.md) · [Tesla Fleet Telemetry](tesla_fleet.md)

이 문서의 명령은 별도 안내가 없으면 저장소 최상위 디렉터리에서 실행합니다.

## 서버 시작하기

### 1. 준비

- Docker Engine과 `configs.content`를 지원하는 최신 Docker Compose 플러그인.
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

- `server`는 `aggregate`를 포함하며 기본 300초 간격으로 AI/log/home/차량 요약과 조건을 충족하는 비-CAN 배터리 분석을 실행합니다. CAN은 기존 dirty/checkpoint 메타데이터에 따라 분·시간 rollup과 주행·충전 요약을 갱신하며 자동 배터리 분석에서는 제외합니다. 긴 기간 차트가 자동으로 raw로 대체된다고 가정하지 마세요.
- `min_compaction_interval=30m`, `schedule_compaction_after_edit=true`로 자동 컴팩션 예약의 최소 간격을 둡니다. 이 설정은 모든 테이블에 적용되며 입력이 계속되는 동안에도 컴팩션이 실행될 수 있습니다. 입력 종료 감지나 유예 시한이 아니고, 간격 만료만으로 새 예약을 보장하지 않습니다. flush·파일 추가 등 후속 계기와 엔진의 후보 조건이 필요합니다. 수동 compaction과 이미 진행 중인 작업에도 일괄 정지 보장은 없습니다.
- 시작 시 인덱스 선다운로드는 끄고(`preload_index_cache=false`), 읽은 파일의 캐시 재사용을 위한 refill은 켭니다(`enable_refill_cache_on_read=true`). refill을 끄면 반복 조회에서 같은 파일의 범위 GET이 늘어날 수 있습니다. 반대로 일부 데이터만 읽는 첫 조회에서는 전체 파일 refill이 다운로드를 늘릴 수 있으므로, 모든 조회가 더 저렴해진다는 뜻은 아닙니다.
- 스키마 초기화는 각 테이블의 `DESCRIBE`로 확인하며, 재배포 때 raw 테이블의 `SELECT 1 ... LIMIT 1`을 실행하지 않습니다. manifest·백업 완료 기록 등 metadata/control 읽기는 남을 수 있습니다.
- 전체 버킷 inventory는 `STORAGE_METRICS_INTERVAL_SEC=0`으로 기본 비활성화합니다. 로컬 디스크·수집·저장된 status 메트릭은 유지하고 버킷 총량은 unknown으로 남깁니다. 필요하면 양수 간격(예: `3600`)으로 명시적으로 켜되, 기존 `.env`에 이미 양수가 있으면 그 값이 우선합니다. 버킷 inventory가 없을 때 무료 allowance/비용 전망은 정확한 버킷 크기에 기반한 값이 아닙니다.
- raw uploader의 별도 inventory도 `RAW_INVENTORY_INTERVAL_SEC=0`이 기본이며, 이때 inventory thread와 버킷 LIST는 실행하지 않고 버킷 크기·객체 수·관측 시각은 unknown, inventory success는 inactive(0)로 남깁니다. 양수(예: `3600`)는 업로드와 독립된 주기 inventory를 켜며 기존 `.env`의 양수 override는 유지됩니다. 음수는 작업과 thread 시작 전에 거부합니다. 업로드용 S3 client와 PUT/HEAD checksum 검증, 재시작 replay, 검증 후 로컬 GC는 그대로 유지하며, checksum을 증명할 수 없을 때 GET 본문 검증으로 우회하지 않고 로컬 원본을 보존합니다.

컴팩션을 미루면 **SST 파일·중복 버전·만료 파일의 공간과 조회 비용이 증가할 수 있습니다.** 같은 조회 범위에 겹치는 SST가 많아지면 동시 조회 파일 한도에 도달할 수 있으므로 파일 겹침·조회 오류·디스크 여유를 함께 관찰하세요. 기본 30분은 다운로드나 파일 수의 상한이 아닙니다. 정상 집계 스케줄은 Home의 `HOME_RAW_TTL` 정리와 aggregate retention watermark 갱신도 수행합니다. 엔진 TTL은 엄격한 삭제 기한을 보장하는 수단이 아니므로 용량·파일 수·조회 지연과 별도로 실제 보존 요구를 확인하세요.

고정 버전의 [자동 컴팩션 간격 검사와 수동 요청 경로](https://github.com/GreptimeTeam/greptimedb/blob/179ff8e5099d35e217a5ffeb6e4096405824dd6c/src/mito2/src/worker/handle_compaction.rs)를 기준으로 한 정책입니다. 이후 엔진 버전으로 올릴 때는 이 경계와 로컬 실증을 다시 확인하세요.

**기존 환경 이전:** `.env`에 명시된 `GREPTIME_MIN_COMPACTION_INTERVAL`은 새 기본값보다 우선합니다. `0m`이나 `36500d`를 명시한 기존 환경에는 자동 적용되지 않으므로, 별도로 승인된 배포에서 원하는 값을 설정하세요. 기존 `COMPOSE_PROFILES=server,analytics`는 `server`로 바꾸고 Home/MQTT 등 실제 사용하는 다른 프로필은 유지합니다. 새 배포 파일과 설정 재생성, GreptimeDB 재기동이 필요합니다. 호스트 차단기를 사용하는 경우 계획 정지·재개 절차와 누적 원장을 보존하세요. 저장소 checkout에서 생성 파일을 갱신할 때는 `python3 tools/render.py`를 사용합니다. 이 문서 변경 자체는 운영 배포나 중지된 서버의 재기동을 승인하거나 수행하지 않습니다. 저장소 식별자·볼륨·런타임 데이터·비공개 배터리 교정은 그대로 보존하세요.

수동 one-shot은 정기 스케줄을 대신 켜는 방법이 아닙니다. **DB와 초기화가 준비되어 있고 정기 aggregate 스케줄러가 실행되지 않는, 별도로 승인된 유지보수 창에서만** 다음 명령을 사용하세요. 정상 `server`가 실행 중이면 정기 pass에 맡기고 별도 작업을 시작하지 마세요. `--no-deps`는 중지된 DB·초기화 서비스를 시작하지 않으며, `AGG_RUN_ONCE=1`은 한 pass 뒤 종료하므로 별도 상주 스케줄러를 만들지 않습니다.

```bash
docker compose --env-file .env --profile server \
  run --rm --no-deps -e AGG_RUN_ONCE=1 aggregate
```

`greptime-data`의 영속 디스크 캐시에는 flush·자동 compaction 출력이 저장되고 S3로 업로드됩니다. 별도 동기화기나 전체 객체 GET 검증은 추가하지 않습니다. `GREPTIME_PAGE_CACHE_SIZE`는 메모리 캐시이므로 디스크 캐시 용량을 대신하지 못합니다.

GreptimeDB 1.2.1의 [디스크 캐시 분할](https://github.com/GreptimeTeam/greptimedb/blob/179ff8e5099d35e217a5ffeb6e4096405824dd6c/src/mito2/src/cache/file_cache.rs#L292-L301)은 Parquet와 Puffin 인덱스에 별도 예산을 배정합니다. 기본 10GiB는 Parquet 약 8GiB와 인덱스 약 2GiB여서 **10GiB SST 전체를 상주시키는 설정이 아닙니다.** 동시에 처리하는 입력과 새 compaction 출력, 다른 테이블 및 잔존 캐시 파일을 고려해 작업 집합에 맞춰 조정하세요. WAL·로그·임시 파일 공간도 별도로 필요하므로 캐시 상한은 전체 로컬 디스크 상한이 아닙니다. 기본 page cache 512MB·write buffer 128MB·디스크 쓰기 캐시 10GiB와 기존 명시적 override를 유지하며, 작은 로컬 실험의 캐시 크기를 운영 권장값으로 적용하지 않습니다.

작업 캐시에 없는 차가운 이력, 과거 입력의 재전송·수정, 집계·컴팩션 및 재시작·복구는 S3 다운로드를 발생시킬 수 있습니다. 캐시 크기가 보존 이력보다 작아도 운영할 수 있지만, 모든 작업의 cache hit나 egress 0·특정 절감률·청구 상한을 보장하지 않습니다.

`greptime-data` 볼륨과 `/data/cache/object/write`를 재배포·재시작 사이에 보존하세요. 캐시를 지우거나 볼륨을 교체하면 집계·compaction만으로도 다시 다운로드할 수 있습니다. 재시작 시 캐시 복구는 비동기이므로 파일 보존만으로 즉시 cache hit를 보장하지 않습니다. 저장소 종류·endpoint·버킷·prefix는 변경하지 않습니다.

적용 전에는 [로컬 S3 실증](development.md#조회-외-s3-다운로드-실증)을 실행하고, 허용된 운영 재기동 후에는 실제 수집·집계·compaction 중 `opendal_operation_bytes_sum{operation="read",scheme="s3"}` 증가량을 관찰하세요. 캐시 부족·유실은 다시 다운로드하는 정상 복구 경로이므로 이 구성은 비용의 절대 상한이 아닙니다. 서버가 중지된 상태라면 설정 검토만으로 재기동이 허용되지는 않습니다.

#### 호스트 다운로드 차단기

`scripts/storage/egress_guard.py`는 Compose 밖에서 실행하는 선택적 안전장치입니다. 한국 시간 하루의 DB native S3 read가 **50 GB 이상이면 Telegram 경고만**, **200 GB 이상이면 프로젝트 전체 정지와 긴급 알림**을 실행합니다. **KST 달력월 2400 GiB**에 도달해도 정지하며 다음 날 수동 재개로 우회할 수 없습니다. GB는 1,000,000,000 byte, GiB는 1,073,741,824 byte입니다. 정상 조회와 반복 다운로드는 구분하지 않습니다. 계측 중단·카운터 초기화·DB 인스턴스 변경도 프로젝트를 중지하고 잠급니다. `backup`, `can-backup`, `raw-uploader`, `redecode`는 DB 계측에 포함되지 않으므로 감시 중 실행하면 프로젝트를 중지합니다. 해당 작업에는 별도로 승인하고 계측하는 유지보수 창이 필요합니다.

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

`storage-metrics`는 CAN 원본 볼륨을 읽기 전용으로 관찰합니다. 외부 볼륨은 Compose가 만들거나 삭제하지 않으므로 첫 기동 전에 준비하세요. CAN 수집을 사용하지 않으면 빈 볼륨이며 해당 지표는 unknown입니다. 아래는 기본 이름입니다. `.env`에서 `CAN_RECEIVER_RAW_VOLUME`을 바꿨다면 그 이름을 사용하세요.

```bash
docker volume create datalake_can-receiver-raw
```

아래 일괄 기동은 이미 준비된 프로필에만 적용합니다. `can-receiver`를 처음 켜거나 기존 SQLite 파일 편입 볼륨을 새 worker로 전환할 때는 일괄 기동·자동 동기화 전에 [CAN 기동·전환 절차](#별도-can-uploader의-서버-receiver)를 따르세요.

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

[플러그인 설치·연결 가이드](../plugins/README.md)에 Codex, OMP, opencode2, Claude Code와 AGY CLI 연결 절차가 있습니다. Hermes는 [별도 native 플러그인 가이드](../plugins/hermes/README.md)를 사용하며 공통 설치기가 활성화하지 않습니다. Node.js 22 이상이 필요하며, 설치·설정 명령은 기본적으로 미리보기이고 `--apply`로 적용합니다.

- 플러그인은 세션·토큰·도구 실행 **메타데이터**를 전송합니다. 프롬프트, 답변·추론 원문, 도구 인자·결과, 파일 내용은 전송 대상에서 제외합니다.
- 서버 `.env` 전체를 에이전트 장비에 복사하지 마세요. 수집 주소와 OTLP 인증만 전달합니다.
- OMP와 opencode2는 설치 후에도 저장소 경로를 참조합니다. 저장소를 이동·삭제하지 마세요.
- 플러그인 설치 후 클라이언트를 재시작하고 실제 새 세션을 확인해야 합니다. Codex는 훅 신뢰 승인도 필요합니다.
- JavaScript·Hermes 플러그인은 호스트 또는 훅 프로세스 안에서 직접 HTTP 전송합니다. 영속 전송 큐·별도 sender·자동 재시도는 없으며 실패·오프라인·강제 종료 시 유실될 수 있습니다. 서버 Alloy 큐는 서버에 도착하지 못한 데이터를 복구하지 못합니다.
- 기존 설치본의 큐와 이미 실행 중인 구 sender는 자동 이관·삭제·종료하지 않습니다. Codex·Claude의 복사된 설치본은 같은 설정·홈으로 재설치하고 장기 실행 호스트는 정상 재시작·재로딩하세요. 관측 checkpoint나 훅 종료를 collector ACK·DB 저장 증거로 취급하지 마세요.
- 성능 필드의 지원 범위·단위·upstream 핀은 [6개 harness 비교 계약](../plugins/README.md#성능-필드와-해석)을 따릅니다. NULL/누락은 unknown이고 관측된 0과 다릅니다. 요청 tier·실제 provider echo·fallback 가능한 harness tier를 합치지 말고, TTFT kind·첫 text·hook display-ready를 구분하세요. request-total output throughput은 같은 기록의 보고 output / 양의 명시 duration이며 generation TPS가 아닙니다.
- Claude는 같은 홈·설정으로 `--source plugin|native`를 선택해 재설치하고 재로딩해야 새 display 훅이 등록됩니다. 선택은 `config-path.json`에 보존되며 native 설정은 자동 활성화하지 않습니다. AGY도 invocation 훅 등록을 위해 재설치·재시작이 필요합니다. OMP·OpenCode2는 실행 호스트/서버 재로딩, Hermes는 승인된 설치본 재복사·재시작이 필요합니다. live profile 설치는 별도 사용자 선택입니다.
- 새 성능 필드를 운영에서 조회하려면 nullable DB 스키마·Alloy allowlist/projection·Grafana를 함께 반영하는 **별도 승인된 서버 배포**가 필요합니다. 로컬 코드 변경은 배포·연결·실제 provider 검증 증거가 아니며 이번 작업에서 서버를 배포하거나 정지된 운영 서비스를 재개하지 않았습니다. 성능 비교용 새 주기 집계나 과거 스캔은 추가하지 않습니다.

### Home Assistant / MQTT

서버 `.env`의 프로필에 필요한 항목을 추가합니다.

```dotenv
COMPOSE_PROFILES=server,home,mqtt
```

- Home Assistant: Prometheus 연동을 준비하고 `HA_HOST`, `HA_SCHEME`, `HA_TOKEN`을 설정합니다. `HA_HOST`는 **Alloy 컨테이너에서 접근할 주소**여야 합니다. 컨테이너의 `127.0.0.1`은 호스트나 다른 컨테이너가 아닙니다.
- MQTT: 기존 브로커의 `MQTT_BROKER`, 인증, `MQTT_TOPICS` JSON 배열과 `MQTT_DATA_FORMAT`을 설정합니다. 이 저장소는 브로커를 실행하지 않습니다.
- `home`, `mqtt`는 서버 확장 프로필입니다. `server` 없이 단독 실행하지 마세요.
- 홈 집계와 raw 보존 정책은 `HOME_AGG_SOURCES`에 명시한 테이블·컬럼에만 적용됩니다. 기본값 `[]`는 집계 대상 없음입니다.

설정 후 `docker compose --env-file .env up -d`를 실행합니다. Telegraf 상태 메트릭도 수집하려면 `.env.example`의 `TELEGRAF_SCRAPE_TARGETS` 예제를 적용하세요.

**MQTT 재시작 내구성에는 발행자 QoS 1, 브로커 영속성, 고정된 `MQTT_CLIENT_ID`가 필요합니다.** Telegraf 디스크 버퍼만으로 QoS 0 메시지의 재시작 복구를 보장하지 않습니다. QoS 1 재전송은 중복될 수 있습니다.

### 차량 CAN / VSS

차량 장비에 별도 `.env`를 두고 **`COMPOSE_PROFILES=vehicle`만 설정**합니다. 서버 프로필을 함께 켜지 마세요.

필수 준비:

1. Linux SocketCAN 장비와 미리 활성화한 `CAN_INTERFACE`. 이 Compose는 CAN bitrate나 링크 상태를 설정하지 않습니다.
2. `VEHICLE_ID`, `VEHICLE_FIRMWARE`, `VSS_VERSION`, `DECODE_EPOCH`.
3. primary/supplemental DBC의 URL·SHA256·전체 Git commit hash, VSS mapping URL·SHA256. 선택적 override 사용 시 해당 버전·검증값도 설정합니다.
4. 원본 보관용 `RAW_BUCKET`, `RAW_S3_*` 자격 증명.
5. 차량 컨테이너에서 접근 가능한 `GREPTIME_HTTP_URL`과 DB 인증. 기본 `http://greptimedb:4000`은 별도 차량 장비에서 서버 주소로 사용할 수 없습니다.

전체 계약은 [차량 환경변수](../.env.example)와 [차량 구성](../compose/vehicle-vss.yaml)에 있습니다. 물리 CAN 동작이나 특정 차량 펌웨어 호환성은 이 문서로 검증되었다고 주장하지 않습니다. DBC·매핑은 실제 차량에 맞게 검증해야 합니다.

```bash
docker compose --env-file .env config --quiet
docker compose --env-file .env up -d
```

원본은 MF4, ingress sidecar, manifest를 함께 저장합니다. 객체 경로는 `raw/vehicle/<id>/can/YYYY/MM/DD/<manifest-sha256>/<원래 파일명>`이며, 로컬 manifest의 hash pin을 검사하고 각 PUT의 명시적 `ChecksumSHA256` 응답과 HEAD 크기·checksum·`sha256` metadata가 모두 일치한 뒤에만 로컬 spool을 제거합니다. 기존 객체 재사용도 서버 checksum을 요구합니다. 부재·불일치·미지원·읽기 실패는 덮어쓰지 않고 로컬 파일을 유지하며 검증용 전체 GET fallback은 없습니다. metadata만으로 원격 바이트를 검증하지 않으며 IDrive/B2 호환성은 주장하지 않습니다. 디코딩된 신호는 SQLite outbox를 거쳐 DB로 전달합니다.

DBC·VSS·펌웨어 pin 변경 시 recorder와 decoder를 먼저 정지하고 `DECODE_EPOCH`를 갱신한 뒤 재기동하세요. 실행 중인 decoder와 recorder가 서로 다른 정의를 사용하게 만드는 hot swap은 지원하지 않습니다.

오프라인 재해석은 `REDECODE_*`와 해당 DBC·mapping 설정을 준비한 후 실행합니다. 입력은 봉인된 로컬 MF4 또는 URL과 검증 정보이며, live outbox와 다른 outbox를 사용합니다. **오프라인은 CAN을 사용하지 않는다는 뜻이며, DB 전송까지 비활성화한다는 뜻은 아닙니다.**

```bash
COMPOSE_PROFILES=redecode docker compose --env-file .env run --rm redecode
```

### 별도 CAN uploader의 서버 receiver

`can-receiver`는 opt-in 서버 프로필입니다. 원본 수신(`can-receiver`, `serve`)과 디코딩·적재(`can-worker`, `work --file-direct`)를 별도 서비스·프로세스로 실행합니다. 이 프로필의 기본 worker는 Pi 파일을 SQLite에 편입하지 않고 Greptime에 직접 적재하며, `/v1/logs`는 같은 worker 안의 별도 레거시 SQLite 경로로 계속 지원합니다. 차량 측 capture/uploader는 `tesla-obd`에서 관리하며 기존 `vehicle`의 SocketCAN/MF4 경로와 혼용하지 않습니다. 공개 Git에는 DBC, companion evidence JSON, 실제 원본·샘플·차량 식별자·자격 증명을 넣지 않습니다.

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

signal 행의 전체 ACK 뒤 같은 시간창의 `vehicle_signal_dirty` 갱신까지 ACK되어야 outbox에서 제거합니다. 알림 실패는 `dirty_notify_failure`로 남고 signal 재전송은 같은 event ID로 중복 제거됩니다. 집계기는 dirty 알림이 있는 완료된 CAN 시간창만 처리하며 같은 generation의 checkpoint가 있으면 코드·설정 revision이 달라져도 재계산하지 않습니다. 처리 중 generation이 바뀌거나 분석이 실패하면 checkpoint를 완료하지 않습니다. 알림 없는 과거 데이터와 뒤늦은 무알림 입력은 자동 발견하지 않으며 원본 데이터는 삭제하지 않습니다. 이 확인은 해당 scope·시간창의 처리 기록이지 물리 교정 성공 증거가 아닙니다.

차량 집계 조회가 GreptimeDB의 동시 파일 한도에 걸리면 시간 범위를 나누어 읽습니다. 1분·1시간 요약은 해당 조회의 모든 구간을 읽은 뒤 교체합니다. CAN 알림 조회는 시각·키 순으로 진행한 뒤 처음으로 돌아가므로 이미 지난 시간대에 도착한 알림도 다시 확인합니다.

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

**마커가 있으면 구 worker, standalone `work`/`work --no-file-import`, `re-decode`를 실행하지 마세요.** 기존 SQLite와 raw 볼륨을 지우거나 마커를 제거해 이전 모드로 되돌리지 않습니다. 복구한 이력은 새 epoch로 재해석하지 않으며 동일 정의와 활성 epoch에서 checkpoint 이후를 이어갑니다. `/v1/logs`는 독립적인 레거시 세션을 위한 호환 경로입니다. 직접 파일 세션을 OTLP로 바꿔 보내면 동일한 진행 상태를 공유하지 않습니다. 이 변경으로 운영 배포·기동·Pi 변경은 수행하지 않았습니다.

완전한 OTLP ACK는 **서버 raw SQLite의 durable 수락**이지 Greptime commit이 아닙니다. downstream 장애 시 raw와 outbox가 남으며, ACK는 차량 원본 삭제 허가가 아닙니다. SQLite는 위 처리 캐시 정책에 따라 완료 원본만 정리합니다. epoch·정수 nanosecond·quality를 유지하며 `reported_unverified` 등을 집계 편의를 위해 `valid`로 바꾸지 않습니다.

레거시 SQLite 디코더는 세션별 cursor와 기존 `(session, seq)` 인덱스로 후보를 찾아 원본 도착 순서로 처리합니다. 직접 파일 디코더의 진행은 이 cursor나 조회 최적화와 별개입니다.

Grafana의 기존 **수집 진단 · CAN / VSS** 대시보드는 `vehicle_signal`의 `source='can'`을 조회하므로 custom `Vehicle.CAN.*` 경로 확인에 별도 대시보드가 필요하지 않습니다. FIFO backlog는 과거 `event_time`으로 들어오므로 실제 수집 세션의 시간 범위로 조회하세요. 최근 24시간이 비어 있다는 사실만으로 ingest 실패를 단정하지 않습니다. 이 정의와 custom 경로는 공식 VSS/Fleet 의미나 물리 교정 검증을 보장하지 않습니다. 기존 trip/charge/battery 분석의 표준 경로·quality 조건을 통과한다고 가정하지 마세요.

### Tesla Fleet Telemetry

기존 Fleet Telemetry ZMQ 발행자가 있다면 서버에 `fleet` 프로필을 추가해 수신 전용 recorder를 실행할 수 있습니다. 이 저장소는 Fleet Telemetry 서버를 설치하거나 Tesla API로 차량 설정·명령을 전송하지 않습니다.

- `FLEET_ZMQ_ENDPOINT`와 `TESLA_HELPER_NETWORK`를 실제 발행자 및 접근 가능한 외부 Docker 네트워크에 맞춰 설정합니다.
- 단일 차량 선택에는 `TARGET_VIN`과 `VEHICLE_ID`를 사용합니다. 대상 VIN을 지정하지 않으면 `VEHICLE_ID_SALT`가 필수입니다.
- 신호·경고·오류·연결 상태를 구독하며, CAN 입력과 다른 `source='fleet'`으로 저장합니다.
- ZMQ는 비영속 전송입니다. SQLite outbox는 recorder가 수신·저장한 이후의 데이터만 보호합니다.

Fleet의 중복 ID 정리는 기존 5분 주기·24시간 보존·최대 50,000개 한도를 유지합니다. 오래된 ID를 먼저 지운 뒤 남은 개수가 한도를 초과할 때만 정렬·추가 삭제하며, 같은 트랜잭션에서 확정합니다.

수집 계약과 배터리 분석의 조건·제한은 [Tesla Fleet Telemetry 문서](tesla_fleet.md)를 참고하세요.

### 같은 차량의 Fleet / CAN 식별자 연결

같은 실제 차량이 수집 경로마다 다른 `vehicle`로 저장되었다면 `vehicle_identity`에 두 원본 ID와 공통 표시명을 등록합니다. Grafana의 차량 목록에는 공통 표시명 하나가 나타나며, 선택하면 기존 기록과 이후 같은 원본 ID로 들어오는 기록을 함께 조회합니다. 등록하지 않은 차량은 기존 ID로 표시됩니다. 실제 VIN이나 운영 식별자는 공개 Git에 넣지 마세요.

아래는 합성 ID 예시입니다. 운영 DB에서 각 원본 ID가 같은 차량인지 확인한 뒤 적용하세요. `mapped_at`은 항상 같은 epoch 값을 사용하므로 반복 등록이나 표시명 변경은 같은 키를 갱신합니다. 이 테이블은 보존 기간 만료 대상이 아닙니다.

```sql
INSERT INTO vehicle_identity (mapped_at, vehicle, canonical_vehicle) VALUES
  ('1970-01-01 00:00:00', 'demo-can', 'demo-car'),
  ('1970-01-01 00:00:00', 'demo-fleet', 'demo-car');
```

연결은 조회용입니다. 원본 데이터·수집기 설정·재전송 ID·분석 교정의 `vehicle/source/decode_epoch`는 바꾸지 않습니다. Fleet/CAN과 해석 버전이 다른 에너지 값은 합산하지 않고 출처별로 표시합니다. 상세 행의 원본 차량 ID는 provenance로 남습니다. 서로 다른 차량을 모델명만 같다는 이유로 연결하지 마세요.

### 배터리 교정과 모델을 비공개로 주입하기

공개 기본 설정은 미교정 `{}`이며, [설정 구조 예제](../config/battery-analysis.example.json)의 각 모듈도 비어 있습니다. 개인 차량 식별자·교정값·학습 모델을 이 예제나 `compose.yaml`에 추가해 커밋하지 마세요.

기존 설정 로더는 `/app/battery-analysis.json`을 읽습니다. Compose가 비공개 `.env`의 `BATTERY_ANALYSIS_CONFIG_JSON` 값을 해당 read-only config 파일로 전달하므로 서버 배포는 계속 `compose.yaml`과 `.env` 두 파일만 사용합니다. 값이 없으면 `{}`가 전달됩니다.

```dotenv
BATTERY_ANALYSIS_CONFIG_JSON='{"conditions":{},"energy":{},"electrical":{},"rul":{},"alerts":{}}'
```

위 값은 미교정 예제입니다. 실제 JSON은 확인된 차량·source·epoch·domain·단위에 맞춰 `.env` 안에서만 편집하고 파일 권한을 `600`으로 제한하세요. 작은따옴표로 감싼 dotenv 값은 `$`의 변수 치환을 막습니다. 전체 `docker compose config` 출력에는 교정 정보와 인증값이 포함될 수 있으므로 구조 검사는 `config --quiet`로 수행합니다.

환경변수 대신 비공개 `compose.private.yaml`에서 `configs.battery_analysis_json.content`를 교체할 수도 있습니다. 이 파일도 Git 밖에 보관하며, 아래 명령에는 실제 파일 경로를 사용합니다. 명령은 기본 Compose와 private override를 명시적으로 함께 읽습니다.

```bash
docker compose --env-file .env -f compose.yaml -f /private/path/compose.private.yaml config --quiet
```

Compose 관리 도구가 단일 파일만 읽는다면 `.env` 주입 방식을 사용하세요. 교정값이 없는 기본값이나 잘못된 명시적 설정은 정상·0으로 처리하지 않습니다. 적용 전 설정을 보존하고 설정 파일의 존재·파싱·scope와 필요한 분석 결과를 확인하세요.

## Grafana와 데이터 해석

24개 대시보드를 `Datalake` 아래에 자동으로 공급합니다.

| 폴더 | 대시보드 |
| --- | --- |
| Datalake | 전체 현황 |
| AI | AI 사용량, AI 도구, AI 세션, AI 응답 성능 |
| 홈 | 홈 |
| 차량 | 차량 개요, 차량 공조/냉각 보고값, 차량 차체/실내 보고값 |
| 차량 / 주행 | 주행, CAN 주행 신호 |
| 차량 / 충전 | 충전, CAN 충전 입력·누적계 |
| 차량 / 배터리 | 배터리 모니터, CAN 배터리 신호, CAN 셀 전압 |
| 차량 / CAN 신호 | CAN 신호 탐색, 수집 진단 · CAN / VSS, 수집 진단 · DBC |
| 운영 | Datalake 상태, CAN 수집 운영, Greptime 엔진 운영, 수집기 운영, 저장소 운영 |

`grafana-folders` 초기화 작업은 Grafana가 준비된 뒤 내부 폴더 API로 계층을 맞춥니다. Grafana 12.4.0의 파일 공급 설정에는 상위 폴더 지정이 없어 별도 작업이 필요합니다. 기존 `Datalake` 폴더 UID와 대시보드 UID는 유지하며, 경로 이동 중 기존 대시보드를 삭제하지 않아 즐겨찾기를 보존합니다. 반복 실행해도 같은 폴더를 재사용합니다. `GF_ADMIN_USER`·`GF_ADMIN_PASSWORD`는 Grafana와 같은 값을 사용하며 인증 실패나 API 오류는 초기화 실패로 남습니다.

폴더와 대시보드 UID는 서로 겹치지 않아야 합니다. Grafana 12.4.0의 목록 화면은 두 종류를 UID로 식별하므로 홈 폴더와 홈 대시보드가 모두 `datalake-home`이면 선택 상태 계산이 재귀 호출되어 `Maximum call stack size exceeded`가 발생합니다. 홈 폴더 UID는 `datalake-home`, 홈 대시보드 UID는 `datalake-home-overview`로 구분합니다. 이 변경을 기존 설치에 공급하면 이전 UID의 홈 대시보드를 새 UID로 대체하므로 직접 대시보드 링크와 즐겨찾기는 다시 지정해야 합니다. 폴더 링크는 그대로 유지됩니다.

UID를 바꿀 때 provisioning 파일도 `home/home.json`에서 `home/home-overview.json`으로 이동합니다. 같은 경로에서 UID만 바꾸면 Grafana 12.4.0은 이전 대시보드를 남깁니다. 별도 Grafana 12.4.0의 reload 검사에서는 파일 경로 이동으로 새 UID 하나만 남았지만, 기존 설치에는 [이전 provisioning 메타데이터가 남는 문제](https://github.com/grafana/grafana/issues/109229)가 있어 경로 이동만으로 정리를 보장하지 않습니다.

옛 `datalake-home` 대시보드가 남으면 먼저 실제 provisioning 파일이 더 이상 그 UID를 공급하지 않고 새 `datalake-home-overview`가 정상인지 확인합니다. 그 후 관리자 권한으로 `/apis/dashboard.grafana.app/v1beta1/namespaces/default/dashboards/datalake-home`의 리소스를 읽어 `resourceVersion`과 `spec`을 유지한 채 `metadata.annotations`의 `grafana.app/managedBy`, `managerId`, `sourcePath`, `sourceChecksum`, `sourceTimestamp`(각각 `grafana.app/` 접두사)를 제거해 PUT하고, 같은 **대시보드** 리소스를 DELETE합니다. 아직 공급되는 UID나 같은 이름의 폴더는 삭제하지 않습니다. SQL 저장소 직접 수정 없이 이 절차로 옛 UID 제거와 새 홈 화면의 API 복구를 확인했습니다.

- `기록 없음`은 정상이나 0을 의미하지 않습니다. 수집 미설정·누락·조회 범위를 먼저 확인하세요.
- AI 비용은 도구가 보고한 값과, 비용이 없을 때 적용 가능한 공개 단가의 보충 추정치입니다. 청구서가 아니며 가격을 결정할 수 없는 사용량은 미산정으로 남습니다. 보충 단가는 LiteLLM 공개 가격표를 조회·캐시합니다.
- native telemetry와 플러그인의 사용량은 식별 가능한 범위에서 native 우선 정책으로 처리합니다. 서로 다른 수집 범위를 섞으면 일부 사용량이 누락될 수 있습니다.
- 분류별 막대·범례·툴팁에는 도구명·클라이언트명·모델명 또는 차량/수집원/해석 버전/신호를 표시합니다. `호출 수`·`세션 수` 같은 지표명으로 모든 분류를 덮지 않습니다. Grafana의 표 형식 막대는 `${__data.fields.<분류 열>}`, 시계열은 `${__field.labels.<분류 열>}`을 사용하며, 입력·출력 토큰처럼 측정값이 여러 개면 모델명과 지표명을 함께 표시합니다. Compose 원본에서는 `$`를 `$$`로 이스케이프합니다. 합계 카드와 표의 지표명은 유지하고 실제 범례·툴팁을 확인하세요.
- 전체 현황의 원본 트레이스 조사는 선택 범위의 마지막 48시간에 제한됩니다. 관측된 스팬 수는 사용자 HTTP 요청 수가 아니며, 허용 목록 밖의 HTTP 경로·SQL 본문·스팬 이벤트를 복원할 수 없습니다.
- 전체 현황의 스팬 합계·분당 속도·오류율은 한 분 단위 SQL 결과를 공유하고 각 패널에서 필요한 열만 선택합니다. CAN/VSS의 CAN·Fleet 경로 수 카드도 한 결과를 공유합니다. 빈 입력은 기존처럼 `기록 없음`이며, 오류율의 분모에는 명시적 OK/ERROR만 포함합니다. 주행·충전의 전체 기간 원시 최신성 확인은 유지합니다. 선택 기간으로 제한하면 과거 관측의 늦은 수신이나 미래 입력을 놓칠 수 있습니다.
- DBC 진단의 펌웨어·DBC·단위 누락 카드는 조건부 집계 SQL 하나를 공유합니다. DBC 누락은 CAN만 집계하며, CAN 입력이 없으면 `기록 없음`, CAN 입력에 누락이 없으면 실제 `0`으로 구분합니다.
- 전체 현황의 수집 범위 표에서 `전체 보존 마지막 관측`은 CAN/Fleet만 제공합니다. 선택 기간 밖의 최근 관측도 표시하므로 `선택 기간 마지막 관측`과 구분하세요. 다른 수집원의 이 열은 NULL이며 전체 이력을 추가 조회하지 않습니다.
- AI 응답 성능의 TTFT 표본 카드와 관측 범위 표는 한 SQL 결과를 공유합니다. 카드는 Grafana의 `-- Dashboard --` 데이터소스로 표 패널의 변환 전 결과를 읽습니다. 필터·시간 범위는 같고, 적격 TTFT가 없으면 카드는 `기록 없음`, 빈 관측 범위의 다섯 count는 0입니다. 단독 카드 보기에서도 원본 패널을 활성화하지만 초기 요청 횟수까지 한 번으로 보장하지는 않습니다.
- 배터리 최고·최저 온도 카드는 한 SQL의 변환 전 결과를 공유합니다. 두 값의 관측 시각·판정 근거와 최신 무효 보고는 각각 유지하며, 최저 0°C를 누락으로 취급하거나 최고 온도 누락을 최저 값으로 채우지 않습니다. 필터·시간 범위는 같고 단독 최저 온도 카드에서도 원본 패널을 통해 조회합니다.
- 기본 `OTEL_TTL`은 빈 값으로 **raw OTel 무기한 보존**입니다. 30~90일이 자동 적용되는 것이 아닙니다. 보존 기간을 줄이면 기존 데이터도 만료될 수 있습니다. 정책·점검·적용 절차는 [OTel 보존](otel-retention.md)을 따릅니다.
- AI 집계는 장기 보존합니다. 홈 원본은 설정된 대상에 기본 `HOME_RAW_TTL=90d`를 사용하며 `0s`로 만료를 끌 수 있습니다. 원본 CAN의 S3 보존 정책은 별도로 관리하세요.
- AI 요약과 로그 일별 집계 INSERT는 최대 500행씩 묶어 전송합니다. 세션의 새 시작점 저장이 모두 성공한 뒤에만 같은 `(client, session_id)`의 이전 시작점 행을 삭제합니다. 배치 실패 시 이전 행은 남으며 재실행이 성공하면 다시 정리합니다. 집계 주기·조회 한도·보존 정책은 바꾸지 않습니다.
- 배터리 모니터의 `Fleet 분석 입력 원본` 섹션은 분석기의 기본 입력 21개를 최신 원본·단위·품질·관측 시각·DB 수신 시각 표로 보여줍니다. 기존 잔량·브릭 전압·온도·상세 충전 상태 패널에 더해 팩 전류/전압, 충전 전력, 남은/완충 에너지, AC/배터리 측 충전·방전 누적계, 절연 원시값, 최고/최저 온도 모듈 ID, BMS/충전 상태 추이를 표시합니다. 단위 없는 값은 원시 숫자이지 A·V·Ω가 아니며 누적계를 합산하거나 효율을 계산하지 않습니다. 최신 무효 보고를 이전 정상 값으로 대체하지 않고, 숫자 추이는 아래 원본/1분/1시간 전환을 따릅니다. Fleet 입력이 없으면 CAN으로 대신 채우지 않습니다. 사용자 설정으로 추가한 분석 필드는 이 기본 목록에 자동 추가되지 않습니다.

### 차량 그래프의 장기간 조회

차량 개요·주행·충전·배터리·CAN·공조·차체의 숫자 추이 쿼리는 선택 기간에 따라 원본과 기존 `vehicle_agg`를 전환합니다.

| 선택 기간 | 조회 데이터 |
| --- | --- |
| 2일 이하 | 기존 원시 신호 |
| 2일 초과, 30일 이하 | 1분 집계 |
| 30일 초과 | 1시간 집계 |

- 평균은 유효 숫자 표본 수로 가중하고, 최소·최대 그래프는 집계의 극값을 사용합니다. 차량·수집원·해석 버전·원본 필드·품질·단위를 구분하며, 무효나 NULL만 있는 구간을 0으로 채우지 않습니다.
- 출력 간격은 집계 단위의 배수입니다. 선택 범위에 온전히 들어오는 집계 버킷만 포함하므로 가장자리의 일부 구간과 아직 집계되지 않은 구간은 비어 있을 수 있습니다. 이를 채우려고 긴 원시 이력을 다시 읽지 않습니다. 세부 관측은 2일 이하로 좁혀 확인하세요.
- 최신값, 상태 전환, 동일 관측 시각의 값끼리 계산하는 차이, 원시 탐색·진단 표는 이 전환 대상이 아닙니다. 화면의 모든 쿼리가 집계로 바뀌는 것은 아닙니다.
- `db-schema`는 기존 `vehicle_agg`에 `source_field`·`quality`·`unit_key` 키와 `rollup_version`을 추가합니다. `unit` 열은 유지합니다. 새 집계는 버전 2이며, 기존 요약에는 품질 구분이 없어 장기간 그래프가 그대로 재사용하지 않습니다. 스키마·집계기·대시보드를 함께 반영해야 합니다.
- CAN 구간은 새 dirty generation이 있는 시간창만 집계합니다. 코드 변경만으로 기존 CAN 시간창을 다시 집계하지 않습니다. 비-CAN의 기존 시간별 요약은 한 주기당 최대 24개 scope/hour를 확인하며, 원본이 없는 창은 보존하고 다음 순회에서 다시 확인합니다. 순회 위치는 프로세스 메모리에만 있어 재시작하면 처음부터 다시 확인합니다.
- 구형 요약은 품질이 구분되지 않아 새 그래프에 그대로 사용하지 않습니다. 원본 일부만 남았는지는 단일 행 확인으로 알 수 없습니다. 새 v2 행의 추가 키가 모두 NULL이면 마지막 정리 전 INSERT에서도 기존 요약을 덮을 수 있으므로, 이행 전에 원본 완전성과 별도 복구 수단을 확인하세요. 시간별 조회와 반복 순회도 S3 읽기를 발생시킬 수 있으며 바이트 상한을 보장하지 않습니다.
- 집계 갱신은 트랜잭션이 아닙니다. 재계산 중 또는 쓰기 실패 후 다음 성공까지 일부 버킷이 비어 있을 수 있으며, 이를 수집 부재나 관측된 0으로 해석하지 마세요.

### 차량 개요에서 CAN 기록 확인하기

- 차량 목록은 `vehicle_identity`에 명시적으로 등록된 별칭만 같은 차량으로 묶습니다. 원본 식별자는 바꾸지 않으며 등록되지 않은 차량은 자동으로 합치지 않습니다. 차량·수집 경로·해석 버전은 필터와 결과에 유지하고, 서로 다른 수집원·해석 버전의 숫자를 합쳐 현재 값으로 표시하지 않습니다.
- **조회 범위 · 관측과 DB 수신** 표는 전체 보존 기간의 마지막 `event_time`과 `ingest_time`을 구분합니다. 기간 내 관측 행이 0이어도 수신 행이 있으면 과거 기록이 들어오는 경우일 수 있습니다. 행 수는 저장 행 수이며 중복 제거된 관측 수나 수집 성공률이 아닙니다.
- 마지막 관측 시각을 누르면 현재 차량·수집 경로·해석 버전을 유지한 채 그 시각 전후 1시간으로 이동합니다. 그래프·기간 합계는 선택 기간을 유지합니다. 잔량·남은 에너지·충전 상태·전압·온도 등의 마지막 보고값 카드는 선택 기간의 끝 시각 이전 기록에서 최신값을 고르므로, 기간 시작보다 오래된 보고도 관측 시각과 함께 확인할 수 있습니다. 최신 무효 보고를 과거 정상값으로 대체하거나 선택한 끝 시각 이후의 보고를 표시하지 않습니다.
- 데이터가 보이지 않으면 먼저 이 표의 **기간 내 관측 행**과 **기간 내 수신 행**을 비교하세요. 관측은 0인데 수신이 늘면 과거 자료의 적재일 수 있으므로 마지막 관측 링크로 이동합니다. 둘 다 0이면 차량·수집원·해석 버전과 실제 수집 경로를 확인하세요. 숫자를 표시하기 위해 조회 기간을 자동으로 넓히거나 품질 조건을 해제하지 않습니다.
- 차량을 선택하면 숨김 `vehicle_ids` 변수가 `vehicle_identity`의 명시적 매핑과 선택한 원본 ID를 한 번 조회합니다. 패널은 그 목록을 SQL 값으로 사용하므로 모든 원본 행에서 별칭 하위 쿼리를 반복하지 않습니다. 차량 선택·시간 범위 변경 시 목록을 다시 조회하며 등록되지 않은 ID도 그대로 조회됩니다. 매핑을 추가한 뒤에는 대시보드를 다시 로드해 차량 목록과 원본 ID 목록을 갱신하세요. 조회 범위 표는 관측/수신 시각과 기간 내 행 수를 한 번의 집계로 계산하고, 차량·수집원·해석 버전별 결과는 계속 분리합니다.
- CAN의 정확한 경로·신호명이 대응하는 잔량, 남은 에너지, 기어, 충전 상태와 외기온은 `reported_unverified`인 **미검증 보고값**으로 표시합니다. 최신 무효 값·단위 불일치·알 수 없는 enum은 과거 정상 값으로 대체하지 않으며, CAN 보고값 표에는 원본 단위·품질·관측 및 수신 시각을 남깁니다. 잔량 그래프는 `%` 단위의 허용된 보고값만 평균에 포함하고 유효 값이 없는 구간은 비웁니다.
- `CP_CHARGE_ENABLED`는 충전 허용 보고이지 실제 충전 중이라는 판정이 아닙니다. CAN 원시 전압·전류가 있어도 교정과 분석 결과가 없는 전력은 판단 불가로 남고, 대응하는 원본 신호가 없는 온도도 만들어내지 않습니다.
- 전기 분석의 `current_fields`·`voltage_fields`는 명시된 순서에서 물리적으로 사용 가능한 표본이 있는 한 필드만 선택합니다. 미교정 첫 필드가 단위·품질이 유효한 다음 명시 필드를 가리지 않으며, 필드끼리 표본을 합치거나 목록 밖의 대체 필드를 자동으로 사용하지 않습니다. 유효 표본이 없으면 기존 판단 불가를 유지합니다. 용량·전류 부호·SOC 기준점·온도 교정과 건강도 모델이 없는 값은 추정해서 채우지 않습니다.
- 전력·팩 전압 카드의 미분석 입력 검사는 원본 field 이름 override를 놓치지 않도록 같은 `vehicle/source/decode_epoch`의 전체 raw frontier를 사용합니다. 분석과 무관한 새 신호도 이전 숫자를 가릴 수 있는 보수적 제한이며, 서로 다른 scope의 입력은 섞지 않습니다.

- gauge·stat 카드는 표시 이름 기준으로 측정값만 선택합니다(`보고값`, `값`, `실내`·`외기`). 비어 있는 셀 번호나 다른 메타데이터를 별도의 판단 불가 수치로 렌더링하지 않습니다. 셀 전압·배터리 온도의 근거 표는 카드와 같은 시간·유효 조건으로 원본 관측 시각과 교정 버전을 보여줍니다. 측정값 자체가 없거나 무효이면 기존 `기록 없음`·`판단 불가` 라벨을 유지합니다.

### CAN 원본 신호 대시보드

- **CAN 주행 신호**: 속도·가속 페달·기어·실제 및 명령 토크·축 회전수·출력 상한과 원본 축 출력 보고값, 조향각·조향각속도·주행거리계 보고값입니다. 조향각(deg)·조향각속도(deg/s) 부호는 보고 방향 그대로 두며, 주행거리계(km)는 누적값이므로 구간 주행거리 차감·효율을 계산하지 않습니다.
- **CAN 배터리 신호**: 차량 표시 및 BMS 잔량·팩 전압·팩 전류·남은 에너지·전체 팩 에너지·버퍼·최고 및 최저 온도·브릭 전압 보고값입니다. 전압과 전류를 곱해 미검증 전력을 만들지 않습니다.
- **CAN 셀 전압**: `BMS_brick0`부터 `BMS_brick95`까지 브릭 전압 96개의 추이와 개별 최신 보고값을 봅니다. 원본 번호 0–95를 유지하며 개별 셀 내부 상태를 확인한다는 뜻은 아닙니다. 서로 다른 관측 시각의 값을 동시 전체 배열이나 건강 판정으로 취급하지 않습니다.
- **CAN 신호 탐색**: 저장된 모든 경로를 검색하고 숫자 그래프·최신 보고·품질별 관측 목록을 봅니다. 차체·공조·미러 같은 상태 신호와 `unknown_enum`도 목록에서 숨기지 않습니다.
- CAN 원본 화면은 `source='can'`으로 고정해 Fleet 입력이 섞이지 않게 합니다. 차량 별칭과 해석 버전 필터를 유지하며 최신 카드도 차량·해석 버전별로 분리합니다. 최신 무효 값·단위 불일치는 과거 정상 값으로 대체하지 않습니다. 공조·차체 화면의 Fleet 보고는 별도 수집 범위로 표시합니다.
- 조회 범위 표는 전체 보존 기간의 마지막 관측과 수신을 구분합니다. 마지막 관측 링크는 해당 화면의 관측 시각으로 이동하며, 차량·해석 버전 필터는 유지합니다. 기본 시간 범위는 화면별로 다르며 과거 값을 현재 값처럼 표시하지 않습니다. 수신이 최근이라도 관측이 오래되면 재생 적재이며 신규 캡처가 아닙니다.
- **차량 공조/냉각 보고값**: 팬 요구와 실측, 설정 온도와 실측 온도, 증발기·외기·냉각수 관측, 요구 와트를 봅니다. 요구 와트는 측정 전력이 아니며, 요청값과 실제 보고값을 구분합니다. Fleet 실내·외기·HVAC 보고는 출처별로 분리합니다. 쾌적·에너지 효율 판정으로 바꾸지 않습니다.
- **차량 차체/실내 보고값**: 래치·미러 접힘·열선·호출·위치, 시트·컬럼 위치·호출, Fleet 운전석 보고를 봅니다. 미러 위치 전압·시트 각도·거리·틱은 원본 단위 그대로 보며 형상 변환·탑승 인원·문 열림·안전 상태로 해석하지 않습니다.
- **CAN 충전 입력·누적계**: 라인 전류와 보고된 전류 제한, 입력 전력, EVSE·고전압 상태, 종료 설정, 팩·모듈·충전기 누적계를 봅니다. 충전 계열 범위 표는 선택한 충전 패밀리만 보며 전체 신호 커버리지가 아닙니다. 겹치는 누적계는 분리 표시하며 합산·충전 효율·리셋 기준 증감을 계산하지 않습니다. 충전 허용 보고를 실제 충전 판정으로 바꾸지 않습니다.
- **AI 응답 성능**: 첫 청크 지연·실행 시간·서브에이전트 역할과 상태·명시적 결과 범위를 봅니다. 캐시 읽기·쓰기·추론 토큰은 관측된 구성이며, 보고되지 않은 오류·사용량은 성공으로 해석하지 않습니다. 표본이 없으면 기록 없음이며 0이 아닙니다. 원시 스팬 조회는 선택 기간의 최근 48시간을 넘지 않으며, 더 오래된 기록은 조회 기간을 바꾸거나 장기 집계 화면에서 확인합니다. 비용은 보고값 우선·공개 단가 보충의 부분 합계이며 미산정 호출이 있으면 일부분입니다. 청구서가 아닙니다.
  새 설치와 기존 테이블 모두 `db-schema`가 nullable `span_attributes.ttft_ms` 열을 준비합니다. TTFT가 아직 보고되지 않았더라도 조회 오류 대신 기록 없음으로 표시하며, 없는 값을 0으로 채우지 않습니다.
- **CAN 수집 운영**: 수신·해석·ACK 이력과 대기열·오류를 봅니다. 아카이브 mtime 경과는 파일 기록 시각, 수신기 지표 최신 관측 경과는 지표 표본 자체의 신선도, 수신/디코드/전체ACK 경과는 단계별 마지막 시각이며 서로 다르므로 합산하지 않습니다. 어느 쪽도 원본 CAN 발생 시각의 최신성이 아닙니다. 과거 계열이 현재에 없으면 오래된 성공으로 표시하지 않으며, 누락 계열은 unknown입니다. 더티 윈도우 listed/matched/pending은 목록에 오른 항목의 세대 적용 상태이며 전체 히스토리 수렴·백필 완료가 아닙니다. 백로그 감소나 재해석 완료를 주장하지 않습니다.
- **Greptime 엔진 운영**: 처리·버퍼·캐시·쿼리 단계 지연·서버 오류를 봅니다. 쿼리·단계 지연은 물리 초 단위가 확인되지 않아 원시 단위로 보며, 카운터 이름만으로 물리 지연 단위를 단정하지 않습니다. 비공개 진단은 개수·종류 구성만 봅니다.
  지연 쿼리 진단 테이블은 최초 기록 전에는 없을 수 있습니다. 생성 여부를 먼저 확인하고, 미생성 테이블은 오류나 0건으로 바꾸지 않고 결과 없음으로 표시합니다.
- **수집기 운영**: 스크랩 수집량·소요, 원격쓰기 대기·재시도·전송 시차, WAL·구성 요소 상태를 봅니다. 기존 OTel 큐·스팬 단계 차트와 중복하지 않고 연결합니다. 없는 계열은 unknown이며 0을 합성하지 않습니다.
- **저장소 운영**: 로컬 여유·WAL 증가와 결합된 객체 인벤토리·입출력 지연·오류를 봅니다. 결합 인벤토리는 실제 SST·백업·과거 객체를 함께 세므로 백업 전용 용량·성공 이력·복원 검증으로 해석하지 않습니다. 복원 검증은 known 플래그만 보며 검증 시각 지표가 없으므로 복원 성공 시점을 주장하지 않습니다.
- 비용 보고의 `datalake_storage_cost_report_retained_*`는 보관된 실행 보고의 부분 합계 **gauge**입니다. 임시 프로세스의 요청 수·이 보고 gauge에 `rate`/`increase`를 적용하지 않습니다. `report_complete=0`은 항상 전체 월/계정 범위 미증명이며, 누락·오래된 보고·불명 바이트는 0 비용이 아닙니다. native OpenDAL과 상주 SDK의 누적 counter는 출처별로 따로 보며 합산하지 않습니다.
- 비용 창의 숨김 변수 `cost_day_seconds`·`cost_month_seconds`는 UTC DB 시계의 실제 자정·월초에서 계산하고 새로고침 때 갱신합니다(URL·임의 값 재지정 불가). 최근 30일은 별도 rolling 창입니다. 이력 검증은 `INFRA_SCRAPE_INTERVAL=30s`에서만 표본 수·시작/끝 경계·계열별 간격을 확인하며 다른 custom cadence는 unknown입니다. 당월 31일 연장과 초과 USD는 확인된 범위의 조건부 시나리오이며 계정 전체 청구가 아닙니다.
- 비용 카드의 **Greptime S3 native**는 OpenDAL `operation="read",scheme="s3"`로 한정합니다. 읽기·rate·최신성·시작/끝 경계·표본 수 모두 같은 S3 계열만 사용하므로 local cache/fs 읽기는 비용·무료 allowance 전망에 포함하지 않습니다. 이는 S3 계정 전체나 SDK/백업 보고를 합친 값이 아닙니다.
- `greptime-storage-budget`의 native 비교는 각 checkout의 실제 preflight/cache 설정과 같은 합성 입력을 사용합니다. 격리 DB의 flush·실제 compaction 완료 뒤, 그 DB만 정지하고 두 객체 cache를 지운 다음 같은 컨테이너·볼륨을 재시작해 20개 cold 조회와 두 번의 warm 조회를 비교합니다. GreptimeDB 1.2.1은 S3 write cache를 강제로 켜므로 설정값만으로 cold라고 주장하지 않습니다. cold 조회 창의 성공한 SST GET 바이트가 양수이고 독립 oracle 및 cold/warm 결과가 일치해야 합니다. primary SST·WAL·인증·MinIO·meter는 cache 정리 대상이 아니며 운영 cache를 정리하는 절차가 아닙니다.
### 관측·분석·입력 전제 읽기

- 원본 관측과 파생 분석을 구분합니다. 분석 화면의 최신 개정·상태·단위 표가 비어 있으면 조회 범위에 분석 기록이 없다는 뜻이며, 입력 부재나 추정 전제 부족을 단정하지 않습니다. 대체값으로 채우지 말고 집계 실행과 선택 범위를 확인하세요. 주행·충전 요약이 비어 있어도 주행거리·효율·충전 세션을 추정하지 않습니다. 홈 입력이 비어 있으면 집계 대상 지정부터 확인합니다.
- 차량·수집 경로·해석 버전 범위를 결과에 유지합니다. 차량 목록은 명시적 별칭만 묶으며, Fleet과 CAN 보고는 출처별로 함께 보되 합산하지 않습니다. 최신 무효 보고를 과거 정상값으로 대체하지 않습니다.
- 표시 잔량·남은 에너지·최고/최저 셀 전압·배터리 최고/최저 온도·실내외 온도 카드는 관측·수신·전송 묶음 순서의 `LAST_VALUE(... ORDER BY ...)`로 마지막 보고를 고릅니다. 최신 NULL도 유지하며 유효 값만 먼저 걸러 과거 값을 되살리지 않습니다. 표시 잔량 카드는 수집 범위를 다시 읽는 조인 없이 한 번 집계하고, 배터리 최고·최저 온도는 각각 `pack_max`·`pack_min`을 명시적으로 표시합니다. 온도 교정의 후속 입력 울타리는 같은 스냅샷의 최고·최저 관측 시각을 재사용하므로 동일 원시 필드를 두 번 더 읽지 않습니다.
- `source_field`는 일반 컬럼이므로 원시 신호가 많으면 필드 선택에도 전체 이력을 읽을 수 있습니다. 스키마 초기화는 해당 컬럼에 `INVERTED INDEX`를 선언하며, 기존 SST는 운영 변경 허가 후 `ADMIN BUILD_INDEX('vehicle_signal')`로 별도 구축해야 합니다. 구축 후에도 조회 개선은 보장되지 않습니다. GreptimeDB 1.2.1의 기본 `last_row` 병합은 여러 입력 소스가 겹치는 범위에서 일반 컬럼 조건을 병합 전에 적용하지 않습니다([네이티브 구현](https://github.com/GreptimeTeam/greptimedb/blob/v1.2.1/src/mito2/src/read/scan_region.rs)). 최신 덮어쓰기·NULL을 보존하기 위한 동작이므로 속도를 위해 `append_mode`나 `last_non_null`로 바꾸지 마세요. 구축은 저장 이력을 읽는 I/O 작업이므로 초기화마다 자동 실행하지 않으며, 적용 후 전체 수집원 온도 카드의 실제 조회 시간과 최신 무효 값 유지 여부를 다시 확인하세요. 태그인 `path`·`source`로 범위를 줄일 때도 비표준 경로·다른 수집원의 유효 입력과 무효화 울타리를 빠뜨리지 않아야 합니다.
- 배터리 최고·최저 온도 카드(51·52)는 Fleet의 `Vehicle.Powertrain.TractionBattery.ModuleTempMax`·`ModuleTempMin` 표준 경로로 제한합니다. `path`·`source` 태그 조건으로 무관한 CAN 이력 읽기를 줄이되, 지원 경로 안의 최신 NULL·무효 보고와 후속 입력 울타리는 유지합니다. 교정 결과도 Fleet scope만 표시하며 비표준 경로·CAN 입력은 이 카드에 포함하지 않습니다. CAN 온도 보고는 **CAN 배터리 신호** 화면에서 확인하세요. 다른 매핑을 지원하려면 해당 태그 경로와 교정 범위를 함께 확장해야 합니다.
- 수집 경로 선택기의 `CASE`는 알 수 없는 태그 문자열을 `CONCAT(source, '')`로 반환합니다. GreptimeDB 1.2.1에서는 태그를 그대로 반환하는 분기가 `Utf8`·`Dictionary(UInt32, Utf8)` 스트림 스키마 불일치를 일으킬 수 있습니다. 오류를 숨기거나 수집원을 제외하지 않고 문자열 결과 타입을 맞춥니다.
- 배터리 분석 결과는 기존 `vehicle_analysis` 스키마 그대로 조회합니다(새 테이블 없음). 계산 불가 지표도 첫 관측부터 `value=NULL`, `status='unavailable'`, 사유 `reason` + 기존 revision·scope·교정/모델/커버리지 메타데이터 행으로 저장되므로 사유가 조회 가능하며, 건강 값은 저장하지 않습니다. 저장 트레이드오프: 생성된 모든 unavailable identity가 보관되므로 희소 구간·scope의 NULL 행만큼 쓰기량이 늡니다. 최신 뷰는 `(vehicle, source, decode_epoch, analysis_id, metric, window_start)`별 `computed_at DESC, revision DESC`이며, 최신 실패가 과거 건강값을 되살리지 않고 복구는 같은 논리 identity를 갱신합니다. 집계 로그의 `unavailable_stored`는 저장된 NULL 사유 행 수입니다.
- `기록 없음`은 성공한 패널 조회 결과가 0행이라는 뜻이며 0이 아닙니다. NULL 값 + `unavailable` 상태 + 사유 텍스트가 있는 행은 이유가 명시된 계산 불가이므로 빈 셀을 0·정상으로 읽지 말고 사유 열을 확인하세요. 분석 표가 통째로 비어 있어도 입력 부재·분석 대기·교정 부재 중 어느 하나를 단정할 수 없습니다. 조회 실패는 Grafana 오류로 표시하며 `기록 없음`으로 바꾸지 않습니다.
- 현재 전력·전압(110·111)은 선택 끝까지 완료되어야 하는 최신 시간 구간과 입력 울타리를 만족할 때만 수치를 표시합니다. 최신 완료 구간이 오래되거나 그 뒤 원시 입력이 있으면 NULL이며, 선택 끝 이후의 미래 원시는 판정에서 제외합니다. 마지막 완료 구간(112)은 신선도와 무관한 이력으로 관측·구간·계산 시각을 함께 표시합니다. 최신 실패를 과거 유효값으로 대체하지 않습니다.

- 근거 표(113)는 분석 identity별 관측·구간·계산 시각을 구분합니다. 원본 잔량·에너지·실내외 온도는 선택 끝 이내의 최종 보고를 보며, 선택 범위 이전의 오래된 보고도 관측 시각과 함께 표시합니다. CAN 별칭은 미검증 보고값이지 교정된 건강 지표가 아닙니다.
- 이유 상태(114)는 저장된 `status`와 `reason`에서만 도출합니다. 교정 부재·최신 무효·관측 부족·모델 부재를 구분하며, 시각이 맞지 않는 `unmatched`·`unsynchronized`를 보고 충돌로 단정하지 않습니다. 계산 불가 수치는 항상 NULL입니다.
- 완료 구간과 후속 입력(115)은 선택 범위에 실제 원시 관측이 있을 때만 비교합니다. 분석 기록이 없으면 `분석 기록 없음 · 확인 필요`, 최신 완료 구간 뒤에 선택 끝 이내의 원시 관측이 있으면 `재분석 필요`입니다. 이미 최신 완료 구간으로 덮인 관측을 오래된 구간과 비교해 대기로 표시하지 않으며, 기록 부재만으로 실행 대기나 설정 부족을 단정하지 않습니다.
- 관측·수신 표(116)는 `event_time`과 `ingest_time`을 구분합니다. DB 수신 시각이 최근이라는 이유로 오래된 관측을 신선한 값으로 읽지 않습니다. NULL·기록 없음·조회 오류는 서로 다른 상태이며 건강 0으로 바꾸지 않습니다.
- 현재 전력·전압의 후속 입력 조회는 수치를 표시할 수 있는 최신 완료 분석의 scope로 제한합니다. 관측 시각 이후의 입력뿐 아니라 계산 후 늦게 수신된 이전 관측도 포함하므로 재분석 울타리는 유지합니다. 표시 조건을 이미 만족하지 못하는 분석 때문에 무관한 수집원의 원시 이력을 전부 읽지 않습니다.
- 펼친 행의 카드는 대시보드 최상위 `panels`에, 접힌 행의 카드는 해당 행의 `panels`에 둡니다. 펼친 행 안에 중첩하면 Grafana가 카드를 찾지 못하므로 SQL 성공만으로 화면 노출을 검증하지 말고 해당 카드의 `viewPanel` 화면도 확인하세요.


### 운영 health 시각을 구분하기

- Fleet의 `fleet_last_receive_timestamp_seconds{topic=...}`는 대상 차량의 유효 envelope를 로컬에서 받은 시각이며, 중복 재수신도 갱신합니다. VSS의 `vss_last_receive_timestamp_seconds`는 broker update/snapshot의 실제 로컬 수신 시각입니다. 받은 적이 없거나 recorder를 재시작한 뒤 아직 수신하지 않았으면 metric이 없습니다. `datalake_trace_last_received_timestamp_seconds{client=...}`는 trace-privacy가 비어 있지 않은 trace batch를 redaction 후 받은 시각이며 DB 저장 ACK가 아닙니다. 이 시각도 프로세스 재시작 후 첫 수신 전에는 없습니다. AI logs/metrics와 Home raw event 시각은 수신 시각이 아니므로 해당 **마지막 실제 수신은 unknown**입니다.
- `fleet_outbox[_events]_oldest_enqueue_age_seconds`와 `vss_outbox_oldest_enqueue_age_seconds`는 로컬 수신 시 저장한 `ingest_time` 기준 체류 초입니다. `*_oldest_event_age_seconds`는 원본 `event_time`의 age로, 늦은 재전송은 이벤트가 오래되어도 큐 체류는 짧을 수 있습니다. 빈 큐만 0이고, 읽기 실패는 `*_outbox_metrics_success=0` 및 age 없음입니다(VSS 기존 pending/time metric은 실패 시 -1). 통신·조회 실패를 정상 0으로 해석하지 마세요.
- aggregate는 기존 `backup-data` 볼륨의 `/ops/aggregate-status.json`을 pass/section 시작과 pass 완료에 atomic 교체합니다. storage-metrics는 같은 볼륨을 read-only로 읽습니다. `datalake_aggregate_running`, `datalake_aggregate_success`(마지막 완료 pass 결과), `last_start_timestamp_seconds`, `last_success_timestamp_seconds`, `last_failure_timestamp_seconds`를 노출하며 실패해도 이전 성공 시각은 보존합니다. `time() - datalake_aggregate_last_success_timestamp_seconds`는 **실행 성공 freshness**이지 데이터 처리 지연이 아닙니다. section이 오래 실행되거나 프로세스가 죽으면 `status_timestamp_seconds`가 오래된 채 남을 수 있으므로 interval/running과 함께 확인합니다. SQL pass 성공은 배터리 분석의 교정·품질 정상 판정과 다릅니다.
- 기본 `server`는 aggregate 스케줄러를 포함합니다. 보관된 status만으로 현재 프로세스가 동작한다고 판단하지 말고 컨테이너 상태와 status 시각·실행 간격을 함께 확인하세요. 오래된 성공이나 `running` 값은 현재 pass의 정상 동작을 증명하지 않습니다.
- pass 시작 간격은 monotonic clock으로 유지하며 느린 pass와 다음 pass를 겹치지 않습니다. status의 `section_durations_seconds`, `section_counts`는 section 처리 시간과 행 수를 나타냅니다. 상태 관측만을 위한 전체 raw `MAX(event_time)` 조회와 데이터 frontier/공백 지표는 제거했습니다.
- aggregate만 `AGG_CPUS=1.0` 기본 CPU quota를 적용합니다. 원본 이력을 잘라내거나 조회 timeout을 숨기지 않으며, 제한으로 pass가 느려질 수 있으므로 처리 cadence를 별도로 관측하세요. 임의의 메모리 hard limit은 두지 않습니다.
- CAN 전체를 제외하는 일반 집계에 개별 CAN scope 제외 조건을 더하기 위한 registry 조회는 하지 않습니다. 자동 과거 발견·bootstrap·reconciliation·raw checklist·fingerprint 재검사와 sweep 테이블의 런타임 읽기·쓰기는 제거했습니다. 기존 테이블·기록과 원본은 삭제하지 않습니다. 수집 알림 없는 과거 CAN 데이터와 뒤늦은 무알림 입력은 자동으로 찾지 않습니다.
- 일반 vehicle/trip/battery pass는 registry 등록 여부와 무관하게 `source='can'`을 SQL에서 제외합니다. CAN dirty 시간창은 분·시간 rollup과 주행·충전 요약만 갱신하며 자동 배터리 분석은 실행하지 않습니다. 비-CAN 배터리 분석은 `server`의 정기 aggregate pass에 포함되며 명시적 standalone 분석도 유지합니다.
- 배터리 ICA 전압 매칭과 조건 분석의 무효 시각 경계 탐색은 정렬된 자료에서 이진 검색합니다. 최신 전압의 허용 시간차, 구간 양 끝의 포함·제외, 교정·계산식·알고리즘 버전은 유지하며 분석 입력을 줄이거나 실행 사이에 캐시하지 않습니다.
- 이 변경은 egress 0이나 과금 안전을 보장하지 않습니다. 새 dirty generation의 집계와 다른 section의 조회, DB compaction은 여전히 raw/SST를 읽을 수 있습니다.
- 각 section의 실패는 해당 section과 전체 pass의 실패로 기록하되, 다른 section의 실행을 막지 않습니다. 별도 `vehicle_discovery` 단계는 없습니다. 실패한 pass도 같은 monotonic 시작 간격으로 다음 주기에 재시도하며 crash-loop하지 않습니다. `AGG_RUN_ONCE=1`은 실패 시 nonzero로 종료합니다. 잘못된 시작 설정(예: 필수 인증 누락, DB 미준비)은 여전히 시작 실패입니다.
- 차량 checkpoint는 scope·시간별 rollup과 주행·충전 요약이 성공하고 dirty generation 재확인이 일치한 뒤에만 저장합니다. 배터리 분석은 checkpoint의 완료 조건이 아닙니다. 뒤의 작업이 실패해도 앞서 성공한 checkpoint는 남습니다. 주행 raw 조회는 1시간씩 나누되 episode와 열린 주행의 시작 anchor 문맥은 유지합니다.
- CAN pending 발견은 dirty/checkpoint의 키와 generation을 SQL `LEFT JOIN`으로 비교하여 최대 500개만 반환합니다. 완료 이력 전체를 Python에 모으지 않으며, 오래된 시각의 새 generation도 처리합니다. 테이블 누락은 빈 backlog가 아니라 실패입니다. 이 제한은 응답·Python 메모리의 상한이지 DB 내부 join 스캔량의 상수 보장이 아닙니다.
- pending CAN 창이 없으면 코드 revision을 계산하지 않습니다. CAN rollup·주행·충전의 revision은 실행하지 않는 배터리 모듈·교정 파일을 포함하지 않습니다. 처리 중 generation과 관련 설정 변경을 확인하는 checkpoint 안전 조건은 유지합니다.
- SST의 최소 시각은 늦게 수신한 미플러시 원본의 시작을 증명하지 못합니다. 비-CAN rollup은 설정된 lookback 전체를 처리하며, 주행·충전의 첫 구간이 조회 시작 경계에 걸리면 lookback만큼 앞선 구간을 더 읽어 시작을 복구합니다. 전체 raw `MIN` 조회는 하지 않고, 각 조회의 1시간 청크와 누적 행 상한을 유지합니다. 실제 시작을 확인하기 위한 추가 읽기는 발생할 수 있으며 과거 CAN 전체 자동 재탐색을 다시 켜는 변경은 아닙니다.
- SQL 진단은 느린 조회(1초 이상)와 실패에 대해 허용된 operation·table·fingerprint·실제 UTC 조회 경계·경과 시간만 기록합니다. raw SQL, 인증 정보, 차량·scope 식별자는 로그에 남기지 않습니다.

- 비-CAN 정기 분석과 standalone 배터리 조회는 이벤트를 먼저 읽고 분석에 필요한 `source_field`만 가져옵니다. 인접 시간창과 24시간 신호 문맥을 합친 뒤, 이벤트·신호·scope 조회를 최대 6시간의 겹치지 않는 나노초 구간으로 나눕니다. 떨어진 backfill 사이의 공백은 읽지 않습니다. SQL LIMIT 전 제외 조건, 분할 전 구간의 원시 행 상한과 누적 `BATTERY_MAX_ROWS` 상한을 유지합니다. 조회를 나눠 한 요청의 범위를 줄이는 것이며 총 읽기량 감소나 DB 파일 수 제한 회피를 보장하지 않습니다. pass 안에서 정규화한 읽기 전용 신호는 다섯 분석기가 공유하되, pass 사이에는 캐시하지 않아 늦은 입력을 다시 발견합니다. 필드와 무관한 scope 조회와 이전 값 무효화, 경고의 문맥 요구도 유지합니다. 누적 한도 초과·조회 실패 시 부분 결과를 저장하지 않습니다.
- 선택된 신호가 없어도 조회에서 확인한 scope를 경고 분석에 전달하므로, 이전 경고 값은 입력 부재에 맞춰 무효화됩니다. `battery.conditions.diagnostics`의 수치는 분석에 전달된 신호 집합을 설명하며 전체 CAN 원본 행 수나 수집 완전성 지표가 아닙니다.
- status/restore 파일이 없거나 파싱 불가하면 `datalake_aggregate_status_known=0` / `datalake_restore_verification_known=0`이며 시각·성공을 만들어내지 않습니다. `datalake_restore_verification_timestamp_seconds`는 마지막 성공한 **오프라인 archive SHA·SST identity 검증 및 staged 복원 완료** 시각입니다(legacy SHA256 SST는 hash 검증). 이후 DB 재기동·SQL 확인 성공을 뜻하지 않습니다. 오래된 성공, 새 실패, 진행 중, 미관측을 각각 구분하세요.

## 백업과 복구

**DB 쓰기를 멈춘 뒤 수행하는 오프라인 작업입니다.** 운영 중인 DB를 복사하는 백업이나 주기 실행 스케줄러는 제공하지 않습니다. 외부 생산자도 정지·버퍼링하고, GitOps 자동 재기동이 백업 중 DB를 시작하지 않도록 조정하세요.

### 백업

서버의 기존 Compose 프로젝트와 `.env`로 실행합니다. Home/MQTT를 사용한다면 해당 프로필도 `.env`에 유지하세요.

```bash
docker compose --env-file .env stop
BACKUP_OFFLINE_CONFIRMED=1 docker compose --env-file .env --profile backup run --rm backup backup
# 백업 결과와 종료 코드를 확인한 다음 재기동
docker compose --env-file .env up -d
```

`BACKUP_OFFLINE_CONFIRMED=1`은 실제 정지를 대신하지 않습니다. 스크립트는 DB가 응답하면 작업을 거부합니다.

- 백업 범위는 `greptime-data`, `greptime-etc`와 S3 모드의 SST 객체입니다. **Grafana 사용자 설정, Alloy 큐, 차량 spool/outbox, `.env`, Pi CAN receiver raw 볼륨은 포함되지 않습니다.** 직접 파일은 [오프라인 전체 볼륨 백업](#직접-파일-복구용-오프라인-전체-볼륨-백업)이 따로 필요합니다.
- S3 모드는 SST를 `<S3_BACKUP_PREFIX>/_sst/` 공유 pool에 증분 저장합니다. 첫 실행에는 기존 SST를 모두 서버 측 COPY하고, 이후에는 bucket·live root/key·크기·원본 ETag가 같은 SST를 재사용해 신규 identity만 복사합니다. 각 세대의 manifest/COMPLETE는 전체 복원 목록을 담으므로 이전 세대 archive를 순차 적용하지 않습니다. 기존 full SST 백업도 복원할 수 있습니다. WAL·설정 tar와 DB offline 조건은 그대로입니다.
- S3 SST는 소스 identity로 주소화한 공유 pool에 HEAD → 조건부 서버 측 COPY → HEAD 검증으로 보관합니다. 비교 가능한 서버 checksum은 대조하지만 primary SST의 checksum 부재는 조건부 identity COPY를 허용하며 내용 digest 증명은 아닙니다. 새 per-SST `.json` 없이 검증된 COMPLETE inventory를 guard당 한 번 읽어 재사용하고, 정규 pool 키로 orphan·GC 재시도를 발견합니다. 원본/복사본 전체 GET은 하지 않습니다. archive·sidecar·manifest·완료 표식 PUT은 응답과 HEAD의 명시적 `ChecksumSHA256` 일치를 요구하며 미지원은 로컬을 보존하고 실패합니다(GET fallback 없음). live prefix와 `S3_BACKUP_PREFIX`는 겹치면 안 됩니다.
- backup/retention은 `_locks/` claim으로 직렬화하고 복원은 세대 `refs/`로 참조를 보호합니다. 승인된 retention만 남은 세대가 참조하지 않는 pool 객체를 정리합니다. 강제 종료 시 남은 claim/ref는 자동 만료시키지 않으며, 소유 작업의 종료를 확인하기 전에는 제거하지 마세요. 공급자의 강한 LIST/GET 일관성이 전제입니다.
- retention/GC의 같은 잠금·평가 단계에서는 상위 prefix 조회에 포함된 SST pool 목록을 함께 사용합니다. 세대 삭제 뒤에는 새 목록으로 다시 평가하며, 참조 보호·보조 객체 검증·삭제 후 확인은 생략하지 않습니다.
- inventory JSON(`manifest.json`의 archive 내/원격 사본과 `COMPLETE`)은 **각각 비압축 UTF-8 64 MiB 이하**여야 합니다. 백업 생성과 로컬·원격 복원에 같은 한도를 적용하며 초과한 백업은 성공으로 보고하지 않습니다. 8,000개 이상의 SST도 이 바이트 한도 안이면 복원할 수 있습니다. checksum sidecar는 1 MiB 이하입니다. JSON 읽기는 한도와 chunk 크기로 제한하고 원격 응답 스트림은 성공·실패 모두 닫습니다. **archive 전체나 SST 데이터 총량에는 이 JSON 한도를 적용하지 않습니다.**
- `BACKUP_KEEP=7`과 `CAN_BACKUP_KEEP=7`은 실패 업로드를 포함한 **로컬 보관 세대의 하드 상한**입니다. 성공 뒤 기존 archive를 자동 삭제하지 않고 다음 생성을 거절합니다. 로컬 바이트는 각각 기본 100 GiB이며 `BACKUP_LOCAL_MAX_BYTES`와 `CAN_BACKUP_LOCAL_MAX_BYTES`로 조정합니다. 공유 SST 백업·retention의 잠금은 같은 backup prefix에만 적용하며, RAW·CAN 업로드나 다른 prefix의 작업을 버킷 단위로 직렬화하지 않습니다. 원격 저장량 하드 상한은 제공하지 않습니다. 자동 retention 평가·삭제는 없고 별도 승인된 명시적 `retention enforce`만 세대 retirement·미참조 pool GC를 수행합니다. [원격 보존 정책](backup-retention.md)을 확인하고 복구 prefix에 임의 만료 lifecycle을 설정하지 마세요.
- `storage-cost-budget`은 합성 backup+RAW 비용 모델의 CI 게이트이며 운영 청구·배포 승인이 아닙니다. 정책(`config/cost-budget.json`)은 1200GiB, 월 4회, RAW 200GiB/월을 가정합니다. 가격은 decimal GB(1GB=10^9 bytes)로 계산하고 저장료는 `max($6/월, GB-month×$0.006)`, egress는 고정 1200GiB 기준 3배 allowance 뒤 `$0.01/GB`를 가정합니다. query·restore·other egress=0은 관측된 0이 아닌 모델 입력이며 CAN은 별도 게이트입니다. 계정의 다른 사용량과 실제 요금제·무료 allowance 범위를 확인해야 합니다([가격 출처](https://www.idrive.com/s3-storage-e2/faq-pricing#egress-policy), 정책 확인일 2026-10-14).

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
| Home/MQTT 대시보드에 데이터 없음 | 서버 확장 프로필, 생산자 설정, raw 수신, `HOME_AGG_SOURCES` |
| 저장소 변경 후 preflight 거부 | 기존 볼륨에 다른 스토리지를 연결했는지 확인. 강제 우회 대신 새 볼륨 복원 |
| 백업·복원 거부 | DB 실제 정지, 오프라인 확인 플래그, 빈 복원 대상, S3 객체 충돌 |

진단 로그를 공유할 때도 토큰·비밀번호·인증 헤더·개인 데이터가 포함되지 않았는지 확인하세요.

## 레거시 CAN decoded-outbox backpressure (issue #11)

- decoded outbox 행 수와 canonical UTF-8 바이트에 high/low watermark를 둡니다. 기본값은 행 20000/15000, 바이트 32/24 MiB이며 `CAN_OUTBOX_HIGH_ROWS/LOW_ROWS/HIGH_BYTES/LOW_BYTES`(`work` 플래그 `--outbox-high-rows` 등)로 조정합니다. high에서 **decode만 pause**하고 raw 수신은 기존 reserve/인증/원자적 commit 정책 그대로 계속 받습니다.
- 경계 진동 방지: pause 중에는 행·바이트가 모두 low 이하로 내려가야 재개합니다. 이미 staged된 batch는 최대 한 `DECODE_ROW_BUDGET` batch만큼 high를 초과할 수 있습니다(문서화된 최대 overshoot). ACK 삭제·checkpoint 여유는 disk reserve가 그대로 담당하며, 이 기능은 raw 전체 저장량을 무한히 안전하게 만들지 않습니다.
- commit→wake 힌트(`accept→decode`, `decode→upload`, full-ACK 삭제→decode)는 idle sleep만 건너뛰는 최적화입니다. 분리 실행에서는 `accept→decode` 힌트가 프로세스를 넘지 않으므로(수신 프로세스 내 threading.Event), worker는 주기적 영속 상태 재조회로 새 raw를 발견합니다. `decode→upload`와 full-ACK→decode 힌트는 worker 내부에서 그대로 동작합니다. SQLite 상태가 최종 근거이므로 notify 유실·restart·race에서도 주기적 테이블 재조회로 진행합니다. 실패한 downstream은 자체 retry 간격으로만 재시도하고 신규 raw 알림마다 busy retry하지 않습니다.
- 바이트 카운터(`archive_meta.outbox_bytes`)는 decode-insert와 delete(flush full-ACK) 각각과 같은 transaction에서 유지되며, rollback 시 함께 취소됩니다. 기존 archive는 기동 시 outbox 테이블에서 1회 backfill합니다(`Archive` init의 `_migrate_outbox_bytes`). 핫패스 사용량(`outbox_usage()`)은 archive_meta 카운터를 읽고, 정합 검증용 전체 스캔은 `outbox_table_usage()`를 사용합니다.
- 측정 harness(부모 실행): `python -m unittest discover -s tests -p test_can_backpressure.py`, 저유량 accept→decode→full ACK p50/p95/p99와 장애 중 DB/WAL/outbox 증가·회복 drain rate·raw 수신 지연 비교는 `tools/benchmark_can_pipeline.py` harness로 수행합니다.

# AI 증분 집계 (sequence fence)

`ai_section`은 전체 재계산(oracle)을 그대로 두고, 펜스가 증명될 때만
fenced delta로 건너뜁니다. 타임스탬프 HOLD는 없습니다: 서버 DEFAULT
스탬프는 가시성보다 먼저 찍히므로 유한 hold는 임의 지연을 보장하지
못합니다.

소스 핀: GreptimeDB v1.2.1 (커밋 `179ff8e`,
`src/operator/src/insert.rs` L394-448 `fill_reqs_with_impure_default`,
`src/mito2/src/worker/handle_write.rs` L79-95, Flight DoGet
`src/servers/grpc/flight.rs`, terminal 워터마크
`src/servers/grpc/flight/stream.rs`, Rust Ticket 구성
`src/client/src/database.rs` L739-751/778-797). 런타임 동일 버전 +
캐시 venv `grpcio==1.84.0`/`pyarrow==25.0.1`/`protobuf==6.33.6`
(내부 `GREPTIME_GRPC_URL=grpc://greptimedb:4001`, TLS 헬퍼 포함;
https/grpcs는 `grpc.secure_channel`, 평문 downgrade 없음).

## 발견 경로

- Arrow Flight DoGet + `x-greptime-flow-extensions`:
  `flow.return_region_seq=true` 항상, 펜스 읽기에는
  `flow.incremental_mode=memtable_only` +
  `flow.incremental_after_seqs={region_id: seq}` 추가.
- 응답은 끝까지 drain한 뒤 terminal metadata의
  `region_watermarks=[{region_id, watermark}]`를 upper로 쓴다.
  watermark 0은 유효(빈 테이블), 누락/null/`UNPROVED`는 미증명이다.
- fenced 쿼리는 `(lower, upper]` 구간의 변경 키 최신 행만 돌려준다
  (누적 메트릭 delta가 아님).
- 저장 펜스에 없는 반환 리전이 **하나라도 있으면** generation
  reset(신규/재분할/재생성 리전)으로 보고 전체 복구한다. 전부
  새 리전인 경우만이 아니다. seq 0으로 가정하지 않는다.
- `lower == flushed` noop는 행 0 + 같은 upper로 정상이다.
  `lower < flushed`는 서버가 `STALE_CURSOR ... retry_hint:
  FALLBACK_FULL_RECOMPUTE`로 돌려준다(실측 gRPC status는 INTERNAL;
  status 코드가 아니라 본문 마커로 판정). 이 경우 해당 원본을 처음부터 다시 읽는다.
  같은 프로세스에 직전 커밋과 일치하는 임시 SQLite 색인이 있으면
  투영한 행의 SHA-256과 중복 횟수를 비교한다. 기존 행이 모두 남아 있고
  리전과 순번이 유효할 때만 새 행의 세션·날짜를 다시 계산한다.
  비교는 매번 롤백하고 저장과 체크포인트가 성공해야 색인을 갱신한다.
  행 삭제·교체, 색인 부재, 한도 초과 시 전체 복구한다. 요약 조회에서
  동시 파일 읽기 한도에 걸리면 남은 키 범위를 시각 기준으로 양분한다.
  같은 시각에 파일이 몰려 분할이 불가능하면 체크포인트를 유지하고 실패한다.
- HTTP `/v1/sql`은 펜스를 돌려주지 않으므로 **발견**에는 쓰지
  않는다. 단, dirty 세션/날짜의 scoped 재조회와 전체 oracle은 HTTP
  SQL 그대로다(아래 재계산 절).
- 스톡 pyarrow Flight 클라이언트는 Greptime terminal NONE 프레임을
  읽지 못하므로 raw grpcio + 공식 protobuf + pyarrow IPC를 쓴다
  (`scripts/database/greptime_flight.py`). IPC 스풀은 1 MiB까지 메모리에
  두고, 다음 프레임이 한도를 넘기면 복사 전에 임시파일로 전환한다.
  이 한도는 IPC 스풀에만 적용되며 수신 프레임·디코드 결과의 메모리까지
  제한하지는 않는다. EOF·워터마크 검증 후 `open_stream`으로 dictionary
  배치까지 디코드한다. 일반 조회는
  max-row를 넘으면 실패하며, 전체 복구의 sink는 같은 값을 청크당
  상한으로 사용한다. 타임스탬프는 int64 ns 정밀도로 읽는다.

## 재계산 (global merge + cohort)

- dirty 세션은 전체 이벤트 히스토리 + 해당 날짜 전체를 기존
  summarize/merge oracle로 재계산한다. 날짜별 재merge가 아니라
  세션 히스토리와 dirty-day 행을 합친 뒤 **한 번만** 전역 merge한다:
  날짜별 재merge는 날짜를 넘나드는 native 매칭(Aug trace + Sep native
  log)을 깨뜨린다.
- cohort: dirty day에 행이 있는 모든 세션은 날짜가 달라도 전체
  히스토리를 가져온다(native-over-trace는 세션 단위, 날짜 단위가
  아님). 같은 날의 무관 세션도 cohort에 포함되지만, 쓰기는 dirty
  세션(세션 요약)과 dirty day 버킷(일별/도구별)으로만 제한하므로
  무관 날짜를 부분 컨텍스트로 덮어쓰지 않는다.
- 세션 ID가 없는 행도 유효한 raw다(일별/도구별 집계 대상): dirty
  day는 전체 delta 타임스탬프에서 시드하고, 세션 키가 비어도
  day/cohort 재계산을 수행한다. 행이 정말 하나도 없을 때만 noop이다.
- 세션 히스토리는 ID 64개씩 나누어 조회하되 결과를 모아 한 번만
  merge한다. 여러 세션 별칭 때문에 배치가 겹치는 동일 행은 합칠 때
  중복 제거한 뒤 전체 행 상한을 적용한다. 날짜를 임의로 잘라 과거
  native 매칭을 생략하지 않으며, 상한 초과 시 기존 전체 복구로 전환한다.
- 최초 변경 세션은 날짜 제한 없이 조회한다. 같은 날 발견한 추가 세션에 한해
  해당 테이블에서 이미 전부 읽은 UTC 날짜를 이력 조회에서 제외한다.
  연속된 날짜만 한 구간으로 묶어 중간에 읽지 않은 날도 빠짐없이 가져온다.
  구간이 64개를 넘으면 원래 세션 이력을 그대로 조회한다.
- 날짜별로 읽은 행은 각 별칭이 일치하는 세션 배치 순서대로 합친다. 배치별
  상한은 재사용한 행과 추가 조회 행의 합계에 적용하고, 전체 상한은 같은
  pass의 identity 집합으로 중복을 제거한 뒤 적용한다. 같은 span이나 호출이
  여러 날짜에 걸쳐 중복돼 첫 행을 확정할 수 없으면 해당 배치만 날짜 제한 없이
  다시 조회해 원래 순서를 따른다.
- 이전 세션 anchor 삭제는 대체 행 INSERT가 모두 성공한 뒤 최대 32개 조건씩
  묶는다. 대체 행 INSERT 실패 시 이전 anchor와 sequence fence를 보존한다.

## 메트릭

- 논리 테이블별 펜스로 읽는다(같은 물리 테이블의 두 논리 테이블도
  논리 리전 ID가 다르며 물리 시퀀스를 공유한다). 어느 테이블에서든
  STALE·신규 리전·전송 실패가 나면 raw delta가 비어도 전체 복구
  후에만 커밋한다.
- 펜스 delta는 변경 행만 담으므로, dirty 세션의 전체 히스토리와
  dirty day의 전체 계기를 scoped로 다시 읽어 누적 카운터의 기준점과
  손대지 않은 계기를 보존한다. 세션/날짜 범위 한정이며 무제한 전체
  스캔이 아니다.
- 메트릭 재조회는 세션 ID와 dirty 날짜를 합쳐 최대 64개 조건씩 묶고,
  같은 배치에서는 기존 OR 조건으로 한 번에 읽는다. 세션의 전체 이력과
  dirty 날짜의 다른 계기를 보존하며, 배치 사이 중복은 전체 merge에서 제거한다.
- 테이블 목록과 메타데이터는 같은 pass의 카탈로그 조회 결과를 공유한다.
  다음 pass에서는 새로 조회하므로 테이블 추가·삭제를 계속 발견한다.
  여러 metric 테이블의 컬럼도 한 번의 `information_schema.columns` 조회로
  읽으며, 필요한 컬럼을 증명하지 못하면 기존 fail-closed 경로를 따른다.

## 상태

`ai_aggregate_state` scope='ai' 단일 행:

- `fence`: `{table: {region_id: seq}}` upper JSON (커밋된 펜스).
- `price_digest`: LiteLLM 가격표 sha256('none' 포함). 변경 시 전체
  비용 셀 재빌드.
- `config_revision`: `'ai:fence-v4'` 불일치 시 전체 복구. 기존 v1/v2/v3 상태도
  신규 입력 여부와 무관하게 한 번 완전히 재계산하고 누락·오래된 일별 키를 정리한다.
- `input_digest`: 메트릭 레지스트리 `[(table, instrument)]` JSON.
  테이블 추가/삭제/개명 시 전체 복구(COUNT+MAX 스캔 없음).
- `committed_at`: 커밋 wall 시각. 파생 상태 TTL 없음.

상태 테이블 준비 DDL은 해당 실행 설정·연결의 첫 증분 호출에서 수행하고,
정상 pass마다 반복하지 않는다. 상태 테이블이나 필요한 열이 사라지면
다시 준비하고 전체 복구한다. 이 준비 상태는 영속 checkpoint를 대신하지 않는다.

커밋은 파생 쓰기와 오래된 일별 키 정리가 전부 성공한 뒤에만 upper를 기록한다. 전송 실패는
체크포인트를 전진시키지 않는다(실패하면 펜스가 뒤에 남아 다음
패스가 같은 구간을 재발견한다). deps/endpoint 미증명이나 terminal
watermark 누락으로 upper를 증명하지 못하면 기존 체크포인트를
보존하고 실패한다. 빈 펜스로 초기화하거나 부분 스냅샷을 커밋하지 않는다.

세션·활동·사용량·도구·로그 요약은 저장된 값과 이번 집계의 모든 열을 비교해
신규 행과 값이 달라진 행만 쓴다. JSON 객체의 키 순서는 무시하고 NULL과
숫자 0은 구분한다. 세션은 시작 시각을 확인할 때 저장값도 함께 읽는다.
직전 실행에서 새 시작 시각을 저장하고 이전 행 삭제에 실패했다면, 다음
실행에서 새 행을 다시 쓰지 않고 남은 이전 행을 정리한다.

일별 사용량·도구 집계는 새 행을 모두 쓴 뒤, 재계산 결과에 없는 기존 키를
삭제한다. 늦게 도착한 모델 정보로 `unknown` 그룹이 다른 모델로 옮겨져도
두 그룹이 함께 남지 않는다. 증분에서는 dirty 날짜만, 전체 복구에서는
보존 경계 이후의 완전한 날짜만 정리하므로 일부 원본이 만료된 날은 유지한다.
증분에서는 대상 날짜를 최대 64개씩 묶고 중간에 빠진 날짜는 제외한다.
기존 일별 요약은 최대 500행씩 keyset 방식으로 읽고 삭제 조건은 최대 32키씩 보낸다.
일별 후보와 삭제할 키는 임시 SQLite에서 대조한다. 임시 공간은 집계 결과
크기에 따라 늘어나며 실패해도 다음 실행에서 다시 만든다. 쓰기·정리 실패 시
체크포인트는 유지한다. 무변경 AI 증분에서는 요약 조회를 건너뛴다.
로그는 같은 주기에 독립적으로 원본을 집계하며 기존 조회 범위와 행 상한을 유지한다.

client·provider·model·tool 차원은 그룹화 전에 SQL 저장과 같은 문자열 표현으로
정규화한다. 숫자 `123`과 문자열 `"123"`은 같은 키로 합산하며, 증분과 디스크
복구가 같은 규칙을 사용한다. 기존 누락·빈 값의 기본값 처리는 유지한다.

## 복구

- `AGG_AI_FULL_REBUILD=1`: 매 패스 전체 재계산(명시적 복구 절차).
- 색인으로 검증할 수 없는 STALE·digest/revision 불일치 또는 일반 조회의 max-row 초과 시
  `scripts/analytics/ai_recovery.py`의 디스크 기반 전체 복구를 사용한다.
  `AGG_MAX_ROWS` 기본값은 그대로이며 원본 전체 행 수의 상한이 아니다.
- 각 Flight 응답의 terminal watermark와 네트워크 EOF를 확인한 뒤
  IPC를 제한된 크기로 디코드해 임시 SQLite에 저장한다. 원본을 HTTP로
  다시 읽거나 시간/OFFSET 페이지마다 다른 스냅샷을 조합하지 않는다.
- 전역 중복·부모/자식·native 우선순위·turn 비용·도구 식별자를 디스크에서
  처리하고, 활동 집계도 같은 의미 규칙에 디스크 상태와 외부 정렬을 쓴다.
  단일 세션이 청크보다 커도 날짜별 부분 합을 덮어쓰지 않는다.
- 임시 SQLite만 rollback journal·동기화를 끄고 Flight 청크마다 commit하지 않는다.
  이 데이터는 pass 실패·종료 때 폐기되며 복구 원본이나 영속 checkpoint가 아니다.
  모든 파생 쓰기·정리 완료 뒤의 Greptime fence 커밋 순서는 유지한다.
  수집·정규화·출력 중 실패하면 임시 파일은 제거하고 기존 fence를 보존한다.
- 원본 컬럼명은 SQLite 스키마에 한 번만 저장하고 행에는 값만 저장한다.
  활동 trace는 전용 중복 제거·시각 인덱스로 정렬하여 큰 원본 payload를
  정렬 테이블에 다시 복사하지 않는다. 최신 종료 시각과 동률 입력 순서는 유지한다.
- 세션·일별·도구의 고정 크기 집계 상태는 합쳐서 128개만 캐시한다.
  퇴출 시 SQLite에 저장하고 재등장하면 누적값을 읽어 이어간다.
  작은 활동 필드 1,024개는 디코드한 값/디스크 참조를 캐시하되
  수정은 SQLite에 즉시 반영한다. 모델·세션 distinct 집합과 원본 이력은
  계속 디스크에 두며, 출력에 필요한 세션별 모델·일별 세션 집합만 저장한다.
- 과금 가능 여부와 native 우선순위는 정규화·native 병합 시 함께 저장한다.
  우선순위 적용과 과금 플래그 복원은 SQLite에서 처리하므로 같은 payload를
  여러 번 역직렬화하지 않는다. 부모 상쇄 검사도 실제 자식이 있는 후보만 읽는다.
  활동 속성은 정해진 컬럼 이름을 사용해 추출하며 NULL/0과 nested/flat 우선순위는 유지한다.
  `call`을 가진 native 로그가 없으면 span별 로그 병합 조회만 생략한다.
  로그가 있더라도 같은 `(client, session, call_id)`가 존재하는 스팬만
  SQLite 인덱스로 골라 역직렬화한다. ordinal 기준 첫 병합·중복 제거와
  일치하지 않는 스팬의 보존은 그대로 유지한다.
  비용·도구 등 나머지 로그 처리와 native 우선순위는 유지한다.
- 활동의 전역 unknown 표시는 세션마다 다시 순회하지 않고 한 번 반영한다.
  실제 선택된 cumulative 그룹에만 일별 셀을 만들며 NULL과 native 0의 구분,
  메모리·디스크 경로의 동일한 결과를 유지한다.
- 도구 여부도 정규화·native 병합 시 투영하여 도구가 아닌 span의 tool 중복 검사
  역직렬화를 생략한다. 활동 hot-state는 직렬화한 값이 같으면 SQL 갱신을 생략하되
  NULL·false·숫자 0은 구분한다. 완전한 session/day/tool/activity 결과가 oracle과 같아야 한다.
- 네 파생 테이블의 모든 배치를 쓴 뒤 일별 사용량·도구의 사라진 키를 정리하고,
  두 단계가 성공해야 해당 스냅샷의 upper를 커밋한다. 전송·디코드·디스크·쓰기·
  정리 실패 시 체크포인트는 전진하지 않으며 재시도는 완전한 입력으로 수렴한다.
- 기존 세션 anchor는 client별 `session_id IN (...)`으로 조회한다.
  수백 개 `(client, session_id)` OR 조건의 계획 비용을 피하면서
  만료된 원본을 가진 다른 client/세션의 집계는 보호한다.
  새 시작 시각과 다른 기존 anchor가 실제로 있을 때만 삭제 쿼리를 보낸다.
  실패 후 남은 이전 시작과 늦게 도착한 앞선 시작의 교체는 그대로 처리한다.
- 메트릭 단위 변환(`claude_code.active_time.total` 등)은 oracle과
  fenced 경로가 같은 `_ai_metric_unit` 헬퍼를 공유하므로
  단위/temporality 해석이 갈라지지 않는다.
- 로그 세션은 `log_attributes`의 네 가지 별칭마다
  `json_get_string(...) IN (...)` 조건 하나로 조회한다. body에만 있는
  세션 ID는 조회 키로 쓰지 않는다.
- 로그의 `log_attributes`·`resource_attributes`는 조회 시
  `json_to_string`으로 변환한다. Flight의 내부 JSONB 바이너리를
  UTF-8 문자열로 오인해 로그 전용 세션이나 native 사용량을 누락하지 않는다.

## 한계

- memtable-only 펜스는 flush되지 않은 컨텍스트를 스캔한다. 상수/O(1)
  조회를 주장하지 않는다. dirty 날짜·세션 자체가 크면 재계산도 커진다.
  flush가 저장 커서를 추월하면 빠른 전체 복구가 여전히 필요하다.
  이 버전의 SST에는 정확한 행별 sequence가 없어 flush를 넘는 delta를
  복원할 수 없다([네이티브 계약](https://github.com/GreptimeTeam/greptimedb/blob/179ff8e5099d35e217a5ffeb6e4096405824dd6c/docs/rfcs/2026-03-16-flow-inc-query.md#L43-L71)).
  처리 속도를 맞추려고 flush·조회 상한·펜스 검증을 약하게 만들지 않는다.
- TTL로 원본 일부가 만료된 세션/날짜는 기존 집계를 덮어쓰지 않는다
  (`fully_retained` 그대로).
- 전체 복구는 원본 크기에 비례하는 임시 디스크와 처리 시간이 필요하다.
  메모리를 제한한다고 전체 스캔이나 S3 읽기가 없어지는 것은 아니다.
  디스크 공간이 부족하면 기존 체크포인트를 보존한 채 실패한다.

## 격리 런타임 측정

macOS arm64, Python 3.13.14, GreptimeDB 1.2.1 File 저장소에서
`tools/benchmark_ai_incremental.py`로 원래 전체 재계산과 비교했다.
과거 trace 200/2,000개와 그 5% 로그를 같은 과거 한 시간에 고정하고,
신규 입력은 별도 날짜에 0개, 5개 세션의 trace/log 10행,
한 장기 세션의 trace/log 40행으로 독립 변경했다.
각 조건은 새 DB에서 3회 반복했고, 각 DB의 최초 재빌드·입력·두 번의
무변경 패스마다 네 파생 테이블의 모든 셀이 원래 구현과 일치했다
(18개 DB 쌍, 72개 패스 비교).

아래 값은 baseline → 변경 후 중앙값이다. 무입력은 6개 반복,
입력은 3개 독립 반복이다. 각 패스는 별도 Python 프로세스로 실행해
Flight/Arrow 최초 import 비용을 포함한다. 최초 전체 재빌드는 제외했다.
응답 bytes는 HTTP 응답 body와 serialized FlightData payload 합계이며
HTTP/2·TLS·헤더 비용은 포함하지 않는다. RSS는 전체 프로세스 peak다.

| 과거 trace | 신규 행 | HTTP raw 조회 행 → (+Flight 행) | 응답 bytes | wall ms | CPU ms | peak RSS MiB |
| ---: | ---: | --- | --- | --- | --- | --- |
| 200 | 0 | 210 → 0 (+0) | 95,217 → 8,852 | 62.64 → 115.81 | 18.28 → 99.64 | 41.5 → 79.9 |
| 2,000 | 0 | 2,100 → 0 (+0) | 902,491 → 8,856 | 425.81 → 120.45 | 102.25 → 98.02 | 52.5 → 79.4 |
| 200 | 10 | 220 → 20 (+10) | 98,782 → 66,397 | 73.61 → 166.77 | 19.96 → 110.44 | 41.8 → 81.0 |
| 2,000 | 10 | 2,110 → 20 (+10) | 906,066 → 73,722 | 454.60 → 175.73 | 108.04 → 111.43 | 52.6 → 81.0 |
| 200 | 40 | 250 → 80 (+40) | 108,690 → 87,839 | 69.06 → 161.96 | 20.79 → 112.66 | 41.9 → 81.5 |
| 2,000 | 40 | 2,140 → 80 (+40) | 916,004 → 95,224 | 418.41 → 185.07 | 104.64 → 122.31 | 52.9 → 81.8 |

변경 후 쿼리는 무입력에서 SQL 9개 + Flight 2개, 10행 입력에서
SQL 26개 + Flight 2개, 40행 입력에서 SQL 22개 + Flight 2개였다.
이 세 값은 과거 크기에 따라 늘지 않았다. 원래 SQL 수는 같은 순서로
27/32/28개에서 207/212/208개로 증가했다.
상태 관련 SQL 7개(스키마 확인·펜스 읽기·저장 포함)는 무입력에서도
발생했으며 요청 1,270–1,272 bytes, 응답 730–732 bytes,
서버 실행 합계 중앙값 1 ms였다. 레지스트리·파생 상태 조회 비용은
이와 별도이며 전체 응답 bytes에는 모두 포함했다.

raw 재조회는 제거됐지만 작은 fixture에서는 cold-start wall/CPU가
나빠졌고 Arrow 의존성 때문에 RSS도 늘었다. 2,000 trace fixture의
wall 감소를 운영 처리량·warm 장기 프로세스 성능으로 확대하지 않는다.
메트릭 단독 수정은 실제 native OTLP 논리 테이블에서 추가로 실행해,
동일 key/time의 commit 카운터 변경이 미변경 PR 카운터 2와
delta-temporality LOC 2를 보존하며 전체 재계산과 일치함을 확인했다.
session ID 없는 실제 trace도 일별 77/33 토큰을 보존했다.

재현에는 운영 DB가 아닌 별도 File 저장소와 고유한 새 DB prefix,
검증할 원래 구현의 별도 checkout, 같은 Python 의존성이 필요하다.
`--repeats 3`은 한 DB에서 입력 패스 한 번과 무변경 두 번을 뜻하므로,
독립 입력 중앙값을 얻으려면 새 prefix로 명령 전체를 세 번 실행한다.

```bash
python tools/benchmark_ai_incremental.py \
  --base-url http://127.0.0.1:4000 --grpc-url grpc://127.0.0.1:4001 \
  --db ai_bench_unique_run --user "$BENCH_USER" \
  --password-env BENCH_PASSWORD --baseline-root /tmp/ai-full-baseline \
  --matrix --history-sizes 200,2000 --repeats 3
```

같은 날 발생한 여러 세션의 이력이 얼마나 중복 조회되는지 확인하려면
위 명령의 `--matrix --history-sizes 200,2000`을
`--overlap-day --history 2000 --new few`로 바꾼다. 과거 2,100행과
신규 10행 가운데 9행의 날짜가 겹치고, 한 스팬은 더 이른 날짜의 지연 입력이다.
두 버전의 파생 테이블 전체가 같은지 먼저 확인한 다음 입력 패스의
`raw_sql_rows`, 응답 바이트와 실행 시간을 비교한다.

### 디스크 복구의 반복 처리 감소

macOS arm64/Python 3.12에서 같은 합성 trace 200,000행과 native 로그를
청크 500행으로 재생했다. 한 장기 세션과 750개 교차 세션을 각각 실행했으며,
실제 복구 reducer·쓰기 경로를 사용하되 Flight 입력과 HTTP 저장소는 격리 fixture였다.
아래는 변경 전 → 변경 후 한 번의 실행이며 cProfile 계측 비용을 포함한다.

| 입력 분포 | wall s | CPU s | 복구 peak RSS MiB |
| --- | ---: | ---: | ---: |
| 장기 세션 | 66.86 → 52.51 | 56.86 → 43.15 | 69.94 → 63.97 |
| 교차 세션 | 91.87 → 83.19 | 78.98 → 66.78 | 75.12 → 64.56 |

두 분포의 20,000/200,000행 모두 순수 전역 merge/activity oracle과
전체 키·셀을 비교했다. 금액의 합산 순서에 따른 오차에만 절대/상대 1e-12를
허용했고 식별자·개수·NULL·활동 셀은 정확히 일치했다.
이 측정은 네이티브 DB·네트워크·운영 주기나 S3 다운로드 감소의 증거가 아니다.
`tools/benchmark_ai_incremental.py`의 네이티브 계측은 `row_sink`로 받은 행도
세므로 청크 상한보다 큰 전체 복구를 Flight 0행으로 잘못 기록하지 않는다.

별도의 stock GreptimeDB 1.2.1/File 런타임에서는 최초 입력 210,002행을
청크 상한 200,000을 그대로 둔 채 복구했다. 체크포인트 뒤에 과거 시각의 행을
추가하고 실제 flush로 커서를 만료시킨 뒤 210,013행 복구가 106.90초에 완료됐다.
네 파생 테이블 전체가 명시적 전체 재계산과 일치했으며 늦게 flush된 17/3 토큰도
저장됐다. 후속 두 패스는 원본/쓰기 모두 0행, 각각 0.17/0.14초였다.
이는 격리된 합성 런타임 결과이며 운영의 300초 주기 충족을 보장하지 않는다.


# doda_datalake

코딩 에이전트의 사용량과 데이터레이크 운영 지표를 GreptimeDB에 모아 Grafana에서 보는 Docker Compose 프로젝트입니다.

[설치와 운영](docs/operations.md) · [코딩 에이전트 연결](plugins/README.md) · [개발과 검증](docs/development.md)

## 수집과 조회

- Codex, OMP, OpenCode2, Claude Code, AGY CLI와 [Hermes](plugins/hermes/README.md)를 연결할 수 있습니다. 클라이언트가 보고한 세션, 토큰, 비용, 도구 실행, 응답 성능을 조회합니다. 지원 필드는 클라이언트와 버전에 따라 다릅니다.
- Alloy가 OTLP를 받아 개인정보 필터를 거쳐 GreptimeDB에 저장합니다. 정기 집계는 AI 사용량·세션·도구와 일별 로그를 요약합니다. 비용은 클라이언트 보고값을 우선하며, 적용할 수 있는 공개 단가가 있으면 보충 추정합니다.
- Grafana는 AI 사용량, 도구, 세션, 응답 성능과 함께 GreptimeDB, 수집기, 저장소의 상태를 보여 줍니다. 보고되지 않은 값은 빈칸으로 표시하며, 관측된 0은 그대로 표시합니다.
- 코딩 에이전트 플러그인은 프롬프트, 답변·추론 원문, 도구 인자·결과와 파일 내용을 전송하지 않습니다. 세션·모델·도구 메타데이터에도 활동 내역이 드러날 수 있으므로 접근을 제한하세요.

```mermaid
flowchart LR
    agents[코딩 에이전트] -->|OTLP| ingest[Alloy / trace-privacy]
    ingest --> greptime[(GreptimeDB)]
    ops[DB · 수집기 · 저장소 지표] --> greptime
    greptime -->|AI · 로그 집계| aggregate[aggregate]
    aggregate --> greptime
    greptime --> grafana[Grafana]
```

## 합성 데이터로 체험하기

Python 3.12 이상, 로컬 Docker와 Docker Compose 2.24.4 이상이 필요합니다. 데모는 별도 Compose 프로젝트와 볼륨, loopback 포트, 임시 자격 증명을 사용합니다. 첫 실행에는 이미지와 의존성을 다운로드합니다.

```bash
python3 tools/demo.py start
python3 tools/demo.py status
python3 tools/demo.py check
python3 tools/demo.py stop
```

출력의 `grafana_url`에 사용자 `demo`와 `credentials_file`의 `GF_ADMIN_PASSWORD`로 로그인한 뒤 `/d/datalake-ai-usage`를 엽니다. `demo-known`은 입력 7·출력 3토큰, `demo-zero`는 관측된 0, `demo-unknown`은 미보고 사용량을 보여 줍니다. `check`는 실제 OTLP·집계·Grafana 조회, 전송 대기열 복구, 개인정보 필터, 오프라인 백업과 새 볼륨 복원을 검사합니다. 검사 중에는 데모가 잠시 중지되며, `stop`은 데모가 만든 자원만 정리합니다.

## 배포

| Compose 프로필 | 서비스 |
| --- | --- |
| `server` | GreptimeDB, OTLP 수집·필터링, AI·로그 집계, Grafana, 저장소 지표 |
| `backup` | GreptimeDB 오프라인 백업·복원과 레거시 CAN SQLite 백업·복원 |
| `can-receiver` | 기존 Pi uploader 호환을 위한 임시 CAN 수신기와 적재 worker |

`compose.yaml`은 서비스·설정·스크립트 원본에서 생성합니다. GreptimeDB는 기본적으로 S3 호환 저장소를 사용하며 로컬 파일 저장 모드도 지원합니다. S3 모드에서도 WAL과 작업 캐시를 보관하는 로컬 볼륨이 필요합니다.

기존 Pi uploader는 파일 수신기와 worker를 별도로 켜서 연결합니다. 운영자가 제공하는 DBC·정의 JSON과 CAN 원본은 비공개 볼륨에 둡니다. 기존 수집 환경에서 이전할 때는 [데이터와 저장소 정리 절차](docs/operations.md#기존-환경에서-이전)를 따르세요.

## 라이선스

프로젝트 자체 코드와 문서는 [MIT License](LICENSE)를 따릅니다. 외부 정의·패키지·컨테이너는 각각의 이용 조건이 적용됩니다. [외부 출처 및 고지](THIRD_PARTY_NOTICES.md)

[기여 안내](CONTRIBUTING.md) · [보안 신고](SECURITY.md)

# gpu-observability

Open AI-Factory GPU 오케스트레이션의 **GPU 클러스터 관측·프로파일링**(Observability & Profiling, `OBS`, L6 통합 관측·프로파일링 계층) 모듈입니다. GPU·노드·Pod·Job 4계층 지표와 프로파일을 수집, 정규화해 REST API(`/api/v1`)로 제공하는 FastAPI 서비스(`obs-api`)입니다. GPU 자원, 워크로드 상태, GPU 할당 이력, 프로파일링 세션, AI 런타임 지표를 조회합니다.

- 프레임워크: FastAPI, Python 3.12+
- 데이터 원천: Prometheus 호환 TSDB(DCGM exporter 등), Loki, Pyroscope, Kubernetes API, PostgreSQL 메타데이터 DB
- 읽기 전용 Provider입니다. 스케줄링이나 제어 명령을 내리지 않습니다. 클러스터에 쓰는 동작은 프로파일링 세션의 Pod label 적용 하나이며 기본값은 꺼져 있습니다(`OBS_PROFILE_ACTUATION=none`).
- 결측은 `0`으로 채우지 않습니다. `availability`, `missing_reason`, `identity_status`로 표시합니다.

## 빠른 시작

```bash
python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp .env.example .env
python -c "import secrets; print(secrets.token_urlsafe(32))"   # 결과를 .env의 OBS_JWT_SECRET에 넣는다
# 로컬 개발이면 .env에 OBS_AUTH_MODE=dev와 OBS_DEV_USERS도 넣는다
python -m app --env-file .env
```

- Swagger UI: `http://localhost:9001/docs` (dev 모드. 그 밖에는 `OBS_API_DOCS=true`일 때만)
- liveness, readiness: `GET /healthz`, `GET /readyz` (인증 없음)
- 기본 포트는 `9001`입니다. `python -m app --port <port>` 또는 셸의 `UVICORN_PORT`로 바꿉니다.

설정은 환경변수로만 받습니다. 전체 목록은 [.env.example](./.env.example)에 있습니다. 클러스터 주소, 계정, 키는 코드에 두지 않습니다.

## 인증

| 모드(`OBS_AUTH_MODE`) | 토큰 발급 | 검증 |
|---|---|---|
| `dev` | `POST /api/v1/auth/token`이 HS256 토큰을 발급. 계정은 `OBS_DEV_USERS` | `OBS_JWT_SECRET` |
| `oidc` | Keycloak이 직접 발급. 사용자와 Swagger는 Authorization Code + PKCE, 외부 서비스는 client credentials | Keycloak JWKS(RS256), `iss`, `aud`, `sub`, `exp` 필수 |

- `OBS_AUTH_MODE`가 없거나 비어 있으면 `oidc`로 동작합니다. `oidc`인데 `OBS_OIDC_ISSUER`가 없거나 모드 값이 잘못됐으면 서버가 기동하지 않습니다.
- `dev` 모드는 로컬 개발 전용이며 `OBS_AUTH_MODE=dev`로 직접 켭니다. `OBS_JWT_SECRET`이 비어 있거나 32바이트 미만이거나, 예시 문구(`change-me` 등)나 반복 문자로 되어 있으면 서버가 기동하지 않습니다. 기본 계정은 없으며 `OBS_DEV_USERS`에 직접 지정합니다. 같은 사용자 이름으로 5분 안에 5번 실패하면 그 이름은 남은 시간 동안 `429 RATE_LIMITED`(`Retry-After`)를 받습니다.
- 운영 배포는 `oidc` 모드를 사용합니다. 이 모드에서는 로컬 계정과 `/auth/token`이 없습니다.
- `/docs`, `/redoc`, `/openapi.json`은 dev 모드에서만 열립니다. 다른 모드에서 열려면 `OBS_API_DOCS=true`를 지정합니다(인증 gateway 뒤에서만). 계약 파일은 `python -m app.components openapi <component>`로 서버 없이 만듭니다.
- `oidc` 모드에서 `obs.admin`은 이 API client(`OBS_OIDC_CLIENT_ID`)의 client role로만 인정합니다. 토큰의 `scope` 클레임과 realm role에 있는 `obs.admin`은 무시합니다. realm role은 같은 realm의 모든 client가 공유하기 때문입니다. Keycloak에서 `obs.admin`을 사용자가 요청할 수 있는 client scope로 두지 않습니다.
- `oidc` 모드에서 JWKS 주소(`OBS_OIDC_JWKS_URL`, 없으면 `OBS_OIDC_ISSUER`에서 만든 주소)는 https여야 기동합니다. http는 같은 호스트(`localhost`, `127.0.0.1`, `::1`)만 허용합니다.
- dev 토큰 수명 `OBS_TOKEN_TTL_SECONDS`는 60~3600초만 허용합니다. 발급한 토큰을 폐기하는 목록이 없어 수명이 곧 노출 기간입니다.
- scope: 일반 조회 `obs.read`, 프로파일링 세션 `obs.profile.write`, 결과 업로드 `obs.profile.upload`, 스케줄러 조회 `obs.scheduler.resolve`, 이벤트 `obs.events.pull`. `obs.admin`은 전체를 포함합니다. 목록은 `GET /api/v1/auth/scopes`에서 확인합니다.
- 오류 본문은 `application/problem+json` 형식이며 확장 필드 `code`, `message`, `details`, `correlation_id`를 포함합니다. 요청 추적 헤더는 `X-GPUORC-Correlation-Id`입니다.

## API 개요

| 영역 | 주요 경로 |
|---|---|
| 카탈로그 | `/catalog/metrics`, `/catalog/capability-profiles`, `/catalog/reason-codes` |
| 클러스터, 노드 | `/clusters`, `/clusters/{id}`, `/clusters/{id}/nodes`, `/clusters/{id}/nodes/{name}`, `/nodes`, `/clusters/{id}/topology` |
| GPU | `/gpus`, `/gpus/{uuid}`, `/gpus/{uuid}/metrics`, `/gpus/{uuid}/instances`, `/gpus/{uuid}/allocations`, `/gpus/anomalies`, `/clusters/{id}/gpu-summary` |
| 워크로드 | `/workloads`, `/workloads/{id}`, run, 상태 이력, JCT, 이벤트, 타임라인 |
| 관측 | `/observations` (domain: `gpu`, `node`, `network`, `ai_runtime`, `scheduler`), `/data-quality` |
| 프로파일링 | `/profile-sessions`, `/profile-sessions/{id}`, `/profile-sessions/{id}:stop` |
| AI 런타임 | `/workloads/{id}/ai-runtime`, `/inference/models/saturation`, `/training/jobs/{id}/progress` |

모든 응답은 `{schema_version, data, quality, meta, links}` envelope을 공유합니다. 데이터 모델과 오류 모델은 `/openapi.json`에 있습니다. 아직 원천이 연결되지 않은 경로는 `501 NOT_IMPLEMENTED`를 반환하며 OpenAPI에 `[planned]`로 표시됩니다.

```text
GET /api/v1/gpus?cluster_id=<cluster_uid>&include=metrics&limit=50
GET /api/v1/gpus/<gpu_uuid>/metrics?standard_name=gpu_power_watts&standard_name=gpu_utilization_ratio
GET /api/v1/clusters/<cluster_uid>/topology
```

### 동작 요약

- **GPU 조회**: DCGM 메트릭 카탈로그(`app/data/nvidia-dcgm.v1.json`)를 기준으로 표준 이름을 원천 메트릭에 연결합니다. 시계열 범위는 최대 7일이며 series와 point 예산을 넘으면 `429 SERIES_LIMIT_EXCEEDED`입니다. 원천 장애 시 cache를 최대 120초 보존하고 `partial` 또는 `stale`로 표시합니다.
- **Kubernetes 수집**: `OBS_KUBE_API_URL`(또는 명시한 `OBS_KUBE_CONFIG`)을 설정하면 Namespace, Node, Pod, Job, controller, 허용 CRD, Event를 list/watch합니다. 저장은 UID, owner reference, 허용한 상태와 자원만 하며 env, command, args, 임의 annotation은 저장하지 않습니다. 수집기는 cluster별 advisory lock을 가진 replica 하나만 동작합니다.
- **GPU 할당 이력**: DCGM exporter의 Pod decoration을 주기적으로 읽어 할당 구간을 기록합니다. Pod UID는 같은 이름의 Pod가 해당 Node에 있을 때만 확정하고 `identity_status=DERIVED`로 표시합니다. tenant 인가에는 검증된 구간만 사용합니다.
- **프로파일링 세션**: 상세 수집(`detailed`)과 진단 수집(`diagnostic`)은 명시적 세션으로만 시작하며 자동 승격은 없습니다. 세션은 TTL(1~600초)과 동시 세션 상한(cluster `OBS_PROFILE_MAX_SESSIONS_PER_CLUSTER`, node, 대상 namespace `OBS_PROFILE_MAX_SESSIONS_PER_NAMESPACE` 기본 1)을 가지며 `Idempotency-Key`를 지원합니다.
- **AI 런타임**: vLLM 메트릭으로 실행 중과 대기 중 요청, KV cache 사용률, TTFT, TPOT, ITL, E2E 지연, token 처리량을 반환합니다.
- **tenant 범위**: 일반 계정은 issuer/subject binding의 namespace와 유효시간 안에서만 조회합니다. 다른 tenant와 공유하는 노드의 OS, kernel, kubelet, container runtime 버전과 `system_uuid`는 비우고 `missing_reason=disabled_by_policy`로 표시합니다. 관측 snapshot은 principal별로 32개, 32MiB까지 보관하고 넘으면 오래된 것부터 지웁니다.

## PostgreSQL

스키마는 Alembic으로 관리합니다. API 기동은 migration을 실행하지 않습니다.

역할은 셋으로 나눕니다. 소유 역할 `obs_owner`는 로그인하지 않고 스키마와 테이블만 소유합니다. migration 계정 `obs_migrator`는 superuser가 아닌 `obs_owner` 멤버입니다. 앱 계정 `obs_api`는 DML 권한만 가집니다. 관리자(superuser)로 한 번 만들고, 비밀번호는 `psql`의 `\password <역할>`로 넣어 셸 이력에 남기지 않습니다.

```sql
CREATE ROLE obs_owner NOLOGIN;
CREATE ROLE obs_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS IN ROLE obs_owner;
CREATE ROLE obs_api LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
ALTER ROLE obs_api SET statement_timeout = '30s';
ALTER ROLE obs_api SET idle_in_transaction_session_timeout = '60s';
CREATE DATABASE obs_metadata OWNER obs_owner;
```

migration은 `obs_migrator`로 접속하고 세션 역할을 `obs_owner`로 바꿔 실행합니다. 그래야 테이블 소유자가 `obs_owner`가 됩니다.

```bash
OBS_DATABASE_URL='postgresql+psycopg://obs_migrator@<host>:5432/obs_metadata?options=-c%20role%3Dobs_owner' python -m alembic upgrade head
```

migration 뒤 같은 접속(세션 역할 `obs_owner`)으로 앱 권한을 줍니다.

```sql
GRANT CONNECT ON DATABASE obs_metadata TO obs_api;
GRANT USAGE ON SCHEMA public TO obs_api;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO obs_api;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO obs_api;
ALTER DEFAULT PRIVILEGES FOR ROLE obs_owner IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO obs_api;
ALTER DEFAULT PRIVILEGES FOR ROLE obs_owner IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO obs_api;
REVOKE INSERT, UPDATE, DELETE ON public.alembic_version FROM obs_api;
```

앱의 `OBS_DATABASE_URL`에는 `obs_api`를 씁니다. 앱은 새 연결마다 로그인 역할을 확인해 superuser, CREATEROLE, BYPASSRLS 역할이면 연결을 거부하고 `503 BACKEND_UNAVAILABLE`(`reason: privileged_role`)을 돌려줍니다. DB 호스트가 localhost나 Unix 소켓이 아니면 URL에 `sslmode=verify-full`(또는 `verify-ca`)과 `sslrootcert=<CA 파일>`이 있어야 기동합니다. 서버 인증서를 검증하지 않는 `require`는 허용하지 않습니다.

DB 비밀번호는 코드, 매니페스트, compose 파일에 평문으로 두지 않습니다.

- Kubernetes: URL 전체를 Secret에 두고 `secretKeyRef`로 주입합니다. `optional: true`는 쓰지 않습니다.
- Docker, VM: 환경 변수는 `docker inspect`와 프로세스 환경에 보입니다. URL에서 비밀번호를 빼고 libpq 비밀번호 파일을 씁니다. URL에 `passfile=/run/secrets/obs-pgpass`를 붙이거나 `PGPASSFILE`을 지정합니다. 파일은 `호스트:포트:DB:사용자:비밀번호` 한 줄이고, Linux에서는 그룹과 다른 사용자 권한이 없어야(`0600`) libpq가 읽습니다.

페이지 cursor를 쓰는 경로는 `OBS_CURSOR_SECRET`(32자 이상, 모든 replica 공통)이 필요합니다. 없으면 `503 CURSOR_NOT_CONFIGURED`입니다.

## 테스트

```bash
pytest
```

PostgreSQL 통합 테스트는 `OBS_TEST_DATABASE_URL`에 테스트 DB 소유자 URL을 주면 실행됩니다. 테스트마다 `test_<uuid>` schema를 만들고 지우며 기존 테이블은 건드리지 않습니다. URL이 없으면 DB 테스트만 skip합니다. `CI=true`에서는 URL이 없으면 실패합니다.

## 배포 시 확인

- `OBS_AUTH_MODE=oidc`(기본값)를 사용합니다. Swagger를 열 때만 `OBS_API_DOCS=true`로 켜고, Swagger용 public client에 PKCE와 정확한 redirect URI(`/docs/oauth2-redirect`)를 등록합니다.
- `OBS_READY_REQUIRED_SOURCES`에 배포 역할에 필요한 원천을 지정합니다. 기본값은 `postgresql,tsdb,kubernetes,loki,pyroscope`입니다.
- gateway에서 prefix를 제거하면 `python -m app --root-path /obs`처럼 외부 prefix를 전달합니다.
- 요청 본문은 `OBS_MAX_BODY_BYTES`(기본 64KiB)를 넘으면 인증과 본문 파싱 전에 `413 PAYLOAD_TOO_LARGE`로 거부합니다. gateway에도 같은 값 이하로 상한을 둡니다.
- rate limit, CORS, 네트워크 접근 제어는 gateway 쪽에서 설정합니다.
- 감사 로그는 stdout에 JSON 한 줄씩(`"type":"audit"`, logger `obs.audit`) 나옵니다. 로그 수집기로 중앙에 모으고, 감사 로그가 끊기면 경보를 냅니다.
  - `api.access`: `/api/v1` 요청마다 시각, correlation id, 원 IP, method, 경로, query, issuer와 sub, 상태 코드, 결과(`success`, `denied`, `failure`), 거부 코드(`code`, 토큰 오류면 `reason`)
  - `auth.login`: dev 로그인 성공, 실패, 제한(`throttled`)과 입력한 사용자 이름
  - `profile_session.create`, `profile_session.stop`: 요청자, 세션 ID, namespace UID, 대상
  - `profile_session.labels`: Pod 라벨 적용과 제거, 대상 Pod, 실패 시 남은 Pod
  - 비밀번호, 토큰, 요청 헤더는 기록하지 않습니다.
- 원 IP는 앱이 직접 받은 연결의 주소입니다. gateway 뒤에서는 `python -m app --forwarded-allow-ips <gateway IP>`로 신뢰할 프록시를 지정해야 `X-Forwarded-For`의 주소가 기록됩니다.

## 구조

```text
app/
├─ main.py            FastAPI 앱과 HTTP, PostgreSQL, Kubernetes, 품질 cache 수명 관리
├─ settings.py        환경변수 설정
├─ components.py      경로별 구성 단위(monitoring, profiling, analysis, common)
├─ audit.py           감사 로그(JSON 한 줄, stdout)
├─ middleware/        correlation id, 요청 감사 로그, 본문 크기 상한
├─ deps/              인증, tenant 인가, 시간과 페이지 파라미터, 서명 cursor
├─ adapters/          TSDB, Loki, Kubernetes list/watch, 카탈로그 로더, topology snapshot
├─ data/              DCGM 메트릭 카탈로그
├─ repositories/      PostgreSQL 연결, UID 원장, workload 투영, 상태와 이벤트, 프로파일링 세션
├─ services/          GPU, 인프라, 관측 질의, lifecycle, 품질 cache, 할당 동기화, 프로파일링, AI 런타임
├─ routers/           API 경로
└─ schemas/           응답 envelope, 오류 본문, 요청 모델
alembic/              스키마 revision
tests/                계약, 단위, mock, 격리 PostgreSQL 통합 테스트
```

## 상태

통합 검증 전 단계(`pre-integration`)입니다. OpenAPI의 `x-implementation-status=implemented`는 구현 여부를 뜻하며 실제 원천 연동 검증을 뜻하지 않습니다. 테스트는 합성 응답과 HTTP mock을 사용합니다.

## 라이선스

Apache License 2.0. [LICENSE](./LICENSE)를 참고하세요.

# gpu-orchestration-backend

GPU 클러스터 관측·프로파일링 데이터를 수집·정규화·제공하는 백엔드(`obs-api`)입니다. Kubernetes 기반 GPU 클러스터의 GPU 자원, 워크로드 상태, 프로파일링 세션, 진단 결과를 REST API(`/api/v1`)로 조회합니다.

- 프레임워크: FastAPI (Python 3.12+)
- 원천: Prometheus 호환 TSDB, Loki, Pyroscope, PostgreSQL 메타데이터 DB
- 원칙: 읽기 전용 Provider(스케줄링·제어 명령 없음), 결측은 `0`이 아니라 `availability`·`missing_reason`으로 표기

## 실행

```bash
python -m venv .venv && . .venv/Scripts/activate   # Windows. Linux/macOS: . .venv/bin/activate
pip install -e ".[dev]"
uvicorn app.main:app --reload
```

- Swagger: `http://localhost:8000/docs` — 우측 상단 **Authorize**에서 username/password 입력 → `/api/v1/auth/token`으로 토큰을 받아 이후 요청에 자동 첨부
- liveness/readiness: `GET /healthz`, `GET /readyz` (인증 없음)
- 계약 enum: `GET /api/v1/catalog/reason-codes`, `GET /api/v1/auth/scopes`

설정은 환경변수로만 주입합니다([.env.example](./.env.example)). 클러스터 주소·계정은 코드에 두지 않습니다.

## 인증

| 모드(`OBS_AUTH_MODE`) | 토큰 발급 | 검증 |
|---|---|---|
| `dev`(기본) | `POST /api/v1/auth/token`이 HS256 토큰 발급. 계정은 `OBS_DEV_USERS`(기본 `admin/admin`=obs.admin, `viewer/viewer`=obs.read, `scheduler/scheduler`) | `OBS_JWT_SECRET` |
| `oidc` | 외부 Keycloak. `/auth/token`은 password grant를 Keycloak으로 프록시(Swagger 로그인 유지) | Keycloak JWKS(RS256), `iss`·`aud`·`exp` 검사 |

- 인증은 FastAPI 의존성 계층(`OAuth2PasswordBearer`)에서 처리하고, 미들웨어는 `X-GPUORC-Correlation-Id` 발급·전파만 담당합니다.
- `/api/v1/*`는 `obs.read` 필수. 쓰기·bulk 경로는 추가 scope: `obs.profile.write`(세션 등록·종료), `obs.profile.upload`(결과 업로드), `obs.scheduler.resolve`(`profiles:resolve`·ledger), `obs.events.pull`(`/events`). `obs.admin`은 전체 포함.
- Keycloak 클레임 매핑: `scope` + `realm_access.roles`/`resource_access.*.roles` 중 `obs.*` 역할을 scope로 사용.
- 오류: `401 UNAUTHENTICATED`/`INVALID_TOKEN`/`INVALID_CREDENTIALS`, `403 INSUFFICIENT_SCOPE`. 본문은 `{code, message, details, correlation_id}`.

## 테스트

```bash
pytest
```

## 구조

```text
app/
├─ main.py            FastAPI 앱, 미들웨어, 라우터 등록(/api/v1, obs.read 기본 의존성)
├─ settings.py        환경변수 설정
├─ middleware/        correlation id
├─ deps/              auth(JWT 검증·scope), params(시간·페이지 공통 파라미터)
├─ routers/           auth, ops, clusters, topologies, nodes, gpus, workloads, runs, profile_sessions,
│                     diagnosis, correlation, ai_platforms, platform_products, scheduler, events, catalog
└─ schemas/           envelope·오류 본문, auth, profile_sessions, scheduler 요청 모델
tests/                smoke·auth·routing 테스트
```

응답은 `{schema_version, data, quality, meta, links}` envelope을 공유합니다. 아직 원천이 연결되지 않은 경로는 `501 NOT_IMPLEMENTED`를 반환하며, 라우팅 구조와 데이터 계약 상세는 내부 설계 문서를 따릅니다.

## 라이선스

Apache License 2.0 — [LICENSE](./LICENSE)

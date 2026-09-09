# gpu-orchestration-backend

GPU 클러스터 관측·프로파일링 데이터를 수집·정규화·제공하는 백엔드(`obs-api`)입니다. Kubernetes 기반 GPU 클러스터의 GPU 자원, 워크로드 상태, 프로파일링 세션, 진단 결과를 REST API(`/api/v1`)로 조회합니다.

- 프레임워크: FastAPI (Python 3.12+)
- 원천: Prometheus 호환 TSDB, Loki, Pyroscope, PostgreSQL 메타데이터 DB
- 원칙: 읽기 전용 Provider(스케줄링·제어 명령 없음), 결측은 `0`이 아니라 `availability`·`missing_reason`으로 표기

## 실행

```bash
python -m venv .venv && . .venv/Scripts/activate   # Windows. Linux/macOS: . .venv/bin/activate
pip install -e ".[dev]"
python -m app --reload --env-file .env
```

- Swagger: `http://localhost:9001/docs` — 우측 상단 **Authorize**에서 username/password 입력 → `/api/v1/auth/token`으로 토큰을 받아 이후 요청에 자동 첨부
- liveness/readiness: `GET /healthz`, `GET /readyz` (인증 없음)
- 계약 enum: `GET /api/v1/catalog/reason-codes`, `GET /api/v1/auth/scopes`

설정은 환경변수로만 주입합니다([.env.example](./.env.example)). 예제 파일을 `.env`로 복사하고 값을 채웁니다. 셸에서 환경변수를 직접 주입할 때는 `--env-file .env`를 생략합니다. 클러스터 주소·계정은 코드에 두지 않습니다.

기본 포트는 `9001`입니다. `python -m app --port 9002` 또는 셸의 `UVICORN_PORT`로 변경할 수 있습니다. Uvicorn을 직접 실행할 때는 `uvicorn app.main:app --port 9001 --reload --env-file .env`를 사용합니다. `UVICORN_PORT`는 `.env`의 앱 설정이 아닌 셸 환경변수입니다.

## 인증

| 모드(`OBS_AUTH_MODE`) | 토큰 발급 | 검증 |
|---|---|---|
| `dev`(기본) | `POST /api/v1/auth/token`이 HS256 토큰 발급. 계정은 `OBS_DEV_USERS`(기본 `admin/admin`=obs.admin, `viewer/viewer`=obs.read, `scheduler/scheduler`) | `OBS_JWT_SECRET` |
| `oidc` | 외부 Keycloak. `/auth/token`은 password grant를 Keycloak으로 프록시(Swagger 로그인 유지) | Keycloak JWKS(RS256), `iss`·`aud`·`sub`·`exp` 필수 검사 |

- 인증은 FastAPI 의존성 계층(`OAuth2PasswordBearer`)에서 처리하고, 미들웨어는 `X-GPUORC-Correlation-Id` 발급·전파만 담당합니다.
- 일반 조회는 `obs.read`, 전용 경로는 `obs.profile.write`(세션 등록·종료), `obs.profile.upload`(결과 업로드), `obs.scheduler.resolve`(`profiles:resolve`·ledger), `obs.events.pull`(`/events`)를 각각 검사합니다. 전용 scope에 `obs.read`를 추가 요구하지 않습니다. `obs.admin`은 전체를 포함합니다.
- Keycloak 클레임 매핑: `scope` + `realm_access.roles` + 설정한 `OBS_OIDC_CLIENT_ID`의 `resource_access` 역할. 다른 client 역할은 무시합니다.
- 오류: `401 UNAUTHENTICATED`/`INVALID_TOKEN`/`INVALID_CREDENTIALS`, `403 INSUFFICIENT_SCOPE`. 본문은 `{code, message, details, correlation_id}`.

## 테스트

```bash
pytest
```

## GPU BFF v0

동작 경로는 `/catalog/{metrics,capability-profiles,reason-codes}`, `/gpus`, `/gpus/{uuid}`, `/gpus/{uuid}/metrics`, `/gpus/anomalies`, `/nodes/{name}/gpus`, `/clusters/{id}/gpu-summary`입니다. catalog에는 ETag·조건부 GET을 적용합니다.

`/clusters`, `/clusters/{id}`, `/clusters/{id}/nodes`도 제공하며 관리자 권한이 필요합니다. 표시 이름은 `OBS_CLUSTER_NAME`, 식별자는 `OBS_CLUSTER_UID`입니다. 클러스터 Node 목록은 `gpu_only=true`가 기본이고 `page/limit`을 지원합니다. Kubernetes version은 API server metric으로 확인하며, KSM의 `system_uuid`를 Node UID로 대체하지 않습니다.

`/nodes`는 전체 Node 목록과 `cluster_id/capability_profile/gpu_vendor` 필터·pagination, `/nodes/{name}`은 OS·kernel·runtime·조건·자원·GPU 요약을 제공합니다. Node watch가 연결되면 Kubernetes UID와 자원 값을 우선하며, KSM fallback의 UID는 `null`이고 `identity_status=DERIVED`입니다.

`/topologies/{cluster_id}`는 현재 inventory와 `OBS_TOPOLOGY_SNAPSHOT_PATH`의 실측 JSON을 조합합니다. 형식은 `gpuorc.topology.v1`이며 `cluster_uid/version/captured_at/gpus/edges`를 포함합니다([검증 모델](./app/adapters/topology.py)). API 요청은 GPU 명령을 실행하지 않습니다. 기본 갱신 기대는 1일(`OBS_TOPOLOGY_MAX_AGE_SECONDS`)이며 경과 시 `stale`, 미설정은 빈 hardware edges와 `partial`입니다. `version` 일치 조회와 ETag `304`를 지원합니다. 미측정 NVLink·NIC·bandwidth는 결측으로 표시합니다. `.env`의 snapshot 경로를 바꾸면 서버를 재시작합니다.

- `OBS_CLUSTER_UID`, `OBS_PROMETHEUS_URL`을 설정합니다. 단일 원천의 alias는 `OBS_CLUSTER_ALIASES`, 다중 클러스터 TSDB의 필수 matcher는 `OBS_PROMETHEUS_CLUSTER_ID`입니다.
- GPU 경로는 PG 소유 관계 구현 전까지 `obs.admin`만 허용합니다. `obs.read`만 있으면 원천 호출 전에 `403 TENANT_BINDING_MISSING`입니다. catalog는 `obs.read`로 조회합니다.
- `OBS_KUBE_API_URL`을 설정하면 Node list/watch 캐시를 사용합니다. capability는 `OBS_NODE_CAPABILITY_PROFILES` JSON(`node_name`→profile), `OBS_KUBE_CAPABILITY_LABEL`의 Node label 순으로 적용합니다. instance 라벨만 있고 정책 설정이 없으면 `unmeasured`이며 `PROF_*` 부재만으로 DCP OFF를 추정하지 않습니다. 토큰·CA 파일은 환경변수로 주입합니다.
- passthrough는 `OBS_PASSTHROUGH_RESOURCES`에 원본 resource 이름을 지정해야 표시됩니다. UUID는 `null`, 수량은 `resource_count`입니다. summary는 물리 GPU·MIG instance·resource 수를 분리합니다. 할당 정보·사용 가능한 GPU 수는 `absent/not_instrumented`입니다.
- 시계열은 UTC `start/end`, 최대 7일입니다. DCGM M1 `step` 하한은 30초이며 작은 요청은 clamp합니다. `points`는 Prometheus 평가 시각, `source_timestamps`는 Prometheus 저장 표본 시각(일반적으로 scrape 시각)입니다. DCGM 내부 collect epoch를 뜻하지 않습니다. gauge 집계는 동일 저장 표본을 중복 계산하지 않습니다. counter의 `rate`는 Prometheus의 reset-aware rate를 사용합니다.
- GPU anomaly는 현재 alert snapshot이며 과거 resolved alert를 복원하지 않습니다. 상세의 Event·할당, `/gpus/{uuid}/instances`·`allocations`와 나머지 미구현 경로는 후속 범위입니다. `/readyz`는 아직 설정 확인 골격입니다.

기본 cache TTL은 30초, 원천 장애 시 보존 상한은 120초입니다. 일부 실패는 `200 partial`, 보존된 응답은 `200 stale`, 조회 가능한 원천과 cache가 모두 없으면 `503`입니다. 테스트는 합성 응답과 HTTP mock을 사용하며 실제 클러스터·Keycloak 연동 검증은 별도입니다.

## 구조

```text
app/
├─ main.py            FastAPI 앱, HTTP client·Node watch 수명 관리, 라우터 등록
├─ settings.py        환경변수 설정
├─ middleware/        correlation id
├─ deps/              auth(JWT 검증·scope), params(시간·페이지 공통 파라미터)
├─ adapters/          TSDB·Loki·Node list/watch·catalog 파일 로더
├─ data/              nvidia-dcgm.v1.json (23종 mapping)
├─ services/          GPU inventory·조회·시계열 정규화·품질
├─ routers/           auth, ops, clusters, topologies, nodes, gpus, workloads, runs, profile_sessions,
│                     diagnosis, correlation, ai_platforms, platform_products, scheduler, events, catalog
└─ schemas/           envelope·오류 본문, auth, profile_sessions, scheduler 요청 모델
tests/                smoke·auth·routing·adapter·catalog·GPU 테스트
```

응답은 `{schema_version, data, quality, meta, links}` envelope을 공유합니다. 아직 원천이 연결되지 않은 경로는 `501 NOT_IMPLEMENTED`를 반환하며, 라우팅 구조와 데이터 계약 상세는 내부 설계 문서를 따릅니다.

## 라이선스

Apache License 2.0 — [LICENSE](./LICENSE)

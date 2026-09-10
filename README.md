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

- Swagger: `http://localhost:9001/docs` — **Authorize**에서 dev는 로컬 로그인, OIDC는 Keycloak 로그인
- liveness/readiness: `GET /healthz`, `GET /readyz` (인증 없음)
- 계약 enum: `GET /api/v1/catalog/reason-codes`, `GET /api/v1/auth/scopes`

설정은 환경변수로만 주입합니다([.env.example](./.env.example)). 예제 파일을 `.env`로 복사하고 값을 채웁니다. 셸에서 환경변수를 직접 주입할 때는 `--env-file .env`를 생략합니다. 클러스터 주소·계정은 코드에 두지 않습니다.

기본 포트는 `9001`입니다. `python -m app --port 9002` 또는 셸의 `UVICORN_PORT`로 변경할 수 있습니다. Uvicorn을 직접 실행할 때는 `uvicorn app.main:app --port 9001 --reload --env-file .env`를 사용합니다. `UVICORN_PORT`는 `.env`의 앱 설정이 아닌 셸 환경변수입니다.

## 인증

| 모드(`OBS_AUTH_MODE`) | 토큰 발급 | 검증 |
|---|---|---|
| `dev`(기본) | `POST /api/v1/auth/token`이 HS256 토큰 발급. 계정은 `OBS_DEV_USERS`(기본 `admin/admin`=obs.admin, `viewer/viewer`=obs.read, `scheduler/scheduler`) | `OBS_JWT_SECRET` |
| `oidc` | Keycloak 직접 발급. 사용자/Swagger는 Authorization Code + PKCE, 기관 서비스는 client credentials. 로컬 `/auth/token` 없음 | Keycloak JWKS(RS256), `iss`·`aud`·`sub`·`exp` 필수 검사 |

- 인증은 FastAPI 의존성 계층에서 처리하고, 미들웨어는 `X-GPUORC-Correlation-Id` 발급·전파만 담당합니다. API는 Keycloak 사용자 비밀번호나 기관 client secret을 중계하지 않습니다.
- 일반 조회는 `obs.read`, 전용 경로는 `obs.profile.write`(세션 등록·종료), `obs.profile.upload`(결과 업로드), `obs.scheduler.resolve`(`profiles:resolve`·ledger), `obs.events.pull`(`/events`)를 각각 검사합니다. 전용 scope에 `obs.read`를 추가 요구하지 않습니다. `obs.admin`은 전체를 포함합니다.
- Keycloak 클레임 매핑: `scope` + `realm_access.roles` + 설정한 `OBS_OIDC_CLIENT_ID`의 `resource_access` 역할. 다른 client 역할은 무시합니다.
- 오류: `401 UNAUTHENTICATED`/`INVALID_TOKEN`/`INVALID_CREDENTIALS`, `403 INSUFFICIENT_SCOPE`. 본문은 `application/problem+json`의 `type/title/status/detail/instance`와 확장 필드 `code/message/details/correlation_id`입니다. `message=detail`, 기계 분기는 `code`를 사용합니다. `instance`는 서버가 발급한 `urn:uuid:`이며 요청 URL을 담지 않습니다.

OIDC Swagger용 public client(`OBS_OIDC_SWAGGER_CLIENT_ID`)에는 PKCE와 `/docs/oauth2-redirect`의 정확한 redirect URI·web origin을 등록합니다. 기관별 confidential client는 Keycloak에서 별도 등록하고 필요한 scope와 `OBS_OIDC_AUDIENCE`를 발급받도록 설정합니다. client secret은 기관 측에만 둡니다. realm·tenant 관계·rate limit의 실제 운영 검증은 별도입니다.

## 테스트

PostgreSQL 16 스키마는 Alembic으로 관리합니다. migration 계정의 `OBS_DATABASE_URL`을 셸에 주입한 뒤 `python -m alembic upgrade head`를 실행합니다. 앱의 `.env`에는 DML 권한만 가진 계정 URL(`postgresql+psycopg://...`)을 둡니다. API 기동은 migration을 실행하지 않습니다. 다른 환경으로 이전할 때는 같은 revision을 적용하거나 `pg_dump -Fc`·`pg_restore`로 데이터와 스키마를 복원하고 계정 권한을 별도로 설정합니다.

DB 통합 검사는 `OBS_TEST_DATABASE_URL`에 테스트 PostgreSQL 소유자 URL을 주면 실행됩니다. 검사마다 `test_<uuid>` schema를 생성·제거하며 기존 테이블을 비우지 않습니다. URL이 없으면 DB 검사만 skip됩니다.

```bash
pytest
```

## GPU BFF v0

동작 경로는 `/catalog/{metrics,capability-profiles,reason-codes}`, `/gpus`, `/gpus/{uuid}`, `/gpus/{uuid}/metrics`, `/gpus/anomalies`, `/clusters/{id}/nodes/{name}/gpus`, `/clusters/{id}/gpu-summary`입니다. catalog에는 ETag·조건부 GET을 적용합니다. `/gpus?include=metrics`는 최신 metric 요약을 한 목록에 포함해 카드별 상세 호출을 줄입니다.

`/clusters`, `/clusters/{id}`, `/clusters/{id}/nodes`도 제공하며 관리자 권한이 필요합니다. 표시 이름은 `OBS_CLUSTER_NAME`, 식별자는 `OBS_CLUSTER_UID`입니다. Node 목록은 전체가 기본이며 GPU Node만 필요하면 `gpu_only=true`를 지정합니다. offset 목록은 `page/limit`과 `meta.page/limit/total`을 제공합니다. Kubernetes version은 API server metric으로 확인하며, KSM의 `system_uuid`를 Node UID로 대체하지 않습니다.

`/nodes`는 전체 Node 목록과 `cluster_id/capability_profile/gpu_vendor` 필터·pagination, `/clusters/{id}/nodes/{name}`은 OS·kernel·runtime·조건·자원·GPU 요약을 제공합니다. Kubernetes client가 연결되면 UID와 자원 값을 우선하며, KSM fallback의 UID는 `null`이고 `identity_status=DERIVED`입니다.

`/clusters/{cluster_id}/topology`는 현재 inventory와 `OBS_TOPOLOGY_SNAPSHOT_PATH`의 실측 JSON을 조합합니다. 입력 형식은 `gpuorc.topology.v1`이며 `cluster_uid/version/captured_at/gpus/edges`를 포함합니다([검증 모델](./app/adapters/topology.py)). API 응답은 `nodes/edges/coverage`입니다. 기본 측정 갱신 기대는 1일(`OBS_TOPOLOGY_MAX_AGE_SECONDS`)이며 경과 시 `stale`, 미설정은 빈 hardware edges와 `partial`입니다. `version` 일치 조회와 ETag `304`를 지원하고 HTTP cache는 inventory·측정 자료의 잔여 유효시간까지만 허용합니다. 미측정 NVLink·NIC·bandwidth는 결측입니다. `.env`의 snapshot 경로를 바꾸면 서버를 재시작합니다.

- `OBS_CLUSTER_UID`, `OBS_PROMETHEUS_URL`을 설정합니다. 단일 원천의 alias는 `OBS_CLUSTER_ALIASES`, 다중 클러스터 TSDB의 필수 matcher는 `OBS_PROMETHEUS_CLUSTER_ID`입니다.
- GPU 경로는 PG 소유 관계 구현 전까지 `obs.admin`만 허용합니다. `obs.read`만 있으면 원천 호출 전에 `403 TENANT_BINDING_MISSING`입니다. catalog는 `obs.read`로 조회합니다.
- `OBS_KUBE_API_URL`과 토큰·CA 파일 또는 명시적 `OBS_KUBE_CONFIG`를 설정하면 `kubernetes-asyncio` client로 Namespace·Node·Pod·Job·controller·허용 CRD·Event를 list/watch합니다. 기본 kubeconfig는 자동으로 읽지 않습니다. capability는 `OBS_NODE_CAPABILITY_PROFILES` JSON(`node_name`→profile), `OBS_KUBE_CAPABILITY_LABEL`의 Node label 순으로 적용합니다. instance 라벨만 있고 정책 설정이 없으면 `unmeasured`이며 `PROF_*` 부재만으로 DCP OFF를 추정하지 않습니다.

PostgreSQL을 연결한 수집기는 cluster별 advisory lock을 보유한 하나만 동작합니다. `resource_objects`에는 UID·owner reference·허용된 상태/자원만 저장하고 env·command·args·임의 annotation·Pod template은 제외합니다. Event는 regarding/related UID를 보존하고 UID·resourceVersion·count로 중복을 제거합니다. 완료된 전체 LIST와 checkpoint를 한 transaction에 저장하며 실패한 부분 목록은 공개하지 않습니다. 재시작·410은 전체 LIST로 삭제를 reconcile하고 관측 공백을 기록합니다. Namespace를 먼저 수집하고 kube-system UID가 설정한 cluster UID와 다르면 저장을 거부합니다. 실제 과거 GPU 소유권은 Pod 이름 라벨만으로 생성하지 않습니다.
- passthrough는 `OBS_PASSTHROUGH_RESOURCES`에 원본 resource 이름을 지정해야 표시됩니다. UUID는 `null`, 수량은 `resource_count`입니다. summary는 물리 GPU·MIG instance·resource 수를 분리합니다. 할당 정보·사용 가능한 GPU 수는 `absent/not_instrumented`입니다.
- 시계열 선택은 반복 query `standard_name`입니다. timezone이 있는 RFC 3339 `start/end`를 UTC로 정규화하며 최대 7일입니다. DCGM M1 `step` 하한은 30초이며 작은 요청은 clamp합니다. `points`는 Prometheus 평가 시각, `source_timestamps`는 저장 표본 시각이며 둘 다 Unix seconds입니다. DCGM 내부 collect epoch를 뜻하지 않습니다. gauge 집계는 동일 저장 표본을 중복 계산하지 않습니다. counter의 `rate`는 Prometheus의 reset-aware rate를 사용합니다.
- GPU anomaly는 현재 alert snapshot이며 과거 resolved alert를 복원하지 않습니다. 상세의 Event·할당, `/gpus/{uuid}/instances`·`allocations`와 나머지 미구현 경로는 후속 범위입니다. `/readyz`는 아직 설정 확인 골격입니다.

기본 cache TTL은 30초, 원천 장애 시 보존 상한은 120초입니다. 일부 실패는 `200 partial`, 보존된 응답은 `200 stale`, 조회 가능한 원천과 cache가 모두 없으면 `503`입니다. 테스트는 합성 응답과 HTTP mock을 사용하며 실제 클러스터·Keycloak 연동 검증은 별도입니다.

최대 7일 범위 안에서도 series·point 예산을 넘으면 `429 SERIES_LIMIT_EXCEEDED`입니다. `standard_name`을 줄이거나 `step`을 늘려 재요청합니다. 목록의 `include=metrics`는 최신 요약이며 다수 GPU의 전체 시계열을 무제한으로 묶지 않습니다.

## 외부 연동 계약

현재는 `pre-integration` 계약입니다. OpenAPI의 `x-implementation-status=implemented`는 구현 상태이고 실제 원천·기관 연동 검증을 뜻하지 않습니다. `[planned]` 경로는 유효 요청도 `501`입니다. 구현 응답의 data 모델·nullable 필드·오류 모델은 `/openapi.json`에 포함됩니다. 미지원 query·단일값 중복은 `400`, body 오타·형식 오류는 `422`입니다. `step/aggregation`은 시계열 경로에서만 받습니다.

목록 query는 반복 인코딩(`style=form, explode=true`)입니다. `standard_name`, `signals`, `dimensions`, `group_by`, `include`, ID 필터는 최대 64개이며 CSV 문자열을 분할하지 않습니다. 이름·ID는 항목당 최대 256자이고 빈 값·공백·쉼표를 허용하지 않습니다. `include`는 GPU의 `metrics`, multicloud의 `allocations`만 받습니다. `filters` 문법은 `/observations` 구현 전에 확정합니다. 프록시의 `_`, `ts`, `utm_*` 같은 미지원 query도 400입니다. 추적 정보는 계약 헤더를 사용합니다.

`/gpus?gpu_uuid=GPU-a&gpu_uuid=GPU-b`는 지정한 물리 GPU 집합을 한 번에 조회합니다. 같은 필터 안에서는 OR, 다른 필터와 AND이며 중복 ID는 결과를 중복시키지 않습니다. 필터 후 pagination·`meta.total`을 적용하고 모르는 ID는 결과에서 빠집니다. `/workloads?workload_id=w1&workload_id=w2`는 같은 의미의 계획 계약이며 아직 501입니다. `as_of` query 6곳과 scheduler body는 timezone 있는 RFC 3339를 UTC로 정규화합니다. epoch 숫자·timezone 생략은 받지 않습니다.

GPU의 `gpu_index`, `memory_total_bytes`는 nonnegative `int64` 또는 `null`입니다. 잘못된 원천 수치를 반올림·절삭하지 않고 품질 사유를 붙입니다. MIG 상세는 검증된 부모 `gpu_uuid`와 요청 `mig_uuid`, `gpu_instance_id`를 함께 내보냅니다. 부모·instance 연결이 손상되거나 모호하면 503이며 확인되지 않은 UUID는 404입니다.

필드 생략과 `null`은 개별 계약으로 해석합니다. `metrics` 생략은 선택하지 않은 확장이고, `next_cursor=null`은 후속 페이지 없음입니다. 실제 측정값·식별자 결측은 `field_quality`, `availability/missing_reason`, `identity_status`로 확인합니다.

```text
GET /api/v1/clusters
GET /api/v1/gpus?cluster_id=<cluster_uid>&include=metrics&limit=50
GET /api/v1/gpus/<gpu_uuid>/metrics?standard_name=gpu_power_watts&standard_name=gpu_utilization_ratio
GET /api/v1/clusters/<cluster_uid>/nodes/<node_name>
GET /api/v1/clusters/<cluster_uid>/topology
```

세션 종료는 기록을 남기는 `POST /profile-sessions/{id}:stop`, 이벤트 재개는 `cursor`, inference 모델명은 `/inference/models/saturation?model_name=org%2Fmodel`로 정리했습니다. 이 세 기능은 아직 골격입니다. 기존 `/nodes/{name}`, `/topologies/{id}`, `metric`, `since`, 세션 `DELETE` 호환 경로는 제공하지 않습니다.

OBS는 별도 Service/host의 응용 API입니다. Kubernetes API server의 `/api`·`/apis`와 같은 host 경로에 겹쳐 배치하지 않습니다. gateway가 `/obs`를 제거한다면 `python -m app --root-path /obs`로 외부 prefix를 전달합니다. Kubernetes `watch/resourceVersion/continue`는 OBS query가 아닙니다. 배포 전 gateway rate limit·CORS·readiness, tenant 관계와 기관별 최소 권한을 검증해야 합니다.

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

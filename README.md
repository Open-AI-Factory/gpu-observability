# gpu-orchestration-backend

GPU 클러스터 관측·프로파일링 데이터를 수집·정규화·제공하는 백엔드(`obs-api`)입니다. Kubernetes 기반 GPU 클러스터의 GPU 자원, 워크로드 상태, 프로파일링 세션, 진단 결과를 REST API(`/api/v1`)로 조회합니다.

- 프레임워크: FastAPI (Python 3.12+)
- 원천: Prometheus 호환 TSDB, Loki, Pyroscope, PostgreSQL 메타데이터 DB
- 원칙: 읽기 전용 Provider(스케줄링·제어 명령 없음), 결측은 `0`이 아니라 `availability`·`missing_reason`으로 표기

## 실행

```bash
pip install -e ".[dev]"
uvicorn app.main:app --reload
```

- OpenAPI: `http://localhost:8000/docs`
- liveness/readiness: `GET /healthz`, `GET /readyz`
- 계약 enum: `GET /api/v1/catalog/reason-codes`

설정은 환경변수로만 주입합니다(`OBS_PROMETHEUS_URL`, `OBS_LOKI_URL`, `OBS_PYROSCOPE_URL`, `OBS_DATABASE_URL`). 클러스터 주소·계정은 코드에 두지 않습니다.

## 테스트

```bash
pytest
```

## 구조

```text
app/
├─ main.py        FastAPI 앱, 라우터 등록
├─ settings.py    환경변수 설정
├─ routers/       경로 그룹 (ops, catalog, …)
└─ schemas/       응답 envelope·계약 모델
tests/            smoke 테스트
```

응답은 `{schema_version, data, quality, meta, links}` envelope을 공유합니다. 라우팅 구조와 데이터 계약 상세는 내부 설계 문서를 따르며, 공개 문서는 추후 `docs/`에 추가합니다.

## 라이선스

Apache License 2.0 — [LICENSE](./LICENSE)

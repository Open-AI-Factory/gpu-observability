from fastapi.testclient import TestClient

from app import settings
from app.main import app
from tests.test_smoke import bearer, login

client = TestClient(app)


def test_catalog_mapping_units_and_filters():
    headers = bearer(login("viewer", "viewer"))
    rows = client.get("/api/v1/catalog/metrics", headers=headers).json()["data"]
    # DCGM 38 (base 23 + always-on collection 14 + XID) + node 3 + network 2 + AI runtime 8 + scheduler 4
    assert len(rows) == 55
    catalog = {row["standard_name"]: row for row in rows}
    for name, factor, unit in [("gpu_sm_clock_hertz", 1_000_000, "Hz"), ("gpu_framebuffer_used_bytes", 1_048_576, "By"), ("gpu_energy_joules_total", .001, "J"), ("gpu_utilization_ratio", .01, "1"), ("gpu_graphics_engine_active_ratio", 1, "1"),
                               ("gpu_framebuffer_total_bytes", 1_048_576, "By"), ("gpu_power_violation_seconds_total", 1e-9, "s"), ("gpu_sm_active_ratio", 1, "1")]:
        assert catalog[name]["vendor_mappings"][0]["transform"] == factor
        assert catalog[name]["unit"] == unit
    # Field IDs checked against NVIDIA dcgm_fields.h.
    ids = {row["vendor_mappings"][0]["metric_name"]: row["vendor_mappings"][0]["field_id"] for row in rows if row["vendor_mappings"][0]["source"] == "dcgm"}
    assert [ids[name] for name in ("DCGM_FI_PROF_SM_ACTIVE", "DCGM_FI_PROF_SM_OCCUPANCY", "DCGM_FI_DEV_FB_TOTAL", "DCGM_FI_DEV_CLOCKS_EVENT_REASONS",
                                   "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL", "DCGM_FI_DEV_PCIE_LINK_WIDTH")] == [1002, 1003, 250, 112, 311, 238]
    assert catalog["gpu_tensor_pipe_active_ratio"]["availability_by_capability_profile"]["mig_dcp_off"]["missing_reason"] == "disabled_by_policy"
    assert catalog["gpu_sm_active_ratio"]["availability_by_capability_profile"]["mig_dcp_off"]["missing_reason"] == "disabled_by_policy"
    assert catalog["gpu_ecc_dbe_volatile_total"]["availability_by_capability_profile"]["mig_dcp_off"]["missing_reason"] == "unmeasured"
    assert catalog["node_network_rtt_seconds"]["domain"] == "network" and catalog["node_network_rtt_seconds"]["entity_scope"] == ["node_pair"]
    assert client.get("/api/v1/catalog/metrics?vendor=amd", headers=headers).json()["data"] == []
    assert client.get("/api/v1/catalog/metrics?standard_name=unknown", headers=headers).status_code == 400
    assert len(client.get("/api/v1/catalog/metrics?standard_name=gpu_power_watts&mapping_version=nvidia-dcgm.v1", headers=headers).json()["data"]) == 1


def test_catalog_conditional_cache_still_requires_auth():
    headers = bearer(login("viewer", "viewer"))
    for path in ("metrics", "reason-codes", "capability-profiles"):
        r = client.get("/api/v1/catalog/" + path, headers=headers)
        assert r.status_code == 200 and r.headers["Cache-Control"] == "private, max-age=300"
        match = {"If-None-Match": '"other", ' + r.headers["ETag"]}
        cached = client.get("/api/v1/catalog/" + path, headers={**headers, **match})
        assert cached.status_code == 304 and cached.content == b""
        assert client.get("/api/v1/catalog/" + path, headers=match).status_code == 401


def test_invalid_catalog_fails_closed(monkeypatch, tmp_path):
    path = tmp_path / "catalog.json"
    path.write_text('{"schema_version":"gpuorc.metric-catalog.v1","metrics":[]}', encoding="utf-8")
    monkeypatch.setattr(settings, "METRIC_CATALOG_PATH", str(path))
    r = client.get("/api/v1/catalog/metrics", headers=bearer(login("viewer", "viewer")))
    assert r.status_code == 503 and str(path) not in r.text

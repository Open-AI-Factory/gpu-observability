"""DCGM normalization with explicit scope, sample age and missing-value semantics."""

import math
from collections import defaultdict
from statistics import mean

from app.adapters.catalog import Metric
from app.schemas.errors import ApiError


def finite_value(raw: str, metric: Metric) -> float | None:
    try:
        value = float(raw)
    except (ValueError, TypeError):
        return None
    mapping = metric.vendor_mappings[0]
    # DCGM field storage types: power and PROF fields use FP64; other catalog fields use INT64.
    blank = 140737488355328.0 if mapping.field_id == 155 or mapping.field_id >= 1000 else float(0x7FFFFFFFFFFFFFF0)
    if not math.isfinite(value) or value >= blank:
        return None
    return value * mapping.transform


def label_key(labels: dict) -> tuple:
    return tuple(sorted((k, v) for k, v in labels.items() if k != "__name__"))


def samples(row: dict) -> list:
    return row.get("values", [row["value"]] if "value" in row else [])


def instance_id(labels: dict) -> str | None:
    return labels.get("GPU_I_ID") or labels.get("gpu_instance_id") or labels.get("GPU_I_UUID")


def normalize(
    rows: list[dict], timestamps: list[dict], catalog: list[Metric], gpu_uuid: str,
    capability: str, *, entity_scope: str | None = None, instance: str | None = None,
    include_native: bool = True, source_available: bool = True,
) -> list[dict]:
    source_times = {}
    for row in timestamps:
        for evaluated, value in samples(row):
            try:
                stamp = float(value)
                if math.isfinite(stamp) and stamp <= evaluated:
                    source_times[(label_key(row["metric"]), evaluated)] = stamp
            except (ValueError, TypeError):
                continue
    by_metric = defaultdict(list)
    for row in rows:
        labels = row["metric"]
        if labels.get("UUID", labels.get("gpu_uuid")) != gpu_uuid:
            continue
        by_metric[labels.get("metric_name", labels.get("__name__"))].append(row)
    output = []
    for metric in catalog:
        mapping = metric.vendor_mappings[0]
        groups = defaultdict(list)
        for row in by_metric[mapping.metric_name]:
            child = instance_id(row["metric"])
            scope = "gpu_instance" if child and "gpu_instance" in metric.entity_scope else "physical_gpu"
            if entity_scope and entity_scope != scope:
                continue
            if instance is not None and scope == "gpu_instance" and child != instance:
                continue
            groups[(scope, child if scope == "gpu_instance" else None)].append(row)
        if not groups:
            groups[(entity_scope or "physical_gpu", instance)] = []
        for (scope, child), matching in groups.items():
            interval = metric.source_collect_interval["M1"]
            expected = metric.availability_by_capability_profile.get(capability)
            missing = "collector_unavailable" if not source_available else (expected.missing_reason if expected and expected.missing_reason else "not_exposed")
            reasons = set()
            points = defaultdict(list)
            for row in matching:
                for evaluated, raw in samples(row):
                    value = finite_value(raw, metric)
                    stamp = source_times.get((label_key(row["metric"]), evaluated))
                    points[evaluated].append((value, stamp))
            normalized, source_stamps = [], []
            for evaluated, values in sorted(points.items()):
                unique = set(values)
                value, stamp = values[0]
                if len(unique) > 1:
                    value = stamp = None
                    reasons.add("DUPLICATE_SAMPLE_CONFLICT")
                elif value is None:
                    reasons.add("INVALID_SAMPLE")
                if stamp is None:
                    reasons.add("SOURCE_TIMESTAMP_MISSING")
                elif evaluated - stamp > interval * 2:
                    reasons.add("STALE_SAMPLE")
                normalized.append([evaluated, value])
                source_stamps.append([evaluated, stamp])
            valid = [value for _, value in normalized if value is not None]
            if not normalized:
                reasons.add("NO_SAMPLES")
            if not valid and normalized:
                missing = "insufficient_samples"
            availability = "absent" if not valid else ("degraded" if reasons else "available")
            labels = {"gpu_uuid": gpu_uuid}
            if child:
                labels["gpu_instance_id"] = child
            row = {
                "standard_name": metric.standard_name, "unit": metric.unit,
                "metric_type": metric.metric_type, "entity_scope": scope, "labels": labels,
                "points": normalized, "source_timestamps": source_stamps,
                "timestamp_semantics": "evaluation_time", "source_timestamp_semantics": "prometheus_sample_time",
                "value": normalized[-1][1] if normalized else None,
                "availability": availability, "missing_reason": missing if availability == "absent" else None,
                "value_origin": "measured", "semantic_equivalence": "exact",
                "source": mapping.source, "source_collect_interval": interval,
                "mapping_version": mapping.mapping_version, "capability_profile": capability,
                "sample_count": len({stamp for (_, value), (_, stamp) in zip(normalized, source_stamps) if value is not None and stamp is not None}),
                "freshness_seconds": max(0, normalized[-1][0] - source_stamps[-1][1]) if normalized and source_stamps[-1][1] is not None else None,
                "reason_codes": sorted(reasons),
            }
            if include_native:
                row["metric_name"] = mapping.metric_name
            output.append(row)
    return output


def aggregate(series: list[dict], aggregation: str) -> None:
    if aggregation in {"raw", "rate"}:
        return
    for row in series:
        if row["metric_type"] == "counter" and aggregation != "last":
            raise ApiError(400, "INVALID_PARAMETER", "counter supports raw, last or rate")
        # Count each source sample once even when a range query repeats it across evaluation steps.
        values = {}
        for (_, value), (_, source_time) in zip(row["points"], row["source_timestamps"]):
            if value is not None and source_time is not None:
                values[source_time] = value
        ordered = [value for _, value in sorted(values.items())]
        result = None
        if ordered:
            if aggregation == "last":
                result = ordered[-1]
            elif aggregation in {"mean", "min", "max", "sum"}:
                result = {"mean": mean, "min": min, "max": max, "sum": sum}[aggregation](ordered)
            else:
                sorted_values = sorted(ordered)
                rank = (len(ordered) - 1) * int(aggregation[1:]) / 100
                lo = math.floor(rank)
                hi = math.ceil(rank)
                result = sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (rank - lo)
        row.update(value=result, aggregation=aggregation, value_origin="derived")
        if result is None:
            row.update(availability="absent", missing_reason="insufficient_samples")

"""Atomic Kubernetes snapshots and checkpoints; only allowlisted objects reach this layer."""

import json
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.repositories.database import Database
from app.schemas.errors import ApiError


def timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return result.astimezone(timezone.utc) if result.utcoffset() is not None else None
    except ValueError:
        return None


class ResourceStore:
    def __init__(self, database: Database, cluster_uid: str, cluster_name: str = ""):
        self.database, self.cluster_uid = database, cluster_uid
        self.cluster_name = cluster_name or cluster_uid
        self.leader = None
        self.generation = None
        self.require_leader = False

    def acquire(self) -> bool:
        self.require_leader = True
        if self.leader is not None:
            if self.leader.invalidated:
                raise ApiError(503, 'COLLECTOR_FENCED', 'collector leadership was lost')
            self.leader.execute(text("SELECT 1"))
            self.leader.commit()
            return True
        connection = self.database.engine.connect()
        try:
            held = connection.scalar(text("SELECT pg_try_advisory_lock(hashtextextended(:key, 0))"), {"key": "obs-collector/" + self.cluster_uid})
            connection.commit()
            if held:
                self._cluster(connection)
                self.generation = connection.scalar(text('''INSERT INTO source_checkpoints(cluster_uid,source,generation)
                    VALUES (:cluster,'_collector',1) ON CONFLICT(cluster_uid,source)
                    DO UPDATE SET generation=source_checkpoints.generation+1 RETURNING generation'''), {'cluster':self.cluster_uid})
                connection.execute(text('UPDATE clusters SET name=:name WHERE cluster_uid=:cluster AND name IS DISTINCT FROM :name'),
                    {'cluster':self.cluster_uid, 'name':self.cluster_name})
                connection.commit()
                self.leader = connection
                return True
        except Exception:
            connection.invalidate()
            raise
        finally:
            if self.leader is not connection:
                connection.close()
        return False

    def release(self):
        if self.leader is not None:
            try:
                self.leader.execute(text("SELECT pg_advisory_unlock(hashtextextended(:key, 0))"), {"key": "obs-collector/" + self.cluster_uid})
                self.leader.commit()
            finally:
                # Never return a potentially locked session to the shared pool.
                self.leader.invalidate()
                self.leader.close()
                self.leader = None
                self.generation = None

    def _fence(self, connection):
        if self.require_leader:
            generation = connection.scalar(text("SELECT generation FROM source_checkpoints WHERE cluster_uid=:cluster AND source='_collector' FOR SHARE"),
                {'cluster':self.cluster_uid})
            if self.generation is None or generation != self.generation:
                raise ApiError(503, 'COLLECTOR_FENCED', 'collector leadership was lost')

    def _cluster(self, connection):
        connection.execute(text("""INSERT INTO clusters(cluster_uid,name) VALUES (:cluster,:name)
            ON CONFLICT(cluster_uid) DO NOTHING"""),
            {"cluster": self.cluster_uid, "name": self.cluster_name})

    def checkpoint(self, source: str, available: bool, reason: str | None = None):
        with self.database.transaction() as connection:
            self._fence(connection)
            self._cluster(connection)
            connection.execute(text("""INSERT INTO source_checkpoints(cluster_uid,source,available,reason_code,observed_at,gap_since)
                VALUES (:cluster,:source,:available,:reason,now(),CASE WHEN :available THEN NULL ELSE now() END)
                ON CONFLICT(cluster_uid,source) DO UPDATE SET available=excluded.available,
                    reason_code=excluded.reason_code,observed_at=excluded.observed_at,
                    gap_since=CASE WHEN excluded.available THEN source_checkpoints.gap_since
                                   ELSE coalesce(source_checkpoints.gap_since,now()) END"""),
                {"cluster": self.cluster_uid, "source": source, "available": available, "reason": reason})

    def _namespace(self, connection, obj):
        meta = obj["metadata"]
        if obj["kind"] == "Namespace":
            return meta["uid"]
        if not meta.get("namespace"):
            return None
        row = connection.execute(text("""SELECT uid,source_timestamp FROM resource_objects
            WHERE cluster_uid=:cluster AND resource='namespaces' AND name=:name AND deleted_at IS NULL"""),
            {"cluster": self.cluster_uid, "name": meta["namespace"]}).mappings().first()
        created = timestamp(meta.get("creationTimestamp"))
        if row and (not row["source_timestamp"] or created and created >= row["source_timestamp"]):
            return row["uid"]
        return None

    def _event(self, connection, obj, namespace_uid, observed):
        if not namespace_uid:
            return
        regarding = obj.get("regarding", {})
        if not regarding.get("uid"):
            return
        meta, series = obj["metadata"], obj.get("series") or {}
        count = max(1, series.get("count") or obj.get("deprecatedCount") or 1)
        source_time = timestamp(series.get("lastObservedTime") or obj.get("eventTime") or obj.get("deprecatedLastTimestamp")) or observed
        event_id = str(uuid5(NAMESPACE_URL, f"{self.cluster_uid}/event/{meta['uid']}/{meta['resourceVersion']}/{count}"))
        connection.execute(text("""INSERT INTO workload_events(event_id,cluster_uid,namespace_uid,source_uid,involved_uid,
            related_uid,involved_kind,reason,event_type,message,count,resource_version,source_timestamp,observed_at,first_timestamp,last_timestamp)
            VALUES (:id,:cluster,:namespace,:uid,:involved,:related,:kind,:reason,:type,:message,:count,:version,:stamp,:observed,:first,:last)
            ON CONFLICT(event_id) DO NOTHING"""),
            {"id": event_id, "cluster": self.cluster_uid, "namespace": namespace_uid, "uid": meta["uid"],
             "involved": regarding["uid"], "related": obj.get("related", {}).get("uid"), "kind": regarding.get("kind"),
             "reason": obj.get("reason", "Unknown"), "type": obj.get("type", "Normal"), "message": obj.get("note", ""),
             "count": count, "version": meta["resourceVersion"], "stamp": source_time, "observed": observed,
             "first": timestamp(obj.get("deprecatedFirstTimestamp") or obj.get("eventTime")), "last": source_time})

    def save(self, source: str, objects: list[dict], version: str, *, relist: bool = False, deleted: bool = False):
        observed = datetime.now(timezone.utc)
        with self.database.transaction() as connection:
            self._fence(connection)
            self._cluster(connection)
            connection.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": self.cluster_uid + "/" + source})
            if relist:
                # Complete LIST only. Failed/partial pagination never reaches this transaction.
                connection.execute(text("""UPDATE resource_objects SET deleted_at=:observed
                    WHERE cluster_uid=:cluster AND resource=:source AND deleted_at IS NULL AND uid != ALL(CAST(:uids AS text[]))"""),
                    {"cluster": self.cluster_uid, "source": source, "observed": observed, "uids": [o["metadata"]["uid"] for o in objects]})
            for obj in objects:
                meta = obj["metadata"]
                namespace_uid = self._namespace(connection, obj)
                values = {"cluster": self.cluster_uid, "source": source, "uid": meta["uid"], "name": meta["name"],
                          "namespace": meta.get("namespace"), "namespace_uid": namespace_uid,
                          "api": obj["apiVersion"], "kind": obj["kind"], "version": meta["resourceVersion"],
                          "data": json.dumps({**obj, **({'_watch_deleted_at': observed.isoformat()} if deleted else {})}, allow_nan=False), "stamp": timestamp(meta.get("creationTimestamp")),
                          "observed": observed, "deleted": observed if deleted else None}
                # A new UID under a reused name retires the old object before inserting the new one.
                if not deleted:
                    connection.execute(text("""UPDATE resource_objects SET deleted_at=:observed
                        WHERE cluster_uid=:cluster AND resource=:source AND name=:name
                        AND coalesce(namespace,'')=coalesce(:namespace,'') AND uid<>:uid AND deleted_at IS NULL"""), values)
                connection.execute(text("""INSERT INTO resource_objects(cluster_uid,resource,uid,name,namespace,namespace_uid,
                    api_version,kind,resource_version,data,source_timestamp,observed_at,deleted_at)
                    VALUES (:cluster,:source,:uid,:name,:namespace,:namespace_uid,:api,:kind,:version,CAST(:data AS jsonb),:stamp,:observed,:deleted)
                    ON CONFLICT(cluster_uid,resource,uid) DO UPDATE SET resource_version=excluded.resource_version,data=excluded.data,
                    namespace_uid=coalesce(excluded.namespace_uid,resource_objects.namespace_uid),observed_at=excluded.observed_at,deleted_at=excluded.deleted_at"""), values)
                if obj["kind"] == "Event" and not deleted:
                    self._event(connection, obj, namespace_uid, observed)
                if obj['kind'] == 'Namespace' and not deleted:
                    healed = connection.execute(text('''UPDATE resource_objects SET namespace_uid=:uid
                        WHERE cluster_uid=:cluster AND namespace=:name AND namespace_uid IS NULL
                        AND source_timestamp>=:stamp RETURNING kind,data,observed_at,deleted_at'''), values).mappings().all()
                    for row in healed:
                        if row['kind'] == 'Event' and not row['deleted_at']:
                            self._event(connection, row['data'], meta['uid'], row['observed_at'])
            connection.execute(text("""INSERT INTO source_checkpoints(cluster_uid,source,resource_version,observed_at,last_success_at,last_relist_at,available,synced,generation)
                VALUES (:cluster,:source,:version,:observed,:observed,CASE WHEN :relist THEN :observed ELSE NULL END,true,true,CAST(:relist AS integer))
                ON CONFLICT(cluster_uid,source) DO UPDATE SET resource_version=excluded.resource_version,observed_at=excluded.observed_at,
                    last_success_at=excluded.last_success_at,available=true,synced=true,reason_code=NULL,
                    last_relist_at=CASE WHEN :relist THEN :observed ELSE source_checkpoints.last_relist_at END,
                    generation=source_checkpoints.generation+CAST(:relist AS integer)"""),
                {"cluster": self.cluster_uid, "source": source, "version": version, "observed": observed, "relist": relist})
            if source not in {'nodes', 'services', 'customresourcedefinitions'} and (objects or relist):
                namespaces = connection.execute(text('''SELECT DISTINCT namespace_uid FROM resource_objects
                    WHERE cluster_uid=:cluster AND resource=:source AND namespace_uid IS NOT NULL
                      AND (:relist OR coalesce(namespace,name)=ANY(:names))'''),
                    {'cluster': self.cluster_uid, 'source': source, 'relist': relist,
                     'names': sorted({o['metadata'].get('namespace') or o['metadata']['name'] for o in objects})}).scalars().all()
                for namespace in namespaces:
                    self._project(connection, namespace, observed)

    def _project(self, connection, namespace, observed):
        from app.repositories.workloads import project_workloads
        params = {'cluster':self.cluster_uid, 'namespace':namespace, 'now':observed,
                  'id':str(uuid5(NAMESPACE_URL, f'{self.cluster_uid}/{namespace}/projection'))}
        recent = connection.scalar(text("SELECT 1 FROM metadata_consistency_findings WHERE finding_id=:id AND closed_at IS NULL AND observed_at>:now-interval '30 seconds'"), params)
        if recent:
            return
        try:
            with connection.begin_nested():
                project_workloads(connection, self.cluster_uid, [namespace], observed)
        except (ValueError, SQLAlchemyError) as exc:
            connection.execute(text('''INSERT INTO metadata_consistency_findings
                (finding_id,cluster_uid,namespace_uid,code,observed_at,details)
                VALUES (:id,:cluster,:namespace,'PROJECTION_FAILED',:now,CAST(:details AS jsonb))
                ON CONFLICT(finding_id) DO UPDATE SET observed_at=excluded.observed_at,closed_at=NULL,details=excluded.details'''),
                {**params, 'details':json.dumps({'component':'projection','error_type':type(exc).__name__, 'history_gap':True})})
        else:
            connection.execute(text('UPDATE metadata_consistency_findings SET closed_at=:now WHERE finding_id=:id AND closed_at IS NULL'),params)

    def retry_projections(self):
        with self.database.transaction() as connection:
            self._fence(connection)
            namespace = connection.scalar(text("""SELECT namespace_uid FROM metadata_consistency_findings
                WHERE cluster_uid=:cluster AND code='PROJECTION_FAILED' AND closed_at IS NULL
                  AND observed_at<=now()-interval '30 seconds' ORDER BY observed_at,finding_id LIMIT 1"""), {'cluster':self.cluster_uid})
            if namespace:
                self._project(connection, namespace, datetime.now(timezone.utc))

    def read(self, source: str):
        with self.database.transaction() as connection:
            checkpoint = connection.execute(text("SELECT * FROM source_checkpoints WHERE cluster_uid=:cluster AND source=:source"),
                {"cluster": self.cluster_uid, "source": source}).mappings().first()
            objects = connection.execute(text("""SELECT data FROM resource_objects WHERE cluster_uid=:cluster AND resource=:source AND deleted_at IS NULL"""),
                {"cluster": self.cluster_uid, "source": source}).scalars().all()
        return objects, dict(checkpoint) if checkpoint else None

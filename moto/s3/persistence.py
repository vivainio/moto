import json
import os
import shutil
from typing import TYPE_CHECKING, Any, Optional

from moto.settings import S3_PERSIST_DIR

if TYPE_CHECKING:
    from .models import FakeBucket, FakeDeleteMarker, FakeKey


def _atomic_write(path: str, data: bytes) -> None:
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.rename(tmp, path)


def _atomic_write_text(path: str, text: str) -> None:
    _atomic_write(path, text.encode("utf-8"))


class S3PersistenceManager:
    def __init__(self, account_id: str, partition: str) -> None:
        self._account_id = account_id
        self._partition = partition
        self._base_dir = os.path.join(S3_PERSIST_DIR, account_id, partition)

    # ── helpers ──

    def _bucket_dir(self, bucket_name: str) -> str:
        return os.path.join(self._base_dir, bucket_name)

    def _object_dir(self, bucket_name: str, key_name: str) -> str:
        return os.path.join(self._bucket_dir(bucket_name), "objects", key_name)

    # ── bucket metadata ──

    def save_bucket_metadata(self, bucket: "FakeBucket") -> None:
        d = self._bucket_dir(bucket.name)
        os.makedirs(d, exist_ok=True)
        meta = _serialize_bucket_metadata(bucket)
        _atomic_write_text(os.path.join(d, ".bucket_metadata.json"), json.dumps(meta))

    # ── object write ──

    def save_object(self, bucket_name: str, key: "FakeKey") -> None:
        obj_dir = self._object_dir(bucket_name, key.name)
        os.makedirs(obj_dir, exist_ok=True)
        vid = key.version_id or "null"

        # write data
        _atomic_write(os.path.join(obj_dir, f"{vid}.data"), key.value)

        # write metadata
        meta = _serialize_key_metadata(key)
        _atomic_write_text(os.path.join(obj_dir, f"{vid}.meta.json"), json.dumps(meta))

    def save_version_list(
        self,
        bucket_name: str,
        key_name: str,
        versions: list[Any],
    ) -> None:
        obj_dir = self._object_dir(bucket_name, key_name)
        os.makedirs(obj_dir, exist_ok=True)
        entries = []
        for v in versions:
            from .models import FakeDeleteMarker

            if isinstance(v, FakeDeleteMarker):
                entries.append(
                    {
                        "version_id": v.version_id,
                        "type": "delete_marker",
                        "last_modified": v.last_modified.isoformat(),
                    }
                )
            else:
                entries.append(
                    {
                        "version_id": v.version_id or "null",
                        "type": "object",
                    }
                )
        doc = {"key_name": key_name, "versions": entries}
        _atomic_write_text(
            os.path.join(obj_dir, "current_versions.json"), json.dumps(doc)
        )

    # ── delete helpers ──

    def delete_bucket_dir(self, bucket_name: str) -> None:
        d = self._bucket_dir(bucket_name)
        if os.path.isdir(d):
            shutil.rmtree(d)

    def delete_object_version(
        self, bucket_name: str, key_name: str, version_id: str
    ) -> None:
        obj_dir = self._object_dir(bucket_name, key_name)
        for suffix in (".data", ".meta.json"):
            path = os.path.join(obj_dir, f"{version_id}{suffix}")
            if os.path.exists(path):
                os.remove(path)
        # update version list
        vl_path = os.path.join(obj_dir, "current_versions.json")
        if os.path.exists(vl_path):
            with open(vl_path) as f:
                doc = json.load(f)
            doc["versions"] = [
                e for e in doc["versions"] if e["version_id"] != version_id
            ]
            if doc["versions"]:
                _atomic_write_text(vl_path, json.dumps(doc))
            else:
                # no versions left – remove entire key dir
                shutil.rmtree(obj_dir, ignore_errors=True)

    def delete_key_dir(self, bucket_name: str, key_name: str) -> None:
        obj_dir = self._object_dir(bucket_name, key_name)
        if os.path.isdir(obj_dir):
            shutil.rmtree(obj_dir)

    # ── clear all ──

    def clear_all(self) -> None:
        if os.path.isdir(self._base_dir):
            shutil.rmtree(self._base_dir)

    # ── loading ──

    def load_all_buckets_and_objects(self) -> list["FakeBucket"]:
        from .models import FakeBucket

        if not os.path.isdir(self._base_dir):
            return []

        buckets: list[FakeBucket] = []
        for name in os.listdir(self._base_dir):
            bucket_dir = os.path.join(self._base_dir, name)
            if not os.path.isdir(bucket_dir):
                continue
            meta_path = os.path.join(bucket_dir, ".bucket_metadata.json")
            if not os.path.exists(meta_path):
                continue
            with open(meta_path) as f:
                meta = json.load(f)

            bucket = FakeBucket(
                name=name,
                account_id=self._account_id,
                region_name=meta.get("region_name", "us-east-1"),
            )
            _deserialize_bucket_metadata(bucket, meta)
            self._load_objects_into_bucket(bucket, bucket_dir)
            buckets.append(bucket)
        return buckets

    def _load_objects_into_bucket(
        self, bucket: "FakeBucket", bucket_dir: str
    ) -> None:
        from .models import FakeDeleteMarker, FakeKey

        objects_dir = os.path.join(bucket_dir, "objects")
        if not os.path.isdir(objects_dir):
            return

        for dirpath, _dirnames, filenames in os.walk(objects_dir):
            if "current_versions.json" not in filenames:
                continue
            obj_dir = dirpath

            vl_path = os.path.join(obj_dir, "current_versions.json")
            with open(vl_path) as f:
                doc = json.load(f)

            key_name = doc["key_name"]
            version_entries = doc.get("versions", [])

            restored_versions: list[Any] = []
            for entry in version_entries:
                vid = entry["version_id"]
                if entry["type"] == "delete_marker":
                    # create a minimal delete marker
                    marker = _restore_delete_marker(
                        key_name, vid, entry.get("last_modified")
                    )
                    restored_versions.append(marker)
                else:
                    data_path = os.path.join(obj_dir, f"{vid}.data")
                    meta_path = os.path.join(obj_dir, f"{vid}.meta.json")
                    if not os.path.exists(data_path):
                        continue

                    with open(data_path, "rb") as df:
                        value = df.read()

                    key_meta: dict[str, Any] = {}
                    if os.path.exists(meta_path):
                        with open(meta_path) as mf:
                            key_meta = json.load(mf)

                    fake_key = FakeKey(
                        name=key_name,
                        value=value,
                        account_id=self._account_id,
                        region_name=bucket.region_name,
                        storage=key_meta.get("storage_class", "STANDARD"),
                        etag=key_meta.get("etag"),
                        is_versioned=vid != "null",
                        version_id=vid if vid != "null" else None,
                        bucket_name=bucket.name,
                        encryption=key_meta.get("encryption"),
                        kms_key_id=key_meta.get("kms_key_id"),
                        bucket_key_enabled=key_meta.get("bucket_key_enabled"),
                        lock_mode=key_meta.get("lock_mode"),
                        lock_legal_status=key_meta.get("lock_legal_status"),
                        lock_until=key_meta.get("lock_until"),
                        checksum_value=key_meta.get("checksum_value"),
                    )
                    # restore user metadata
                    if key_meta.get("user_metadata"):
                        for k, v in key_meta["user_metadata"].items():
                            fake_key.metadata[k] = v  # type: ignore[index]
                    # override last_modified if stored
                    if key_meta.get("last_modified"):
                        import datetime

                        fake_key.last_modified = datetime.datetime.fromisoformat(
                            key_meta["last_modified"]
                        )
                    # override content-type if stored
                    if key_meta.get("content_type"):
                        fake_key.metadata["Content-Type"] = key_meta["content_type"]  # type: ignore[index]

                    restored_versions.append(fake_key)

            if restored_versions:
                # Use setlist to set all versions at once via the internal dict API
                dict.__setitem__(bucket.keys, key_name, restored_versions)


# ── serialization helpers ──


def _serialize_bucket_metadata(bucket: "FakeBucket") -> dict[str, Any]:
    meta: dict[str, Any] = {
        "region_name": bucket.region_name,
        "creation_date": bucket.creation_date.isoformat(),
        "versioning_status": bucket.versioning_status,
        "object_lock_enabled": bucket.object_lock_enabled,
        "default_lock_mode": bucket.default_lock_mode,
        "default_lock_days": bucket.default_lock_days,
        "default_lock_years": bucket.default_lock_years,
        "accelerate_configuration": bucket.accelerate_configuration,
        "payer": bucket.payer,
    }

    # policy is bytes or None
    if bucket.policy is not None:
        meta["policy"] = bucket.policy.decode("utf-8") if isinstance(bucket.policy, bytes) else bucket.policy
    else:
        meta["policy"] = None

    # encryption
    meta["encryption"] = bucket.encryption

    # acl
    meta["acl"] = _serialize_acl(bucket.acl)

    # cors
    meta["cors"] = _serialize_cors(bucket.cors)

    # lifecycle rules
    meta["lifecycle_rules"] = _serialize_lifecycle_rules(bucket.rules)

    # logging
    meta["logging"] = bucket.logging

    # notification config
    meta["notification_configuration"] = _serialize_notification_config(
        bucket.notification_configuration
    )

    # public access block
    if bucket.public_access_block:
        meta["public_access_block"] = {
            "block_public_acls": bucket.public_access_block.block_public_acls,
            "ignore_public_acls": bucket.public_access_block.ignore_public_acls,
            "block_public_policy": bucket.public_access_block.block_public_policy,
            "restrict_public_buckets": bucket.public_access_block.restrict_public_buckets,
        }
    else:
        meta["public_access_block"] = None

    # ownership
    meta["ownership_rule"] = bucket.ownership_rule

    # website configuration
    if bucket.website_configuration is not None:
        meta["website_configuration"] = (
            bucket.website_configuration.decode("utf-8")
            if isinstance(bucket.website_configuration, bytes)
            else bucket.website_configuration
        )
    else:
        meta["website_configuration"] = None

    return meta


def _deserialize_bucket_metadata(bucket: "FakeBucket", meta: dict[str, Any]) -> None:
    import datetime

    from .models import FakeAcl, FakeGrant, FakeGrantee, PublicAccessBlock

    bucket.versioning_status = meta.get("versioning_status")
    bucket.object_lock_enabled = meta.get("object_lock_enabled", False)
    bucket.default_lock_mode = meta.get("default_lock_mode", "")
    bucket.default_lock_days = meta.get("default_lock_days", 0)
    bucket.default_lock_years = meta.get("default_lock_years", 0)
    bucket.accelerate_configuration = meta.get("accelerate_configuration")
    bucket.payer = meta.get("payer", "BucketOwner")

    # creation_date
    cd = meta.get("creation_date")
    if cd:
        bucket.creation_date = datetime.datetime.fromisoformat(cd)

    # policy
    p = meta.get("policy")
    if p is not None:
        bucket.policy = p.encode("utf-8") if isinstance(p, str) else p
    else:
        bucket.policy = None

    # encryption
    bucket.encryption = meta.get("encryption")

    # acl
    acl_data = meta.get("acl")
    if acl_data:
        bucket.acl = _deserialize_acl(acl_data)

    # cors – stored as list of dicts, but FakeBucket.cors is list of CorsRule
    # We store the raw dicts and use set_cors to reconstruct
    cors_data = meta.get("cors")
    if cors_data:
        bucket.set_cors(cors_data)

    # lifecycle
    rules_data = meta.get("lifecycle_rules")
    if rules_data:
        bucket.set_lifecycle(rules_data)

    # logging
    bucket.logging = meta.get("logging", {})

    # notification config
    nc_data = meta.get("notification_configuration")
    if nc_data:
        bucket.set_notification_configuration(nc_data)

    # public access block
    pab = meta.get("public_access_block")
    if pab:
        bucket.public_access_block = PublicAccessBlock(
            block_public_acls=pab.get("block_public_acls"),
            ignore_public_acls=pab.get("ignore_public_acls"),
            block_public_policy=pab.get("block_public_policy"),
            restrict_public_buckets=pab.get("restrict_public_buckets"),
        )

    # ownership
    bucket.ownership_rule = meta.get("ownership_rule")

    # website configuration
    wc = meta.get("website_configuration")
    if wc is not None:
        bucket.website_configuration = wc.encode("utf-8") if isinstance(wc, str) else wc


def _serialize_key_metadata(key: "FakeKey") -> dict[str, Any]:
    meta: dict[str, Any] = {
        "storage_class": key.storage_class,
        "etag": key._etag,
        "version_id": key.version_id,
        "last_modified": key.last_modified.isoformat(),
        "content_type": key.metadata.get("Content-Type", "binary/octet-stream"),  # type: ignore[union-attr]
        "encryption": key.encryption,
        "kms_key_id": key.kms_key_id,
        "bucket_key_enabled": key.bucket_key_enabled,
        "lock_mode": key.lock_mode,
        "lock_legal_status": key.lock_legal_status,
        "lock_until": key.lock_until,
        "checksum_value": key.checksum_value,
    }

    # user metadata (skip Content-Type since it's stored separately)
    user_meta = {}
    for k, v in key.metadata.items():  # type: ignore[union-attr]
        if k != "Content-Type":
            user_meta[k] = v
    if user_meta:
        meta["user_metadata"] = user_meta

    return meta


def _serialize_acl(acl: Optional[Any]) -> Optional[dict[str, Any]]:
    if acl is None:
        return None
    grants = []
    for grant in acl.grants:
        grantees = []
        for g in grant.grantees:
            grantees.append({"id": g.id, "uri": g.uri, "display_name": g.display_name})
        grants.append({"grantees": grantees, "permissions": grant.permissions})
    return {"grants": grants}


def _deserialize_acl(data: dict[str, Any]) -> Any:
    from .models import FakeAcl, FakeGrant, FakeGrantee

    grants = []
    for g in data.get("grants", []):
        grantees = [
            FakeGrantee(
                grantee_id=ge.get("id", ""),
                uri=ge.get("uri", ""),
                display_name=ge.get("display_name", ""),
            )
            for ge in g.get("grantees", [])
        ]
        grants.append(FakeGrant(grantees, g.get("permissions", [])))
    return FakeAcl(grants)


def _serialize_cors(cors_rules: list[Any]) -> list[dict[str, Any]]:
    result = []
    for rule in cors_rules:
        result.append(
            {
                "AllowedMethod": rule.allowed_methods,
                "AllowedOrigin": rule.allowed_origins,
                "AllowedHeader": rule.allowed_headers,
                "ExposeHeader": rule.exposed_headers,
                "MaxAgeSeconds": rule.max_age_seconds,
            }
        )
    return result


def _serialize_lifecycle_rules(rules: list[Any]) -> list[dict[str, Any]]:
    result = []
    for rule in rules:
        d: dict[str, Any] = {"ID": rule.id, "Status": rule.status}
        if rule.prefix is not None:
            d["Prefix"] = rule.prefix
        if rule.filter:
            d["Filter"] = rule.filter
        if rule.expiration:
            d["Expiration"] = rule.expiration
        if rule.noncurrent_version_expiration:
            d["NoncurrentVersionExpiration"] = rule.noncurrent_version_expiration
        if rule.transitions:
            d["Transition"] = rule.transitions
        if rule.noncurrent_version_transitions:
            d["NoncurrentVersionTransition"] = rule.noncurrent_version_transitions
        if rule.abort_incomplete_multipart_upload:
            d["AbortIncompleteMultipartUpload"] = rule.abort_incomplete_multipart_upload
        result.append(d)
    return result


def _serialize_notification_config(nc: Optional[Any]) -> Optional[dict[str, Any]]:
    if nc is None:
        return None
    result: dict[str, Any] = {}
    if nc.topic:
        result["TopicConfiguration"] = nc.topic
    if nc.queue:
        result["QueueConfiguration"] = nc.queue
    if nc.cloud_function:
        result["CloudFunctionConfiguration"] = nc.cloud_function
    if nc.event_bridge:
        result["EventBridgeConfiguration"] = nc.event_bridge
    return result


def _restore_delete_marker(
    key_name: str, version_id: str, last_modified_iso: Optional[str]
) -> "FakeDeleteMarker":
    import datetime

    from .models import FakeDeleteMarker, FakeKey

    # Create a minimal FakeKey just to hold the name (FakeDeleteMarker needs a key)
    # We use a stub approach: create a bare object and set attributes directly
    marker = object.__new__(FakeDeleteMarker)
    marker.name = key_name
    marker._version_id = version_id
    if last_modified_iso:
        marker.last_modified = datetime.datetime.fromisoformat(last_modified_iso)
    else:
        from moto.core.utils import utcnow

        marker.last_modified = utcnow()
    # FakeDeleteMarker.key is used in delete_object to chain markers
    # Set it to the marker itself as a sentinel
    marker.key = marker
    return marker

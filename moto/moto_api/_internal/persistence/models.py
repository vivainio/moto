import os
import pickle
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from moto import settings


class PersistenceManager:
    def __init__(self) -> None:
        self._persist_path = settings.MOTO_PERSIST_PATH
        self._interval = settings.MOTO_PERSIST_INTERVAL
        self._services_filter: Optional[set[str]] = None
        if settings.MOTO_PERSIST_SERVICES:
            self._services_filter = {
                s.strip() for s in settings.MOTO_PERSIST_SERVICES.split(",") if s.strip()
            }
        self._last_save: Optional[str] = None
        self._timer: Optional[threading.Timer] = None

    @property
    def enabled(self) -> bool:
        return bool(self._persist_path)

    def save_state(self) -> dict:
        """Snapshot all (or filtered) BackendDicts to disk."""
        if not self.enabled:
            return {"status": "error", "message": "Persistence not configured"}

        from moto.core.base_backend import BackendDict, backend_lock

        path = Path(self._persist_path)
        path.mkdir(parents=True, exist_ok=True)

        with backend_lock:
            saved = []
            errors = {}
            for backend_dict in BackendDict._instances:
                service_name = backend_dict.service_name
                if self._should_persist(service_name):
                    filepath = path / f"{service_name}.pkl"
                    try:
                        data = dict(backend_dict.items())
                        fd, tmp_path = tempfile.mkstemp(
                            dir=path, suffix=".tmp"
                        )
                        try:
                            with os.fdopen(fd, "wb") as f:
                                pickle.dump(data, f, protocol=pickle.HIGHEST_PROTOCOL)
                            os.replace(tmp_path, filepath)
                        except BaseException:
                            os.unlink(tmp_path)
                            raise
                        saved.append(service_name)
                    except Exception as e:
                        errors[service_name] = str(e)

        self._last_save = datetime.now(timezone.utc).isoformat()
        result: dict = {"status": "ok", "services": saved, "timestamp": self._last_save}
        if errors:
            result["errors"] = errors
        return result

    def load_state(self) -> dict:
        """Load pickled state from disk, replacing in-memory backends."""
        if not self.enabled:
            return {"status": "error", "message": "Persistence not configured"}

        path = Path(self._persist_path)
        if not path.exists():
            return {"status": "error", "message": "Persist path does not exist"}

        from moto.core.base_backend import BackendDict, backend_lock

        with backend_lock:
            loaded = []
            errors = {}
            for filepath in sorted(path.glob("*.pkl")):
                service_name = filepath.stem
                if not self._should_persist(service_name):
                    continue
                try:
                    with open(filepath, "rb") as f:
                        data = pickle.load(f)  # noqa: S301
                    backend_dict = self._get_or_create_backend_dict(service_name)
                    if backend_dict is not None:
                        backend_dict.clear()
                        backend_dict.update(data)
                        if backend_dict not in BackendDict._instances:
                            BackendDict._instances.append(backend_dict)
                        loaded.append(service_name)
                except Exception as e:
                    errors[service_name] = str(e)

        result: dict = {"status": "ok", "services": loaded}
        if errors:
            result["errors"] = errors
        return result

    def _get_or_create_backend_dict(self, service_name: str):  # type: ignore[return]
        """Find the BackendDict for a service. Uses the backends module registry."""
        from moto.core.base_backend import BackendDict

        for bd in BackendDict._instances:
            if bd.service_name == service_name:
                return bd
        from moto.backends import get_backend

        try:
            return get_backend(service_name)  # type: ignore[arg-type]
        except Exception:
            return None

    def _should_persist(self, service_name: str) -> bool:
        if not self._services_filter:
            return True
        return service_name in self._services_filter

    def status(self) -> dict:
        return {
            "enabled": self.enabled,
            "persist_path": self._persist_path,
            "interval": self._interval,
            "services_filter": sorted(self._services_filter) if self._services_filter else None,
            "last_save": self._last_save,
        }

    def start_autosave(self) -> None:
        """Start periodic autosave timer if interval > 0."""
        if self.enabled and self._interval > 0:
            self._schedule_save()

    def stop_autosave(self) -> None:
        if self._timer:
            self._timer.cancel()
            self._timer = None

    def _schedule_save(self) -> None:
        self._timer = threading.Timer(self._interval, self._autosave_tick)
        self._timer.daemon = True
        self._timer.start()

    def _autosave_tick(self) -> None:
        self.save_state()
        self._schedule_save()

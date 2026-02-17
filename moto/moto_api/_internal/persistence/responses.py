import json
from typing import Any

from moto.core.common_types import TYPE_RESPONSE
from moto.core.responses import BaseResponse

from ... import persistence_manager


class PersistenceResponse(BaseResponse):
    def save(
        self,
        req: Any,
        url: str,
        headers: Any,
    ) -> TYPE_RESPONSE:
        if req.method == "POST":
            result = persistence_manager.save_state()
            status = 200 if result["status"] == "ok" else 400
            return status, {}, json.dumps(result)
        return 400, {}, json.dumps({"error": "POST required"})

    def load(
        self,
        req: Any,
        url: str,
        headers: Any,
    ) -> TYPE_RESPONSE:
        if req.method == "POST":
            result = persistence_manager.load_state()
            status = 200 if result["status"] == "ok" else 400
            return status, {}, json.dumps(result)
        return 400, {}, json.dumps({"error": "POST required"})

    def status(
        self,
        req: Any,
        url: str,
        headers: Any,
    ) -> TYPE_RESPONSE:
        result = persistence_manager.status()
        return 200, {}, json.dumps(result)

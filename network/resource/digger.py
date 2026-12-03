from typing import Any, Dict, Iterable, Optional

from bioos.errors import ParameterError
from bioos.utils.common_tools import dict_str
from network.auth import BioOSBridgePassportProvider
from network.config import resolve_repository_endpoint
from network.internal.http import NetworkHttpClient, quote_path_segment
from network.resource.payload import build_params, payload_to_dataframe


WORKSPACE_PARAM_ALIASES = {
    "order_by": "orderBy",
    "search_word": "searchWord",
    "user_id": "userID",
}

WORKFLOW_PARAM_ALIASES = {
    "order_by": "orderBy",
    "search_word": "searchWord",
}

WORKFLOW_VERSION_PARAM_ALIASES = {
    "order_by": "orderBy",
}

WORKFLOW_FILE_PARAM_ALIASES = {}


def ensure_page(params: Dict[str, Any]) -> Dict[str, Any]:
    # Server rejects size without page (400); default page to 1 when only size is given.
    if params.get("size") is not None and params.get("page") is None:
        params["page"] = 1
    return params


class DiggerResource:
    """Digger workspaces in the Network repository.

    Without ``user_id`` the list reflects the public workspace catalogue;
    with ``user_id`` (or CLI ``--mine``) it reflects workspaces of that user.
    """

    def __init__(
        self,
        repository_endpoint: Optional[str] = None,
        repository_client: Optional[NetworkHttpClient] = None,
        passport_provider: Optional[BioOSBridgePassportProvider] = None,
    ):
        provider = passport_provider or BioOSBridgePassportProvider()
        self.repository_endpoint = resolve_repository_endpoint(repository_endpoint)
        self.repository_client = repository_client or NetworkHttpClient(
            endpoint=self.repository_endpoint,
            passport_provider=provider,
            sign_requests=True,
        )

    def __repr__(self) -> str:
        info = {
            "repository_endpoint": self.repository_endpoint,
        }
        return f"DiggerResource:\n{dict_str(info)}"

    def list(
        self,
        page: Optional[int] = None,
        size: Optional[int] = None,
        order_by: Optional[str] = None,
        search_word: Optional[str] = None,
        user_id: Optional[str] = None,
        ids: Optional[Iterable[str]] = None,
        raw: bool = False,
        **filters,
    ):
        params = ensure_page(
            build_params(
                WORKSPACE_PARAM_ALIASES,
                filters,
                page=page,
                size=size,
                order_by=order_by,
                search_word=search_word,
                user_id=user_id,
                ids=ids,
            )
        )
        payload = self.repository_client.get("/api/repository/workspace", params=params)
        if raw:
            return payload
        return payload_to_dataframe(payload)

    def get(self, workspace_id: str):
        if not workspace_id:
            raise ParameterError("workspace_id")
        return self.repository_client.get(
            f"/api/repository/workspace/{quote_path_segment(workspace_id)}"
        )

    def workspace(self, workspace_id: str) -> "DiggerWorkspace":
        return DiggerWorkspace(workspace_id=workspace_id, resource=self)

    def workflows(self, workspace_id: str, **kwargs):
        return self.workspace(workspace_id).workflows(**kwargs)

    def workflow(self, workspace_id: str, workflow_id: str, **kwargs):
        return self.workspace(workspace_id).workflow(workflow_id, **kwargs)

    def workflow_versions(self, workspace_id: str, workflow_id: str, **kwargs):
        return self.workspace(workspace_id).workflow_versions(workflow_id, **kwargs)

    def workflow_files(self, workspace_id: str, workflow_id: str, version_id: str, **kwargs):
        return self.workspace(workspace_id).workflow_files(workflow_id, version_id, **kwargs)


class DiggerWorkspace:
    def __init__(
        self,
        workspace_id: str,
        resource: Optional[DiggerResource] = None,
    ):
        if not workspace_id:
            raise ParameterError("workspace_id")
        self.workspace_id = workspace_id
        self.resource = resource or DiggerResource()

    def __repr__(self) -> str:
        info = {
            "workspace_id": self.workspace_id,
        }
        return f"DiggerWorkspace:\n{dict_str(info)}"

    def get(self):
        return self.resource.get(self.workspace_id)

    def workflows(
        self,
        page: Optional[int] = None,
        size: Optional[int] = None,
        order_by: Optional[str] = None,
        search_word: Optional[str] = None,
        ids: Optional[Iterable[str]] = None,
        raw: bool = False,
        **filters,
    ):
        params = ensure_page(
            build_params(
                WORKFLOW_PARAM_ALIASES,
                filters,
                page=page,
                size=size,
                order_by=order_by,
                search_word=search_word,
                ids=ids,
            )
        )
        payload = self.resource.repository_client.get(
            f"/api/repository/workspace/{quote_path_segment(self.workspace_id)}/workflow",
            params=params,
        )
        if raw:
            return payload
        return payload_to_dataframe(payload)

    def workflow(self, workflow_id: str, raw: bool = False) -> Dict[str, Any]:
        if not workflow_id:
            raise ParameterError("workflow_id")
        payload = self.resource.repository_client.get(
            f"/api/repository/workspace/{quote_path_segment(self.workspace_id)}"
            f"/workflow/{quote_path_segment(workflow_id)}"
        )
        if raw:
            return payload
        workflow = payload.get("workflow") if isinstance(payload, dict) else None
        return workflow if isinstance(workflow, dict) else payload

    def workflow_versions(
        self,
        workflow_id: str,
        page: Optional[int] = None,
        size: Optional[int] = None,
        order_by: Optional[str] = None,
        ids: Optional[Iterable[str]] = None,
        raw: bool = False,
        **filters,
    ):
        if not workflow_id:
            raise ParameterError("workflow_id")
        params = ensure_page(
            build_params(
                WORKFLOW_VERSION_PARAM_ALIASES,
                filters,
                page=page,
                size=size,
                order_by=order_by,
                ids=ids,
            )
        )
        payload = self.resource.repository_client.get(
            f"/api/repository/workspace/{quote_path_segment(self.workspace_id)}"
            f"/workflow/{quote_path_segment(workflow_id)}/version",
            params=params,
        )
        if raw:
            return payload
        return payload_to_dataframe(payload)

    def workflow_files(
        self,
        workflow_id: str,
        version_id: str,
        page: Optional[int] = None,
        size: Optional[int] = None,
        ids: Optional[Iterable[str]] = None,
        raw: bool = False,
        **filters,
    ):
        if not workflow_id:
            raise ParameterError("workflow_id")
        if not version_id:
            raise ParameterError("version_id")
        params = ensure_page(
            build_params(
                WORKFLOW_FILE_PARAM_ALIASES,
                filters,
                page=page,
                size=size,
                ids=ids,
            )
        )
        payload = self.resource.repository_client.get(
            f"/api/repository/workspace/{quote_path_segment(self.workspace_id)}"
            f"/workflow/{quote_path_segment(workflow_id)}"
            f"/version/{quote_path_segment(version_id)}/file",
            params=params,
        )
        if raw:
            return payload
        return payload_to_dataframe(payload)

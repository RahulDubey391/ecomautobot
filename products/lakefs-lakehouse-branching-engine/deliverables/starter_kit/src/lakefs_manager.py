import os
import requests
from typing import Optional, Dict, Any


class LakeFSManager:
    """REST-based orchestration client for LakeFS data branching workflows."""

    def __init__(self, endpoint_url: str, access_key: str, secret_key: str):
        self.endpoint = endpoint_url.rstrip("/")
        self.auth = (access_key, secret_key)
        self.session = requests.Session()
        self.session.auth = self.auth

    def ensure_credentials_setup(self, username: str = "admin") -> Dict[str, str]:
        """Runs LakeFS first-time user setup if not already completed."""
        setup_url = f"{self.endpoint}/api/v1/setup_lakefs"
        payload = {
            "username": username,
            "key": {
                "access_key_id": self.auth[0],
                "secret_access_key": self.auth[1]
            }
        }
        resp = requests.post(setup_url, json=payload)
        if resp.status_code in (200, 201):
            print("[Setup] LakeFS master user configured successfully.")
            return resp.json()
        elif resp.status_code == 409:
            print("[Setup] LakeFS is already initialized.")
            return {"status": "already_setup"}
        else:
            # If setup endpoint fails, assume credentials might already be valid
            return {"status": "existing_auth"}

    def create_repository(self, repo_id: str, storage_namespace: str, default_branch: str = "main") -> None:
        url = f"{self.endpoint}/api/v1/repositories"
        payload = {
            "name": repo_id,
            "storage_namespace": storage_namespace,
            "default_branch": default_branch
        }
        resp = self.session.post(url, json=payload)
        if resp.status_code == 201:
            print(f"[Repo] Repository '{repo_id}' created with root {storage_namespace}")
        elif resp.status_code == 400 and "already exists" in resp.text.lower():
            print(f"[Repo] Repository '{repo_id}' exists, reusing.")
        else:
            resp.raise_for_status()

    def create_branch(self, repo_id: str, branch_name: str, source_ref: str = "main") -> str:
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/branches"
        payload = {
            "name": branch_name,
            "source": source_ref
        }
        resp = self.session.post(url, json=payload)
        if resp.status_code == 201:
            commit_id = resp.json()
            print(f"[Branch] Created branch '{branch_name}' from '{source_ref}' (Commit: {commit_id})")
            return str(commit_id)
        elif resp.status_code == 409:
            print(f"[Branch] Branch '{branch_name}' already exists.")
            return self.get_branch_commit(repo_id, branch_name)
        else:
            resp.raise_for_status()
            return ""

    def get_branch_commit(self, repo_id: str, branch_name: str) -> str:
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/branches/{branch_name}"
        resp = self.session.get(url)
        resp.raise_for_status()
        return resp.json().get("commit_id", "")

    def upload_file(self, repo_id: str, branch_name: str, path: str, content_bytes: bytes) -> Dict[str, Any]:
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/branches/{branch_name}/objects"
        params = {"path": path}
        files = {"content": (path, content_bytes, "application/octet-stream")}
        resp = self.session.post(url, params=params, files=files)
        resp.raise_for_status()
        return resp.json()

    def download_file(self, repo_id: str, ref: str, path: str) -> bytes:
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/refs/{ref}/objects"
        params = {"path": path}
        resp = self.session.get(url, params=params)
        resp.raise_for_status()
        return resp.content

    def commit(self, repo_id: str, branch_name: str, message: str, metadata: Optional[Dict[str, str]] = None) -> str:
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/branches/{branch_name}/commits"
        payload = {
            "message": message,
            "metadata": metadata or {}
        }
        resp = self.session.post(url, json=payload)
        resp.raise_for_status()
        commit_id = resp.json()["id"]
        print(f"[Commit] Committed to '{branch_name}': {commit_id} ('{message}')")
        return commit_id

    def merge(self, repo_id: str, source_branch: str, destination_branch: str = "main") -> str:
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/refs/{source_branch}/merge/{destination_branch}"
        resp = self.session.post(url, json={})
        resp.raise_for_status()
        reference = resp.json().get("reference", "")
        print(f"[Merge] Merged '{source_branch}' into '{destination_branch}' -> Reference: {reference}")
        return reference

    def revert(self, repo_id: str, branch_name: str, commit_ref: str) -> None:
        """Reverts the state of branch_name to an earlier commit hash."""
        url = f"{self.endpoint}/api/v1/repositories/{repo_id}/branches/{branch_name}/revert"
        payload = {"ref": commit_ref, "parent_number": 1}
        resp = self.session.post(url, json=payload)
        if resp.status_code == 204:
            print(f"[Rollback] Reverted '{branch_name}' referencing {commit_ref}")
        else:
            # If direct revert API variant requires reset:
            reset_url = f"{self.endpoint}/api/v1/repositories/{repo_id}/branches/{branch_name}"
            # Pointing branch back directly to prior commit ref
            r2 = self.session.put(reset_url, json=commit_ref)
            r2.raise_for_status()
            print(f"[Rollback] Reset branch '{branch_name}' to snapshot {commit_ref}")

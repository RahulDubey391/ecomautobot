"""Nessie Catalog REST Client for Lakehouse Git Operations."""

import os
from typing import Any, Dict, Optional
import requests
from dotenv import load_dotenv

load_dotenv()

class NessieBranchManager:
    def __init__(self, base_url: Optional[str] = None):
        self.base_url = (base_url or os.getenv("NESSIE_API_URI", "http://localhost:19120/api/v2")).rstrip("/")

    def get_reference(self, ref_name: str) -> Dict[str, Any]:
        resp = requests.get(f"{self.base_url}/trees/{ref_name}", timeout=10)
        if resp.status_code == 404:
            raise KeyError(f"Reference '{ref_name}' does not exist.")
        resp.raise_for_status()
        return resp.json()

    def create_branch(self, branch_name: str, source_ref: str = "main") -> Dict[str, Any]:
        source = self.get_reference(source_ref)
        payload = {
            "type": "BRANCH",
            "name": branch_name,
            "reference": {
                "type": source["type"],
                "name": source["name"],
                "hash": source["hash"]
            }
        }
        resp = requests.post(f"{self.base_url}/trees", json=payload, timeout=10)
        if resp.status_code == 409:
            return self.get_reference(branch_name)
        resp.raise_for_status()
        return resp.json()

    def merge_branch(self, source_branch: str, target_branch: str = "main") -> Dict[str, Any]:
        source = self.get_reference(source_branch)
        target = self.get_reference(target_branch)
        payload = {
            "fromRefName": source["name"],
            "fromHash": source["hash"]
        }
        resp = requests.post(
            f"{self.base_url}/trees/{target['name']}@{target['hash']}/history/merge",
            json=payload,
            timeout=10
        )
        resp.raise_for_status()
        return resp.json()

    def delete_branch(self, branch_name: str) -> None:
        target = self.get_reference(branch_name)
        resp = requests.delete(f"{self.base_url}/trees/{target['name']}@{target['hash']}", timeout=10)
        resp.raise_for_status()

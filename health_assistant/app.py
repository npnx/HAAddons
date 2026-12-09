import os
import requests

HA_URL = os.environ["http://supervisor/core/api"].rstrip("/")
HA_TOKEN = os.environ["SUPERVISOR_TOKEN"]

def ha_headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {HA_TOKEN}",
        "Content-Type": "application/json",
    }

def get_entity_state(entity_id: str) -> dict:
    resp = requests.get(f"{HA_URL}/api/states/{entity_id}", headers=ha_headers(), timeout=10)
    resp.raise_for_status()
    return resp.json()

def ask_health_coach(prompt: str, context: dict, agent_id: str) -> dict:
    payload = {
        "text": f"Context: {context}\n\nRequest: {prompt}",
        "agent_id": agent_id,
    }
    resp = requests.post(f"{HA_URL}/api/conversation/process", json=payload, headers=ha_headers(), timeout=30)
    resp.raise_for_status()
    return resp.json()

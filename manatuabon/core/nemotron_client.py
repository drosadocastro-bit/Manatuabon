"""NemotronClient — LM Studio OpenAI-compatible API wrapper."""

import json
import logging
import re

import requests

log = logging.getLogger("manatuabon")

class NemotronClient:
    """Calls LM Studio's OpenAI-compatible API."""

    def __init__(self, base_url="http://127.0.0.1:1234"):
        self.base_url = base_url.rstrip("/")
        self.endpoint = f"{self.base_url}/v1/chat/completions"

    def chat(self, system_prompt: str, user_prompt: str, temperature=0.4, max_tokens=2048) -> str:
        """Send a chat completion and return the assistant message text."""
        payload = {
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        try:
            resp = requests.post(self.endpoint, json=payload, timeout=120)
            resp.raise_for_status()
            data = resp.json()
            return data["choices"][0]["message"]["content"]
        except requests.exceptions.ConnectionError:
            log.error("Cannot reach Nemotron at %s — is LM Studio running?", self.base_url)
            return ""
        except Exception as e:
            log.error("Nemotron API error: %s", e)
            return ""

    def chat_json(self, system_prompt: str, user_prompt: str, **kwargs) -> dict | None:
        """Chat and parse the response as JSON."""
        raw = self.chat(system_prompt, user_prompt, **kwargs)
        if not raw:
            return None
        # Try to extract JSON from the response (Nemotron sometimes wraps in markdown)
        json_match = re.search(r"\{[\s\S]*\}", raw)
        if json_match:
            try:
                return json.loads(json_match.group())
            except json.JSONDecodeError:
                log.warning("Failed to parse Nemotron JSON response.")
                return None
        return None



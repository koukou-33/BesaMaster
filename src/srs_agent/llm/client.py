"""Bounded JSON connectivity adapter, independent of future Agent orchestration."""

import asyncio
import json

import httpx

from srs_agent.config import Settings


class ModelError(RuntimeError):
    """Sanitized failure: never include provider bodies, URLs or credentials."""


class ModelClient:
    def __init__(self, settings: Settings, transport=None):
        self.settings = settings
        self.transport = transport

    async def chat_json(self, messages: list[dict[str, str]]) -> dict:
        self.settings.require_model()
        try:
            return await asyncio.wait_for(
                self._request(messages), timeout=self.settings.llm_call_budget_seconds
            )
        except TimeoutError:
            raise ModelError("Model call budget exhausted") from None

    async def _request(self, messages):
        c = self.settings
        payload = {
            "model": c.llm_model,
            "messages": messages,
            "response_format": {"type": "json_object"},
        }
        if c.llm_plan_output_tokens:
            payload[c.llm_output_token_parameter] = c.llm_plan_output_tokens
        if c.llm_capability_profile:
            payload.update(thinking={"type": "enabled"}, reasoning_effort=c.llm_reasoning_effort)
        key = c.llm_api_key.get_secret_value()
        headers = {"Authorization": f"Bearer {key}"} if key else {}
        async with httpx.AsyncClient(
            transport=self.transport,
            timeout=c.llm_timeout_seconds,
            trust_env=False,
            follow_redirects=False,
        ) as client:
            for attempt in range(c.llm_max_retries + 1):
                try:
                    async with client.stream(
                        "POST",
                        c.llm_base_url.rstrip("/") + "/chat/completions",
                        headers=headers,
                        json=payload,
                    ) as response:
                        if response.status_code in (401, 403):
                            raise ModelError("Model authentication failed")
                        retryable = response.status_code == 429 or response.status_code >= 500
                        if not retryable and response.status_code != 200:
                            raise ModelError(
                                f"Model request rejected (HTTP {response.status_code})"
                            )
                        if not retryable:
                            body = bytearray()
                            async for chunk in response.aiter_bytes():
                                body.extend(chunk)
                                if len(body) > 2_000_000:
                                    raise ModelError("Model response exceeds size limit")
                            return _parse(body)
                    failure = "Model rate limited or unavailable"
                except httpx.HTTPError:
                    failure = "Model connection failed or timed out"
                if attempt == c.llm_max_retries:
                    raise ModelError(failure)
                await asyncio.sleep(min(0.5 * 2**attempt, 2))
        raise ModelError("Model request did not complete")


def _parse(body: bytes) -> dict:
    try:
        envelope = json.loads(body)
        choice = envelope["choices"][0]
        if not isinstance(choice, dict):
            raise TypeError
        if choice.get("finish_reason") != "stop":
            raise ModelError("Model response did not finish normally")
        content = choice["message"]["content"]
        if not isinstance(content, str):
            raise TypeError
        result = json.loads(content)
        if not isinstance(result, dict):
            raise TypeError
        return result
    except (ValueError, TypeError, KeyError, IndexError):
        raise ModelError("Model response is not a valid JSON object") from None

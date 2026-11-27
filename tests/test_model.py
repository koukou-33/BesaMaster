import asyncio
import json

import httpx
import pytest
from typer.testing import CliRunner

from srs_agent.app.cli import app
from srs_agent.config import Settings
from srs_agent.llm.client import ModelClient, ModelError


@pytest.fixture(autouse=True)
def isolate_env(monkeypatch, tmp_path):
    import os

    for name in os.environ:
        if name.startswith("LLM_"):
            monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)


def configured(**overrides):
    return Settings(
        **{
            "llm_provider": "openai_compatible",
            "llm_base_url": "https://example.test/v1",
            "llm_model": "test-model",
            "llm_api_key": "test-secret",
            "llm_max_retries": 0,
            **overrides,
        }
    )


def completion(content='{"ok":true}', reason="stop"):
    return {"choices": [{"message": {"content": content}, "finish_reason": reason}]}


def test_request_contract_and_secret_redaction():
    settings = configured()

    def handler(request):
        assert request.url.path == "/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer test-secret"
        assert json.loads(request.content)["response_format"] == {"type": "json_object"}
        return httpx.Response(200, json=completion())

    result = asyncio.run(ModelClient(settings, httpx.MockTransport(handler)).chat_json([]))
    assert result == {"ok": True}
    assert "test-secret" not in repr(settings)
    assert "test-secret" not in settings.model_dump_json()


@pytest.mark.parametrize("status", [401, 403, 400, 302])
def test_no_retry_for_auth_rejection_or_redirect(status):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            status, text="sensitive provider body", headers={"location": "https://other.test"}
        )

    with pytest.raises(ModelError) as error:
        asyncio.run(
            ModelClient(configured(llm_max_retries=2), httpx.MockTransport(handler)).chat_json([])
        )
    assert len(calls) == 1
    assert "sensitive" not in str(error.value)


def test_transient_failure_retries():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(429) if len(calls) == 1 else httpx.Response(200, json=completion())

    result = asyncio.run(
        ModelClient(configured(llm_max_retries=1), httpx.MockTransport(handler)).chat_json([])
    )
    assert result == {"ok": True} and len(calls) == 2


def test_total_budget_includes_waiting():
    async def handler(request):
        await asyncio.sleep(1)
        return httpx.Response(200, json=completion())

    with pytest.raises(ModelError, match="budget"):
        asyncio.run(
            ModelClient(
                configured(llm_call_budget_seconds=0.02), httpx.MockTransport(handler)
            ).chat_json([])
        )


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"choices": []},
        {"choices": [None]},
        completion("[]"),
        completion("not json"),
        completion(reason="length"),
        completion(None),
    ],
)
def test_bad_response_has_controlled_error(body):
    with pytest.raises(ModelError):
        asyncio.run(
            ModelClient(
                configured(), httpx.MockTransport(lambda _: httpx.Response(200, json=body))
            ).chat_json([])
        )


def test_env_file_and_process_override(monkeypatch, tmp_path):
    (tmp_path / ".env").write_text(
        "LLM_MODEL=from-file\nLLM_API_KEY=local-secret\n", encoding="utf-8"
    )
    monkeypatch.setenv("LLM_MODEL", "from-process")
    assert Settings().llm_model == "from-process"
    assert "local-secret" not in Settings().model_dump_json()


def test_configuration_errors_do_not_echo_secrets(tmp_path):
    (tmp_path / ".env").write_text(
        "LLM_TIMEOUT_SECONDS=bad\nLLM_API_KEY=secret-value\n", encoding="utf-8"
    )
    result = CliRunner().invoke(app, ["model-check"])
    assert result.exit_code == 1
    assert "secret-value" not in result.output


def test_bigmodel_profile_payload():
    settings = configured(
        llm_base_url="https://open.bigmodel.cn/api/paas/v4",
        llm_model="glm-5.3-flash",
        llm_capability_profile="bigmodel_glm53flash",
        llm_reasoning_effort="low",
        llm_output_token_parameter="max_tokens",
        llm_plan_output_tokens=8192,
    )

    def handler(request):
        payload = json.loads(request.content)
        assert payload["thinking"] == {"type": "enabled"}
        assert payload["reasoning_effort"] == "low" and payload["max_tokens"] == 8192
        return httpx.Response(200, json=completion())

    assert asyncio.run(ModelClient(settings, httpx.MockTransport(handler)).chat_json([])) == {
        "ok": True
    }


def test_profile_cannot_be_sent_to_other_endpoint():
    with pytest.raises(ValueError):
        configured(llm_capability_profile="bigmodel_glm53flash")

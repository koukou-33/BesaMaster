"""内部 OpenAI 兼容模型 API 客户端（v4.7 加固版）：
1. 支持原生 tool_calls（含单轮多并行 tool_calls 及空参数容错）与 JSON-mode 自动双路径降级；
2. 统一通过 safe_json_dumps(allow_nan=False) 编码请求载荷，杜绝 NaN/Decimal 引发内网网关 HTTP 400；
3. 超时重试、调用预算护栏与密钥脱敏。
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx

from srs_agent.config import Settings, get_settings
from srs_agent.schemas import safe_json_dumps

CODE_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)
THINK_TAG_RE = re.compile(r"<think>.*?</think>", re.DOTALL | re.IGNORECASE)

LiteralActionType = str  # "call_tool" | "ask_human" | "finish_analysis"


@dataclass(frozen=True)
class ModelAction:
    """分析循环单步决策结果（支持模型在单轮响应内同时返回多个并行工具调用）。"""

    action_type: LiteralActionType
    tool_name: str | None = None
    arguments: dict[str, Any] = field(default_factory=dict)
    extra_tool_calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    clarification_question: str | None = None
    clarification_options: list[str] = field(default_factory=list)
    raw_text: str = ""


class DiagnosticModelProtocol(Protocol):
    """支持真实内部 API、离线确定性规划器与单测 Mock 注入的统一接口。"""

    @property
    def calls_used(self) -> int: ...

    def decide_next_action(
        self,
        system_prompt: str,
        conversation_summary: str,
        tool_schemas: list[dict[str, Any]],
    ) -> ModelAction: ...

    def draft_synthesis(
        self,
        system_prompt: str,
        evidence_bundle_json: str,
    ) -> dict[str, Any]: ...


def extract_json_object(raw_text: str) -> dict[str, Any]:
    """从包含 <think> 标签或 Markdown 代码块的模型输出中稳健提取首个合法 JSON 对象。"""
    cleaned = THINK_TAG_RE.sub("", raw_text or "").strip()
    if not cleaned:
        return {}
    m = CODE_FENCE_RE.search(cleaned)
    if m:
        cleaned = m.group(1).strip()

    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start != -1 and end != -1 and end > start:
        snippet = cleaned[start : end + 1]
        parsed = json.loads(snippet)
        if isinstance(parsed, dict):
            return parsed
    raise ValueError("Model output did not contain a valid JSON object.")


def _parse_tool_arguments(raw_args: Any) -> dict[str, Any]:
    if raw_args is None:
        return {}
    if isinstance(raw_args, dict):
        return raw_args
    if isinstance(raw_args, str):
        s = raw_args.strip()
        if not s:
            return {}
        return extract_json_object(s)
    return {}


def _sanitize_error(err: Exception, api_key: str) -> str:
    msg = str(err)
    if api_key and len(api_key) >= 4:
        msg = msg.replace(api_key, "***REDACTED***")
    return msg


class OpenAICompatibleClient:
    """面向公司内网 OpenAI 兼容接口 (/chat/completions) 的同步 HTTP 客户端。"""

    def __init__(
        self,
        settings: Settings | None = None,
        max_calls: int | None = None,
        max_budget_seconds: float | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.max_calls = max_calls if max_calls is not None else self.settings.max_model_calls
        self.max_budget_seconds = (
            max_budget_seconds
            if max_budget_seconds is not None
            else float(self.settings.max_seconds)
        )
        self._transport = transport
        self._calls_used = 0
        self._started_at = time.monotonic()
        self._native_tools_supported = self.settings.llm_prefer_native_tools

    @property
    def calls_used(self) -> int:
        return self._calls_used

    def _endpoint_url(self) -> str:
        base = self.settings.llm_base_url.strip().rstrip("/")
        if not base:
            raise RuntimeError("LLM_BASE_URL is not configured in environment or .env.")
        if base.endswith("/chat/completions"):
            return base
        return f"{base}/chat/completions"

    def _check_budget(self) -> float:
        if self._calls_used >= self.max_calls:
            raise TimeoutError(f"LLM model call budget exhausted ({self.max_calls} calls).")
        elapsed = time.monotonic() - self._started_at
        remaining = self.max_budget_seconds - elapsed
        if remaining <= 0.5:
            raise TimeoutError(
                f"LLM wall-clock budget exhausted ({self.max_budget_seconds:.1f}s)."
            )
        return min(float(self.settings.llm_timeout_seconds), remaining)

    def _post_chat(self, payload: dict[str, Any]) -> dict[str, Any]:
        url = self._endpoint_url()
        headers = {"Content-Type": "application/json; charset=utf-8"}
        if self.settings.llm_api_key:
            headers["Authorization"] = f"Bearer {self.settings.llm_api_key}"
        if self.settings.llm_reasoning_effort:
            payload.setdefault("reasoning_effort", self.settings.llm_reasoning_effort)

        # 防线 3：发往内网网关的请求载荷一律经 safe_json_dumps(allow_nan=False) 严格清洗编码
        encoded_body = safe_json_dumps(payload).encode("utf-8")
        retries = max(0, int(self.settings.llm_max_retries))
        last_exc: Exception | None = None

        for attempt in range(retries + 1):
            timeout_s = self._check_budget()
            self._calls_used += 1
            try:
                with httpx.Client(timeout=timeout_s, transport=self._transport) as client:
                    resp = client.post(url, headers=headers, content=encoded_body)
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < retries:
                    time.sleep(min(1.5 * (attempt + 1), 4.0))
                    continue
                resp.raise_for_status()
                data = resp.json()
                if not isinstance(data, dict):
                    raise TypeError("Unexpected non-JSON-object response from LLM endpoint.")
                return data
            except httpx.HTTPStatusError as exc:
                last_exc = exc
                raise RuntimeError(
                    f"HTTP {exc.response.status_code} from LLM endpoint: "
                    f"{_sanitize_error(exc, self.settings.llm_api_key)}"
                ) from exc
            except Exception as exc:
                last_exc = exc
                if attempt < retries:
                    time.sleep(min(1.0 * (attempt + 1), 3.0))
                    continue
                raise RuntimeError(
                    f"LLM request failed: {_sanitize_error(exc, self.settings.llm_api_key)}"
                ) from exc

        raise RuntimeError(
            f"LLM request failed after retries: {_sanitize_error(last_exc or Exception(), self.settings.llm_api_key)}"
        )

    def probe_connectivity(self) -> dict[str, Any]:
        """发送合成探测请求验证模型连通性（绝不发送任何本地 CSV 数据）。"""
        model_name = self.settings.model_for_role("analyzer")
        if not model_name:
            raise RuntimeError("LLM_MODEL is not configured.")
        t0 = time.perf_counter()
        data = self._post_chat(
            {
                "model": model_name,
                "temperature": 0.0,
                "max_tokens": 32,
                "messages": [
                    {"role": "system", "content": 'Reply strictly with JSON: {"ok": true}'},
                    {"role": "user", "content": "ping"},
                ],
            }
        )
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        msg = data.get("choices", [{}])[0].get("message", {}).get("content", "")
        return {
            "ok": True,
            "model": model_name,
            "latency_ms": latency_ms,
            "reply_preview": str(msg)[:100],
        }

    def decide_next_action(
        self,
        system_prompt: str,
        conversation_summary: str,
        tool_schemas: list[dict[str, Any]],
    ) -> ModelAction:
        model_name = self.settings.model_for_role("analyzer")
        if not model_name:
            raise RuntimeError("No analyzer LLM_MODEL configured.")

        if self._native_tools_supported and tool_schemas:
            try:
                resp = self._post_chat(
                    {
                        "model": model_name,
                        "temperature": 0.0,
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": conversation_summary},
                        ],
                        "tools": [
                            {"type": "function", "function": schema} for schema in tool_schemas
                        ],
                        "tool_choice": "auto",
                    }
                )
                msg = resp.get("choices", [{}])[0].get("message", {})
                tcalls = msg.get("tool_calls") or []
                if tcalls:
                    parsed_calls: list[tuple[str, dict[str, Any]]] = []
                    for tc in tcalls:
                        fn = tc.get("function", {})
                        tname = str(fn.get("name", "")).strip()
                        if tname:
                            parsed_calls.append(
                                (tname, _parse_tool_arguments(fn.get("arguments")))
                            )
                    if parsed_calls:
                        first_name, first_args = parsed_calls[0]
                        if first_name == "finish_analysis":
                            return ModelAction(
                                action_type="finish_analysis",
                                tool_name="finish_analysis",
                                arguments=first_args,
                            )
                        if first_name == "ask_human_clarification":
                            return ModelAction(
                                action_type="ask_human",
                                clarification_question=str(first_args.get("question", "")),
                                clarification_options=list(first_args.get("options", [])),
                            )
                        extras = [
                            c
                            for c in parsed_calls[1:]
                            if c[0] not in ("finish_analysis", "ask_human_clarification")
                        ]
                        return ModelAction(
                            action_type="call_tool",
                            tool_name=first_name,
                            arguments=first_args,
                            extra_tool_calls=extras,
                        )

                content = str(msg.get("content") or "")
                if content.strip():
                    return self._parse_json_action(content)
            except (RuntimeError, ValueError, TypeError, KeyError):
                self._native_tools_supported = False

        tool_names_desc = safe_json_dumps(
            [
                {
                    "name": s["name"],
                    "description": s.get("description", ""),
                    "parameters": s.get("parameters", {}),
                }
                for s in tool_schemas
            ]
        )
        json_prompt = (
            f"{system_prompt}\n\n"
            f"Available tools JSON specification:\n{tool_names_desc}\n\n"
            "Respond ONLY with a single JSON object matching one of:\n"
            '1) {"action_type": "call_tool", "tool_name": "<name>", "arguments": {...}}\n'
            '2) {"action_type": "ask_human", "question": "...", "options": ["..."]}\n'
            '3) {"action_type": "finish_analysis", "arguments": {"goal_updates": [...]}}\n'
        )
        resp = self._post_chat(
            {
                "model": model_name,
                "temperature": 0.0,
                "messages": [
                    {"role": "system", "content": json_prompt},
                    {"role": "user", "content": conversation_summary},
                ],
            }
        )
        content = str(resp.get("choices", [{}])[0].get("message", {}).get("content", ""))
        return self._parse_json_action(content)

    @staticmethod
    def _parse_json_action(content: str) -> ModelAction:
        obj = extract_json_object(content)
        atype = str(obj.get("action_type") or obj.get("action") or "call_tool")
        tname = obj.get("tool_name")
        args = obj.get("arguments") if isinstance(obj.get("arguments"), dict) else {}
        if tname == "finish_analysis" or atype == "finish_analysis":
            return ModelAction(
                action_type="finish_analysis",
                tool_name="finish_analysis",
                arguments=args,
                raw_text=content,
            )
        if atype == "ask_human":
            return ModelAction(
                action_type="ask_human",
                clarification_question=str(obj.get("question", "需要确认分析口径")),
                clarification_options=list(obj.get("options", [])),
                raw_text=content,
            )
        return ModelAction(
            action_type="call_tool",
            tool_name=str(tname or ""),
            arguments=args,
            raw_text=content,
        )

    def draft_synthesis(
        self,
        system_prompt: str,
        evidence_bundle_json: str,
    ) -> dict[str, Any]:
        model_name = self.settings.model_for_role("synthesizer")
        if not model_name:
            raise RuntimeError("No synthesizer LLM_MODEL configured.")
        resp = self._post_chat(
            {
                "model": model_name,
                "temperature": 0.0,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": evidence_bundle_json},
                ],
            }
        )
        content = str(resp.get("choices", [{}])[0].get("message", {}).get("content", ""))
        return extract_json_object(content)

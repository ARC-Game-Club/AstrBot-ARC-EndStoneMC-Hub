"""OpenAI 兼容 LLM 代理端点。

给 MC 侧插件（当前是 EndstoneMC-ARC-Fake-Player 假人）提供
``POST /v1/chat/completions`` 形状的入口，请求转发给 AstrBot
provider（默认与弧光天星同款 minimax-token-plan/MiniMax-M3.1-Flash），
让假人的大脑也走 AstrBot 统一出口：密钥/模型/日志集中管理。

协议要点（对着假人 llm.py 的实现约定的，改协议前先看那边）：
- tools 透传：OpenAI 风格 tool dict → FunctionTool → ToolSet，provider
  自己负责转 Anthropic/OpenAI 格式；返回时把 LLMResponse 的
  tools_call_* 拼回 OpenAI ``message.tool_calls``。
- 状态码纪律：假人客户端收到 **400/404/422** 会**永久**把 native_tools
  降级成 JSON 模式（llm.py:748-752）。所以上游/内部错误一律 5xx，
  401 只用于鉴权失败，404 只在路径不存在时出现（路由本身已注册），
  ``stream=true`` 用 501。
- temperature / max_tokens 目前不透传：AstrBot 4.29.4 的
  ``Provider.text_chat`` 会丢弃这两个 kwargs（openai/anthropic source
  都只 pop conversation_id），走 provider 默认值。
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import Any

from aiohttp import web

from astrbot.api import logger
from astrbot.core.agent.tool import FunctionTool, ToolSet

_LLM_PROXY_DISPLAY = "弧光LLM代理"


def _json_error(
    status: int, message: str, code: str = "llm_proxy_error"
) -> web.Response:
    """OpenAI 风格的错误响应体。"""
    return web.json_response(
        {"error": {"message": message, "type": code, "code": code}},
        status=status,
    )


def _system_text(content: Any) -> str:
    """Extract plain text from a (possibly list-typed) message content."""
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for part in content:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                parts.append(part["text"].strip())
        return "\n\n".join(p for p in parts if p)
    return ""


def _build_tool_set(tools: list[dict[str, Any]]) -> ToolSet:
    """Convert OpenAI-style tool dicts into an AstrBot ToolSet.

    Args:
        tools: ``{"type": "function", "function": {name, description, parameters}}``

    Returns:
        ToolSet with handler-less FunctionTool entries (calls come back as
        tool_calls, they are never executed here).

    Raises:
        ValueError: When an entry is not a valid function-tool dict.
    """
    converted: list[FunctionTool] = []
    for item in tools:
        func = item.get("function") if isinstance(item, dict) else None
        if not isinstance(func, dict) or not str(func.get("name") or "").strip():
            raise ValueError("tools 里存在不是 function 工具的条目")
        parameters = func.get("parameters")
        if not isinstance(parameters, dict):
            parameters = {"type": "object", "properties": {}}
        converted.append(
            FunctionTool(
                name=str(func["name"]).strip(),
                description=str(func.get("description") or ""),
                parameters=parameters,
                handler=None,
            )
        )
    return ToolSet(tools=converted)


class LLMProxyServer:
    """aiohttp 实现的最小 OpenAI 兼容补全代理。"""

    def __init__(
        self,
        host: str,
        port: int,
        token: str,
        default_provider_id: str,
        timeout: float,
        max_concurrency: int,
        context: Any,
    ) -> None:
        self._host = host
        self._port = int(port)
        self._token = str(token or "").strip()
        self._default_provider_id = str(default_provider_id or "").strip()
        self._timeout = max(10.0, float(timeout or 120))
        self._semaphore = asyncio.Semaphore(max(1, int(max_concurrency or 8)))
        self._context = context
        self._runner: web.AppRunner | None = None

    # ------------------------------------------------------------------
    # lifecycle

    async def start(self) -> None:
        app = web.Application(client_max_size=8 * 1024 * 1024)
        app.router.add_post("/v1/chat/completions", self._handle_chat_completions)
        app.router.add_get("/v1/models", self._handle_models)
        app.router.add_get("/v1/health", self._handle_health)
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self._host, self._port)
        await site.start()
        logger.info(
            f"[{_LLM_PROXY_DISPLAY}] 已启动 http://{self._host}:{self._port}/v1"
            f"（默认 provider: {self._default_provider_id or '当前使用中'}，"
            f"鉴权: {'开' if self._token else '关'}）"
        )

    async def stop(self) -> None:
        if self._runner:
            await self._runner.cleanup()
            self._runner = None
            logger.info(f"[{_LLM_PROXY_DISPLAY}] 已停止")

    # ------------------------------------------------------------------
    # handlers

    async def _handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def _handle_models(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return _json_error(401, "鉴权失败", "invalid_api_key")
        provider = await self._resolve_provider("")
        data = []
        if provider is not None:
            data.append({"id": str(self._default_provider_id), "object": "model"})
        return web.json_response({"object": "list", "data": data})

    async def _handle_chat_completions(self, request: web.Request) -> web.Response:
        started = time.monotonic()
        if not self._check_auth(request):
            return _json_error(401, "鉴权失败：Bearer token 不匹配", "invalid_api_key")

        try:
            payload = await request.json()
        except Exception:
            return _json_error(400, "请求体不是合法 JSON", "invalid_request")

        if not isinstance(payload, dict):
            return _json_error(400, "请求体必须是 JSON 对象", "invalid_request")

        if payload.get("stream"):
            # 501 而不是 400：假人把 400/404/422 视为「服务端不接受 tools」
            # 并永久降级 JSON 模式（llm.py:748-752）。
            return _json_error(501, "本代理不支持 stream=true", "stream_unsupported")

        messages = payload.get("messages")
        if not isinstance(messages, list) or not messages:
            return _json_error(400, "messages 必须是非空数组", "invalid_request")

        requested_model = str(payload.get("model") or "").strip()
        provider = await self._resolve_provider(requested_model)
        if provider is None:
            # 502：不暴露 4xx，防止假人误降级工具模式。
            return _json_error(
                502,
                f"找不到可用的 provider（请求模型: {requested_model or '<空>'}，"
                f"默认: {self._default_provider_id or '<未配置>'}）",
                "provider_unavailable",
            )

        system_prompt, contexts = self._split_messages(messages)

        tools = payload.get("tools")
        func_tool: ToolSet | None = None
        if isinstance(tools, list) and tools:
            try:
                func_tool = _build_tool_set(tools)
            except ValueError as exc:
                return _json_error(400, str(exc), "invalid_request")

        try:
            async with self._semaphore:
                llm_response = await asyncio.wait_for(
                    provider.text_chat(
                        prompt=None,
                        session_id=None,
                        contexts=contexts,
                        system_prompt=system_prompt or None,
                        func_tool=func_tool,
                    ),
                    timeout=self._timeout,
                )
        except TimeoutError:
            elapsed = time.monotonic() - started
            logger.warning(
                f"[{_LLM_PROXY_DISPLAY}] 超时({elapsed:.1f}s>{self._timeout:.0f}s)"
                f" provider={self._provider_label(provider)} model={requested_model}"
            )
            return _json_error(
                504, f"上游超时（>{self._timeout:.0f}s）", "upstream_timeout"
            )
        except Exception as exc:
            elapsed = time.monotonic() - started
            logger.error(
                f"[{_LLM_PROXY_DISPLAY}] 上游失败({elapsed:.1f}s)"
                f" provider={self._provider_label(provider)} model={requested_model}: {exc}"
            )
            return _json_error(502, f"上游 provider 调用失败: {exc}", "upstream_error")

        body = self._build_completion_body(llm_response, requested_model, provider)
        elapsed = time.monotonic() - started
        choice = body["choices"][0]["message"]
        calls = choice.get("tool_calls") or []
        logger.info(
            f"[{_LLM_PROXY_DISPLAY}] provider={self._provider_label(provider)} "
            f"msgs={len(messages)} tools={len(tools) if isinstance(tools, list) else 0} "
            f"calls={[c['function']['name'] for c in calls]} "
            f"text_len={len(str(choice.get('content') or ''))} {elapsed:.1f}s"
        )
        return web.json_response(body)

    # ------------------------------------------------------------------
    # internals

    def _check_auth(self, request: web.Request) -> bool:
        if not self._token:
            return True
        header = str(request.headers.get("Authorization") or "")
        if header.startswith("Bearer ") and header[7:].strip() == self._token:
            return True
        api_key = str(request.headers.get("X-API-Key") or "")
        return bool(api_key) and api_key.strip() == self._token

    async def _resolve_provider(self, requested_model: str):
        """Pick the provider: exact instance id match wins, else default.

        Args:
            requested_model: The ``model`` string from the request.

        Returns:
            A provider instance, or None when nothing is available.
        """
        manager = getattr(self._context, "provider_manager", None)
        if manager is None:
            return None
        if requested_model:
            try:
                provider = await manager.get_provider_by_id(requested_model)
            except Exception:
                provider = None
            if provider is not None:
                return provider
        if self._default_provider_id:
            try:
                provider = await manager.get_provider_by_id(self._default_provider_id)
            except Exception:
                provider = None
            if provider is not None:
                return provider
        try:
            return manager.get_using_provider()
        except Exception:
            return None

    @staticmethod
    def _provider_label(provider: Any) -> str:
        config = getattr(provider, "provider_config", None)
        if isinstance(config, dict):
            return str(config.get("id") or config.get("model") or "<provider>")
        return "<provider>"

    @staticmethod
    def _split_messages(
        messages: list[dict[str, Any]],
    ) -> tuple[str, list[dict[str, Any]]]:
        """Split OpenAI messages into (system_prompt, contexts)."""
        system_parts: list[str] = []
        contexts: list[dict[str, Any]] = []
        for message in messages:
            if not isinstance(message, dict):
                continue
            role = str(message.get("role") or "")
            if role == "system":
                text = _system_text(message.get("content"))
                if text:
                    system_parts.append(text)
                continue
            # 其余消息原样透传（OpenAI dict）。anthropic source 原生支持
            # assistant.tool_calls 与 role:"tool" 历史轮的转换。
            contexts.append(message)
        return "\n\n".join(system_parts), contexts

    def _build_completion_body(
        self,
        llm_response: Any,
        requested_model: str,
        provider: Any,
    ) -> dict[str, Any]:
        """Shape an LLMResponse back into an OpenAI chat.completion body."""
        names = list(getattr(llm_response, "tools_call_name", None) or [])
        args_list = list(getattr(llm_response, "tools_call_args", None) or [])
        ids = list(getattr(llm_response, "tools_call_ids", None) or [])
        tool_calls: list[dict[str, Any]] = []
        for index, name in enumerate(names):
            arguments = args_list[index] if index < len(args_list) else {}
            if not isinstance(arguments, str):
                try:
                    arguments = json.dumps(arguments, ensure_ascii=False)
                except Exception:
                    arguments = "{}"
            call_id = (
                str(ids[index])
                if index < len(ids) and ids[index]
                else (f"call_{uuid.uuid4().hex[:24]}")
            )
            tool_calls.append(
                {
                    "id": call_id,
                    "type": "function",
                    "function": {"name": str(name), "arguments": arguments},
                }
            )

        content = str(getattr(llm_response, "completion_text", None) or "")
        message: dict[str, Any] = {"role": "assistant", "content": content or None}
        finish_reason = "stop"
        if tool_calls:
            message["tool_calls"] = tool_calls
            finish_reason = "tool_calls"

        usage = None
        token_usage = getattr(llm_response, "usage", None)
        if token_usage is not None:
            input_other = int(getattr(token_usage, "input_other", 0) or 0)
            input_cached = int(getattr(token_usage, "input_cached", 0) or 0)
            output = int(getattr(token_usage, "output", 0) or 0)
            prompt_tokens = input_other + input_cached
            usage = {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": output,
                "total_tokens": prompt_tokens + output,
            }

        model_label = requested_model or self._provider_label(provider)
        return {
            "id": f"chatcmpl-{getattr(llm_response, 'id', None) or uuid.uuid4().hex}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model_label,
            "choices": [
                {
                    "index": 0,
                    "message": message,
                    "finish_reason": finish_reason,
                }
            ],
            "usage": usage,
        }

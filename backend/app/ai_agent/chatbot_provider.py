from __future__ import annotations

import json
import logging
import os
import time
from threading import Lock
from types import SimpleNamespace

from openai import OpenAI
from langchain_openai import ChatOpenAI


logger = logging.getLogger(__name__)
_GROQ_URL = "https://api.groq.com/openai/v1"
_OPENROUTER_URL = "https://openrouter.ai/api/v1"
_OPENROUTER_FREE_MODEL = "openrouter/free"
_cooldowns = {}
_lock = Lock()


class ChatbotAIUnavailable(RuntimeError):
    """Configured free AI providers failed; caller should use its local fallback."""


def groq_selected():
    provider = os.getenv("CHATBOT_AI_PROVIDER", "auto").strip().lower()
    return provider == "groq" or (provider == "auto" and _free_api_configured())


def _groq_models():
    primary = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b").strip()
    secondary = os.getenv("GROQ_FALLBACK_MODEL", "openai/gpt-oss-20b").strip()
    return list(dict.fromkeys(model for model in (primary, secondary) if model))


def _cooldown(model, exc):
    if getattr(exc, "status_code", None) != 429:
        return
    headers = getattr(getattr(exc, "response", None), "headers", {}) or {}
    try:
        seconds = max(1, min(86400, float(headers.get("retry-after", 60))))
    except (TypeError, ValueError):
        seconds = 60
    with _lock:
        _cooldowns[model] = max(_cooldowns.get(model, 0), time.monotonic() + seconds)


def _validate_completion(response, options, validator):
    content = response.choices[0].message.content
    if not isinstance(content, str) or not content.strip():
        raise ValueError("Empty AI response")
    if response.choices[0].finish_reason == "length":
        raise ValueError("Incomplete AI response")
    if validator is not None:
        return validator(content)
    if options.get("response_format", {}).get("type") == "json_object":
        if not isinstance(json.loads(content), dict):
            raise ValueError("Expected a JSON object")
    return response


def _free_api_configured():
    return bool(os.getenv("GROQ_API_KEY") or os.getenv("OPENROUTER_API_KEY"))


def _groq_completion(*, validator=None, **kwargs):
    """Try Groq primary, Groq backup, then OpenRouter's free router."""
    kwargs.pop("model", None)
    # Reasoning tokens can consume the very small legacy classifier limits.
    requested = kwargs.pop("max_tokens", 2048)
    kwargs["max_tokens"] = max(1024, requested + 512) if requested else 2048

    key = os.getenv("GROQ_API_KEY")
    if key:
        # A provider's credential is never sent to another provider's endpoint.
        try:
            client = OpenAI(api_key=key, base_url=_GROQ_URL, max_retries=0, timeout=12.0)
        except Exception as exc:
            logger.warning("Chatbot Groq client unavailable (%s); trying fallback", type(exc).__name__)
        else:
            for model in _groq_models():
                with _lock:
                    if _cooldowns.get(model, 0) > time.monotonic():
                        continue
                try:
                    options = dict(kwargs)
                    if model.startswith("openai/gpt-oss-"):
                        options["extra_body"] = {"reasoning_effort": "low"}
                    response = client.chat.completions.create(model=model, **options)
                    return _validate_completion(response, options, validator)
                except Exception as exc:
                    _cooldown(model, exc)
                    # Do not log raw exceptions/prompts: these can contain business data.
                    logger.warning("Chatbot Groq model %s failed (%s); trying fallback", model, type(exc).__name__)

    # The third fallback is opt-in via its own key, uses only free models,
    # and never forwards Groq-specific options (e.g. reasoning_effort).
    router_key = os.getenv("OPENROUTER_API_KEY")
    router_model = _OPENROUTER_FREE_MODEL
    with _lock:
        router_available = _cooldowns.get(router_model, 0) <= time.monotonic()
    if router_key and router_available:
        try:
            client = OpenAI(
                api_key=router_key, base_url=_OPENROUTER_URL,
                max_retries=0, timeout=12.0,
            )
            options = dict(kwargs)
            # Restrict routing to free, privacy-filtered endpoints. If none
            # qualify, the existing local fallback takes over instead.
            options["extra_body"] = {"provider": {
                "require_parameters": True,
                "data_collection": "deny",
                "zdr": True,
                "max_price": {"prompt": 0, "completion": 0, "request": 0},
            }}
            response = client.chat.completions.create(model=router_model, **options)
            return _validate_completion(response, options, validator)
        except Exception as exc:
            _cooldown(router_model, exc)
            logger.warning("Chatbot OpenRouter free model failed (%s); using local fallback", type(exc).__name__)

    # No automatic paid OpenAI fallback when the free-provider chain is selected.
    raise ChatbotAIUnavailable("Chatbot AI is temporarily unavailable; using local fallback.")


def _messages(prompt):
    if isinstance(prompt, str):
        return [{"role": "user", "content": prompt}]
    return list(prompt)


class _GroqChat:
    def __init__(self, temperature, schema=None):
        self.temperature = temperature
        self.schema = schema

    def with_structured_output(self, schema):
        return _GroqChat(self.temperature, schema)

    def invoke(self, prompt):
        messages = _messages(prompt)
        if self.schema is not None:
            schema = self.schema.model_json_schema()
            messages = [{"role": "system", "content": (
                "Return only a JSON object conforming to this JSON schema. "
                "Do not include Markdown fences or commentary. Schema: " + json.dumps(schema)
            )}] + messages
            return _groq_completion(
                messages=messages, temperature=self.temperature,
                response_format={"type": "json_object"}, max_tokens=4096,
                validator=lambda content: self.schema.model_validate_json(content),
            )
        response = _groq_completion(messages=messages, temperature=self.temperature)
        return SimpleNamespace(content=response.choices[0].message.content)


def create_chat_llm(*, model, temperature):
    """Same invoke/structured-output contract as ChatOpenAI for chatbot consumers."""
    if groq_selected():
        return _GroqChat(temperature) if _free_api_configured() else None
    key = os.getenv("OPENAI_API_KEY")
    return ChatOpenAI(model=model, api_key=key, temperature=temperature) if key else None


class _GroqCompletions:
    def __init__(self):
        # Request-scoped flag: a dashboard must not cache an exhausted response.
        self.failed = False

    def create(self, **kwargs):
        try:
            return _groq_completion(**kwargs)
        except ChatbotAIUnavailable:
            self.failed = True
            raise


def create_free_chat_client():
    """Create an explicit free-only client, even when keys are missing."""
    return SimpleNamespace(chat=SimpleNamespace(completions=_GroqCompletions()))


def create_backend_chat_client(**openai_options):
    """Shared SDK-style client for backend features, preserving legacy OpenAI options."""
    if groq_selected():
        return create_free_chat_client()
    key = os.getenv("OPENAI_API_KEY")
    return OpenAI(api_key=key, **openai_options) if key else None


def create_legacy_chat_client():
    """Retain the older OpenAI SDK-style interface for legacy chatbot functions."""
    if groq_selected():
        if not _free_api_configured():
            return None
        return create_free_chat_client()
    key = os.getenv("OPENAI_API_KEY")
    return OpenAI(api_key=key) if key else None

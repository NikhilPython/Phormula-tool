from __future__ import annotations

import json
import hashlib
from collections import OrderedDict
from concurrent.futures import Future, TimeoutError as FutureTimeout
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
import logging
import os
import re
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
_cache_lock = Lock()
_ai_cache = OrderedDict()
_ai_inflight = {}
_ai_scope = ContextVar("phormula_ai_scope", default=None)
_ai_usage = {"provider_attempts": 0, "input_tokens": 0, "output_tokens": 0,
             "cache_hits": 0, "coalesced_requests": 0, "budget_skips": 0,
             "estimated_input_tokens_saved": 0}


def _env_int(name, default, minimum, maximum):
    try:
        return max(minimum, min(maximum, int(os.getenv(name, str(default)))))
    except (TypeError, ValueError):
        return default


def _digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _usage_add(**counts):
    with _cache_lock:
        for name, count in counts.items():
            _ai_usage[name] = _ai_usage.get(name, 0) + count


def ai_usage_snapshot():
    """Process-local counters for backend diagnostics; no customer data."""
    with _cache_lock:
        return {**_ai_usage, "cached_responses": len(_ai_cache), "inflight": len(_ai_inflight)}


def capture_ai_scope():
    """Capture only an opaque scope; never carry Flask request objects to threads."""
    inherited = _ai_scope.get()
    if inherited is not None:
        return inherited
    try:
        from flask import has_request_context, request
        if has_request_context():
            flags = ("manual_ai_refresh", "force_regenerate", "force_refresh", "regenerate", "refresh")
            bypass = any(str(request.args.get(flag, "")).lower() in {"true", "1", "yes"} for flag in flags)
            body_scope = ""
            if request.is_json:
                body = request.get_json(silent=True)
                body_scope = _digest(request.get_data(cache=True).hex())
                if isinstance(body, dict):
                    bypass = bypass or any(str(body.get(flag, "")).lower() in {"true", "1", "yes"} for flag in flags)
            if bypass or "no-store" in request.headers.get("Cache-Control", "").lower():
                return ""  # Explicit bypass, also propagated to background threads.
            auth = request.headers.get("Authorization", "")
            if auth.lower().startswith("bearer ") and auth[7:].strip():
                return _digest("http:" + auth + "|" + request.path + "|" + request.query_string.hex() + "|" + body_scope)
    except (ImportError, RuntimeError, AttributeError):
        pass
    return None  # Never share cache entries for an unknown identity.


@contextmanager
def ai_cache_context(scope):
    token = _ai_scope.set(scope)
    try:
        yield
    finally:
        _ai_scope.reset(token)


def _request_cache_key(scope, kwargs, validated=False, response_validated=False):
    if not scope or kwargs.get("stream") or kwargs.get("tools") or kwargs.get("functions"):
        return None
    # Include provider configuration and all completion options, including the
    # full data, user prompt, messages, schema and model. Store only hashes.
    try:
        material = json.dumps({"scope": scope, "options": kwargs, "validated": validated, "response_validated": response_validated,
            "groq_models": _groq_models(), "groq_key": _digest(os.getenv("GROQ_API_KEY", "")),
            "router_key": _digest(os.getenv("OPENROUTER_API_KEY", "")),
            "router_model": _OPENROUTER_FREE_MODEL}, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError):
        return None
    return _digest(material)


def _cache_read(key):
    now = time.monotonic()
    for expired in [k for k, (until, _) in _ai_cache.items() if until <= now]:
        _ai_cache.pop(expired, None)
    if key in _ai_cache:
        _ai_cache.move_to_end(key)
        return _ai_cache[key][1]
    return None


def _cache_write(key, result, ttl):
    # Bounded memory, no persistent storage. Skip unusually large results.
    try:
        value = deepcopy(result)
        if len(str(value).encode("utf-8")) > 256 * 1024:
            return
    except Exception:
        return
    _ai_cache[key] = (time.monotonic() + ttl, value)
    _ai_cache.move_to_end(key)
    while len(_ai_cache) > _env_int("AI_CACHE_MAX_ENTRIES", 128, 1, 512):
        _ai_cache.popitem(last=False)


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


def _failure_details(exc):
    # Never log prompts, credentials, or raw provider error messages.
    status = getattr(exc, "status_code", None)
    body = getattr(exc, "body", None)
    if isinstance(body, dict):
        body = body.get("error", body)
    code = body.get("code") if isinstance(body, dict) else None
    known_codes = {"rate_limit_exceeded", "context_length_exceeded", "request_too_large",
                   "invalid_api_key", "invalid_request_error", "model_not_found",
                   "model_decommissioned", "insufficient_quota", "json_validate_failed"}
    return f"{type(exc).__name__}, HTTP={status if isinstance(status, int) else 'n/a'}, code={code if isinstance(code, str) and code in known_codes else 'n/a'}"


def _router_timeout():
    try:
        return max(12.0, min(60.0, float(os.getenv("OPENROUTER_TIMEOUT_SECONDS", "25"))))
    except (ValueError, TypeError):
        return 25.0


def _validate_completion(response, options, validator):
    usage = getattr(response, "usage", None)
    if usage is not None:
        _usage_add(input_tokens=int(getattr(usage, "prompt_tokens", 0) or 0),
                   output_tokens=int(getattr(usage, "completion_tokens", 0) or 0))
        logger.info("AI token usage: input=%s output=%s total=%s", getattr(usage, "prompt_tokens", None),
                    getattr(usage, "completion_tokens", None), getattr(usage, "total_tokens", None))
    content = response.choices[0].message.content
    if not isinstance(content, str) or not content.strip():
        raise ValueError("Empty AI response")
    if response.choices[0].finish_reason in {"length", "content_filter", "error"}:
        raise ValueError("Incomplete AI response")
    if validator is not None:
        return validator(content)
    if options.get("response_format", {}).get("type") == "json_object":
        if not isinstance(json.loads(content), dict):
            raise ValueError("Expected a JSON object")
    return response


def _free_api_configured():
    return bool(os.getenv("GROQ_API_KEY") or os.getenv("OPENROUTER_API_KEY"))


def compact_ai_messages(messages):
    """Lossless JSON whitespace compaction and decorative system-prompt cleanup."""
    out = []
    for message in messages:
        if not isinstance(message, dict) or not isinstance(message.get("content"), str):
            out.append(message)
            continue
        content = message["content"]
        stripped = content.strip()
        if stripped.startswith(("{", "[")):
            try:
                json.loads(stripped)  # Only minify complete JSON, never user prose.
                # Preserve numeric lexemes and all whitespace inside quoted values.
                content = re.sub(r'"(?:[^"\\]|\\.)*"|\s+',
                                 lambda m: m.group(0) if m.group(0).startswith('"') else '',
                                 stripped)
            except (ValueError, TypeError):
                pass
        elif message.get("role") == "system":
            content = "\n".join(line for line in content.splitlines()
                                  if not (len(line.strip()) >= 8 and
                                          set(line.strip()) <= set("═━─=�")))
            content = re.sub(r"\n{3,}", "\n\n", content)
        out.append({**message, "content": content})
    return out


def estimate_ai_tokens(messages):
    """Approximate preflight budget (provider usage remains authoritative)."""
    text = "\n".join(m.get("content", "") for m in messages
                     if isinstance(m, dict) and isinstance(m.get("content"), str))
    try:
        import tiktoken
        count = len(tiktoken.get_encoding("o200k_base").encode(text, disallowed_special=()))
    except Exception:
        # JSON punctuation and numbers tokenize more densely than ordinary words.
        count = sum(max(1, (len(piece) + (2 if piece.isdigit() else 3)) //
                        (3 if piece.isdigit() else 4))
                    for piece in re.findall(r"[A-Za-z]+|[0-9]+|[^\w\s]|[^\x00-\x7f]", text))
    return count + 24 * len(messages) + 64


def pack_ai_tables(value):
    """Represent homogeneous records losslessly with column names stored once."""
    if isinstance(value, dict):
        return {k: pack_ai_tables(v) for k, v in value.items()}
    if isinstance(value, list):
        if len(value) >= 3 and all(isinstance(row, dict) for row in value):
            columns = list(value[0])
            if columns and all(set(row) == set(columns) for row in value):
                packed = {"__phormula_table__": {"columns": columns,
                          "rows": [[pack_ai_tables(row[k]) for k in columns] for row in value]}}
                if len(json.dumps(packed, separators=(",", ":"), default=str)) < len(json.dumps(value, separators=(",", ":"), default=str)):
                    return packed
        return [pack_ai_tables(item) for item in value]
    return value


def packed_ai_messages(system_prompt, payload):
    raw = json.dumps(payload, separators=(",", ":"), default=str)
    packed = json.dumps(pack_ai_tables(payload), separators=(",", ":"), default=str)
    if "__phormula_table__" not in raw and len(packed) + 220 < len(raw):
        system_prompt += ("\nInput encoding: each __phormula_table__ object represents the original list of records; "
                          "pair its columns with each row's values in order. Interpret them as ordinary records, "
                          "including null values. Keep the requested output format unchanged.")
        raw = packed
    return compact_ai_messages([{"role": "system", "content": system_prompt},
                                {"role": "user", "content": raw}])


def groq_request_token_budget():
    return _env_int("GROQ_REQUEST_TOKEN_BUDGET", 8000, 1024, 131072)


def _groq_budget(model, estimated_input, requested, maximum, adaptive_output=False):
    # Default free models have the same 8K TPM threshold. Custom models keep
    # their existing behavior unless an explicit operator budget is set.
    configured = os.getenv("GROQ_REQUEST_TOKEN_BUDGET")
    if not configured and model not in {"openai/gpt-oss-120b", "openai/gpt-oss-20b"}:
        return maximum
    limit = groq_request_token_budget()
    remaining = limit - estimated_input
    # Preserve the requested visible output allowance; only reduce reasoning
    # padding where it fits. An overly large request goes to the next provider.
    minimum = max(256, min(requested, 768) if adaptive_output else requested) if requested is not None else 768
    if remaining < minimum:
        return None
    return min(maximum, remaining)


def _groq_completion(*, validator=None, response_validator=None, cache_scope=None, adaptive_output=False, **kwargs):
    """Cache only identical successful validated completions within one identity."""
    ttl = _env_int("AI_CACHE_TTL_SECONDS", 120, 0, 1800)
    current_scope = capture_ai_scope()
    scope = current_scope if current_scope is not None else cache_scope
    key = _request_cache_key(scope, {**kwargs, "adaptive_output": adaptive_output}, validator is not None, response_validator is not None) if ttl else None
    if not key:
        return _groq_completion_uncached(validator=validator, response_validator=response_validator, adaptive_output=adaptive_output, **kwargs)
    with _cache_lock:
        cached = _cache_read(key)
        if cached is not None:
            future = None
            owner = False
        else:
            future = _ai_inflight.get(key)
            owner = future is None
            if owner:
                future = _ai_inflight[key] = Future()
    if cached is not None:
        try:
            if response_validator is not None:
                response_validator(cached.choices[0].message.content)
            result = deepcopy(cached)
        except Exception:
            with _cache_lock:
                _ai_cache.pop(key, None)
            return _groq_completion(validator=validator, response_validator=response_validator, cache_scope=cache_scope, adaptive_output=adaptive_output, **kwargs)
        _usage_add(cache_hits=1, estimated_input_tokens_saved=estimate_ai_tokens(kwargs.get("messages", [])))
        logger.info("AI identical-request cache hit")
        return result
    if not owner:
        try:
            result = deepcopy(future.result(timeout=_env_int("AI_INFLIGHT_WAIT_SECONDS", 60, 1, 120)))
            if response_validator is not None:
                response_validator(result.choices[0].message.content)
        except FutureTimeout as exc:
            raise ChatbotAIUnavailable("Identical AI request still running; use existing fallback.") from exc
        _usage_add(coalesced_requests=1, estimated_input_tokens_saved=estimate_ai_tokens(kwargs.get("messages", [])))
        return result
    try:
        result = _groq_completion_uncached(validator=validator, response_validator=response_validator, adaptive_output=adaptive_output, **kwargs)
        with _cache_lock:
            _cache_write(key, result, ttl)
        try:
            future.set_result(deepcopy(result))
        except Exception:
            # A successful owner response must not fail because it cannot be copied.
            future.set_exception(ChatbotAIUnavailable("AI response cannot be shared; use existing fallback."))
        return result
    except BaseException as exc:
        future.set_exception(exc)
        raise
    finally:
        with _cache_lock:
            _ai_inflight.pop(key, None)


def _groq_completion_uncached(*, validator=None, response_validator=None, adaptive_output=False, **kwargs):
    """Try Groq primary, Groq backup, then OpenRouter's free router."""
    kwargs.pop("model", None)
    if "messages" in kwargs:
        kwargs["messages"] = compact_ai_messages(kwargs["messages"])
    # Reasoning tokens can consume the very small legacy classifier limits.
    explicit_requested = kwargs.pop("max_tokens", None)
    requested = explicit_requested or 2048
    kwargs["max_tokens"] = max(512, requested + (256 if requested < 1024 else 512))

    # Size-only diagnostics help identify oversized BI requests without logging customer data.
    request_chars = sum(len(m.get("content", "")) for m in kwargs.get("messages", [])
                        if isinstance(m, dict) and isinstance(m.get("content"), str))
    estimated_input = estimate_ai_tokens(kwargs.get("messages", []))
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
                cap = _groq_budget(model, estimated_input, explicit_requested, kwargs["max_tokens"], adaptive_output)
                if cap is None:
                    _usage_add(budget_skips=1)
                    logger.info("AI budget skip: model=%s estimated_input=%s requested_output=%s", model, estimated_input, requested)
                    continue
                try:
                    options = dict(kwargs)
                    options["max_tokens"] = cap
                    if model.startswith("openai/gpt-oss-"):
                        options["extra_body"] = {"reasoning_effort": "low"}
                    _usage_add(provider_attempts=1)
                    response = client.chat.completions.create(model=model, **options)
                    result = _validate_completion(response, options, validator)
                    if response_validator is not None:
                        response_validator(response.choices[0].message.content)
                    return result
                except Exception as exc:
                    _cooldown(model, exc)
                    # Do not log raw exceptions/prompts: these can contain business data.
                    logger.warning("Chatbot Groq model %s failed (%s, input_chars=%s, max_tokens=%s); trying fallback",
                                   model, _failure_details(exc), request_chars, kwargs["max_tokens"])
                    # Both default GPT-OSS models have the same per-request free TPM ceiling.
                    # An explicit oversized request will not fit the second one either.
                    if (getattr(exc, "status_code", None) == 413 and model == "openai/gpt-oss-120b"
                            and _groq_models() == ["openai/gpt-oss-120b", "openai/gpt-oss-20b"]
                            and estimate_ai_tokens(kwargs.get("messages", [])) + kwargs["max_tokens"] > 8000):
                        break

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
                max_retries=0, timeout=_router_timeout(),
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
            _usage_add(provider_attempts=1)
            response = client.chat.completions.create(model=router_model, **options)
            result = _validate_completion(response, options, validator)
            if response_validator is not None:
                response_validator(response.choices[0].message.content)
            return result
        except Exception as exc:
            _cooldown(router_model, exc)
            logger.warning("Chatbot OpenRouter free model failed (%s, input_chars=%s, max_tokens=%s); using local fallback",
                           _failure_details(exc), request_chars, kwargs["max_tokens"])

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
                "Do not include Markdown fences or commentary. Schema: " + json.dumps(schema, separators=(",", ":"))
            )}] + messages
            return _groq_completion(
                messages=messages, temperature=self.temperature,
                response_format={"type": "json_object"},
                max_tokens=1024 if schema.get("title") in {"SuggestedQuestionModel", "FollowupResolutionModel", "CompositeResolutionModel"} else 4096,
                validator=lambda content: self.schema.model_validate_json(content), adaptive_output=True,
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
    def __init__(self, cache_scope=None):
        self.cache_scope = cache_scope
        # Request-scoped flag: a dashboard must not cache an exhausted response.
        self.failed = False

    def create(self, **kwargs):
        try:
            return _groq_completion(cache_scope=self.cache_scope, **kwargs)
        except ChatbotAIUnavailable:
            self.failed = True
            raise


def create_free_chat_client(*, cache_scope=None):
    """Create an explicit free-only client, even when keys are missing."""
    scope = _digest(json.dumps(cache_scope, default=str)) if cache_scope is not None else None
    return SimpleNamespace(chat=SimpleNamespace(completions=_GroqCompletions(scope)))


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

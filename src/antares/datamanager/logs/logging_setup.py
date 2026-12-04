# Copyright (c) 2024, RTE (https://www.rte-france.com)
#
# See AUTHORS.txt
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# SPDX-License-Identifier: MPL-2.0
#
# This file is part of the Antares project.

# File: src/antares/datamanager/logging_setup.py
import functools
import json
import logging
import os
import time

from datetime import datetime
from typing import Any, Callable, TypeVar

from antares.datamanager.core.theme_tags import ExecutionContext, get_theme_for_logging, track_theme

ECS_VERSION = "1.6.0"

F = TypeVar("F", bound=Callable[..., Any])


class ECSJSONFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:  # type: ignore[explicit-override]
        msg = record.getMessage()
        payload: dict[str, Any] = {
            "@timestamp": datetime.utcnow().isoformat() + "Z",
            "ecs.version": ECS_VERSION,
            "log.level": record.levelname,
            "log.logger": record.name,
            "application": "pegase-generator",
            "message": msg,
            "process.pid": os.getpid(),
            "thread.name": getattr(record, "threadName", None),
        }

        # Extra fields passés via `extra={...}`
        extras = {
            k: v
            for k, v in record.__dict__.items()
            if k
            not in (
                "name",
                "msg",
                "args",
                "levelname",
                "levelno",
                "pathname",
                "filename",
                "module",
                "exc_info",
                "exc_text",
                "stack_info",
                "lineno",
                "funcName",
                "created",
                "msecs",
                "relativeCreated",
                "thread",
                "threadName",
                "processName",
                "process",
                "message",
            )
        }
        if extras:
            payload.update(extras)

        # Normalize execution_time_ms to executionTime (in seconds)
        if "execution_time_ms" in payload:
            execution_time_ms = payload.pop("execution_time_ms")
            payload["executionTime"] = round(execution_time_ms / 1000, 3)

        # Normalize study_id to studyId
        if "study_id" in payload:
            payload["studyId"] = payload.pop("study_id")

        # Si une exception est attachée, ajouter les champs d'erreur ECS
        if record.exc_info:
            try:
                # stack trace complète
                payload["error.stack_trace"] = self.formatException(record.exc_info)
                exc_type, exc_value, _ = record.exc_info
                payload["error.type"] = getattr(exc_type, "__name__", str(exc_type))
                payload["error.message"] = str(exc_value)
            except Exception:
                # Ne pas casser le logging si le formatage échoue
                payload.setdefault("error.message", "Could not format exception")

        return json.dumps(payload, default=str, ensure_ascii=False)


@track_theme(ExecutionContext.SETTINGS)
def configure_ecs_logger(level: int = logging.INFO) -> None:
    root = logging.getLogger()
    if root.handlers:
        return
    handler = logging.StreamHandler()
    handler.setFormatter(ECSJSONFormatter())
    root.setLevel(level)
    root.addHandler(handler)


@track_theme(ExecutionContext.SETTINGS)
def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


@track_theme(ExecutionContext.SETTINGS)
def log_execution_time(study_id: str | None = None) -> Callable[[F], F]:
    """
    Decorator to measure and log the execution time of a function.
    Logs the execution time in seconds.

    Args:
        study_id: Optional study ID to include in logs
    """

    def decorator(func: F) -> F:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            logger = get_logger(func.__module__)
            start_time = time.perf_counter()
            try:
                result = func(*args, **kwargs)
                return result
            finally:
                end_time = time.perf_counter()
                execution_time_s = end_time - start_time
                extra = get_theme_for_logging() or {}
                extra.update(
                    {
                        "executionTime": str(round(execution_time_s, 3)),
                        "function_name": func.__name__,
                    }
                )
                if study_id:
                    extra["studyId"] = study_id
                logger.info(f"Function {func.__name__} executed", extra=extra)

        return wrapper  # type: ignore

    return decorator

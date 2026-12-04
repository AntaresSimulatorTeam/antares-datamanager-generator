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

import traceback

from typing import Any

from antares.datamanager.core.theme_tags import (
    ExecutionContext,
    _last_captured_stack,
    get_last_captured_stack,
    track_theme,
)


class EnrichedError:
    """
    Wrapper for enriched error information with executionContext and call stack.
    """

    def __init__(self, exc: Exception):
        self.exception = exc
        self.exc_type = type(exc).__name__
        self.exc_message = str(exc)
        self.theme_stack = get_last_captured_stack()
        self.executionContext = self.theme_stack[-1][0] if self.theme_stack else None
        self.full_traceback = traceback.format_exc()
        # Clear the captured stack after reading it
        _last_captured_stack.set([])

    @track_theme(ExecutionContext.SETTINGS)
    def get_user_message(self) -> str:
        """Get a user-friendly error message with executionContext and simplified call stack."""
        message_parts = []

        # Add executionContext tag if available
        if self.executionContext:
            message_parts.append(f"[{self.executionContext.value}]")

        # Add error message
        message_parts.append(f"{self.exc_type}: {self.exc_message}")

        # Add call stack if available
        if self.theme_stack:
            call_stack = " → ".join(func_name for _, func_name in self.theme_stack)
            message_parts.append(f"Call path: {call_stack}")

        return " | ".join(message_parts)

    @track_theme(ExecutionContext.SETTINGS)
    def get_enriched_logs_data(self) -> dict[str, Any]:
        """Get enriched data for structured logging (ECS format)."""
        data: dict[str, Any] = {
            "error.type": self.exc_type,
            "error.message": self.exc_message,
        }

        # Add executionContext information
        if self.executionContext:
            data["executionContext"] = self.executionContext.value

        # Add call stack information
        if self.theme_stack:
            data["call_stack"] = [
                {"executionContext": executionContext.value, "function": func_name}
                for executionContext, func_name in self.theme_stack
            ]
            data["call_path"] = " → ".join(func_name for _, func_name in self.theme_stack)

        return data


@track_theme(ExecutionContext.SETTINGS)
def handle_error(exc: Exception) -> EnrichedError:
    """
    Handle and enrich an exception with executionContext and call stack information.

    Args:
        exc: The exception to handle

    Returns:
        EnrichedError: Enriched error information

    Usage:
        try:
            some_operation()
        except Exception as e:
            enriched = handle_error(e)
            logger.exception("Error message", extra=enriched.get_enriched_logs_data(, extra=get_theme_for_logging())
            raise HTTPException(status_code=500, detail=enriched.get_user_message())
    """
    return EnrichedError(exc)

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

import functools

from contextvars import ContextVar
from enum import Enum
from typing import Any, Callable, TypeVar

F = TypeVar("F", bound=Callable[..., Any])


class ExecutionContext(Enum):
    """ExecutionContext tags for categorizing generator functions and modules."""

    AREA = "AREA"
    AREA_ME = "AREA_ME"
    LINK = "LINK"
    LINK_ME = "LINK_ME"
    LOAD = "LOAD"
    LOAD_ME = "LOAD_ME"
    THERMAL_CAPACITY = "THERMAL_CAPACITY"
    THERMAL_TECHNICAL_SPECIFIC_PARAMETER = "THERMAL_TECHNICAL_SPECIFIC_PARAMETER"
    THERMAL_TECHNICAL_COMMON_PARAMETER = "THERMAL_TECHNICAL_COMMON_PARAMETER"
    THERMAL_TECHNICAL_MODULATION_PARAMETER = "THERMAL_TECHNICAL_MODULATION_PARAMETER"
    THERMAL_ECONOMIC_PARAMETER = "THERMAL_ECONOMIC_PARAMETER"
    THERMAL_ECONOMIC_COST_PARAMETER = "THERMAL_ECONOMIC_COST_PARAMETER"
    STS = "STS"
    STS_ME = "STS_ME"
    DSR = "DSR"
    DSR_CAPACITY_MODULATION = "DSR_CAPACITY_MODULATION"
    MISC_CAPACITY = "MISC_CAPACITY"
    MISC_LOAD = "MISC_LOAD"
    RES_CAPACITY = "RES_CAPACITY"
    RES_LOAD = "RES_LOAD"
    RES_ZONAL_DISTRIBUTION = "RES_ZONAL_DISTRIBUTION"
    RES_TECHNOLOGY_DISTRIBUTION = "RES_TECHNOLOGY_DISTRIBUTION"
    HYDRO_SERIES = "HYDRO_SERIES"
    HYDRO_TECHNICAL_PARAMETERS = "HYDRO_TECHNICAL_PARAMETERS"
    HYDRO_ALLOCATION = "HYDRO_ALLOCATION"
    HYDRO_PARAMETERS = "HYDRO_PARAMETERS"
    HYDRO_PSP_SERIES = "HYDRO_PSP_SERIES"
    HYDRO_PSP_TECHNICAL_PARAMETERS = "HYDRO_PSP_TECHNICAL_PARAMETERS"
    HYDRO_CAPACITY_ME = "HYDRO_CAPACITY_ME"
    HYDRO_PARAMETERS_ME = "HYDRO_PARAMETERS_ME"
    HYDRO_RESERVOIR_LEVELS_ME = "HYDRO_RESERVOIR_LEVELS_ME"
    HYDRO_TIME_SERIES_ME = "HYDRO_TIME_SERIES_ME"
    HYDRO_WATER_VALUES_ME = "HYDRO_WATER_VALUES_ME"
    NUCLEAR_FR_MODULATION = "NUCLEAR_FR_MODULATION"
    NUCLEAR_FR_TALON = "NUCLEAR_FR_TALON"
    NUCLEAR_FR_TS_ERP = "NUCLEAR_FR_TS_ERP"
    NUCLEAR_FR_TS_LONG_TERM = "NUCLEAR_FR_TS_LONG_TERM"
    NUCLEAR_FR_TS_SMR = "NUCLEAR_FR_TS_SMR"
    SETTINGS = "SETTINGS"
    ADEQUACY_PATCH = "ADEQUACY_PATCH"
    FLOWBASED = "FLOWBASED"
    SCENARIO_BUILDER = "SCENARIO_BUILDER"
    P2G_CAPACITY_COST = "P2G_CAPACITY_COST"
    P2G_MARKET_MODULATION = "P2G_MARKET_MODULATION"
    CONSTRAINT_ME = "CONSTRAINT_ME"
    EFFICIENCY_ME = "EFFICIENCY_ME"
    THERMAL_CAPACITY_ME = "THERMAL_CAPACITY_ME"


# ContextVar to track current executionContext and call stack
_theme_stack: ContextVar[list[tuple[ExecutionContext, str]] | None] = ContextVar("theme_stack", default=None)
_last_captured_stack: ContextVar[list[tuple[ExecutionContext, str]] | None] = ContextVar(
    "last_captured_stack", default=None
)
_study_id: ContextVar[str | None] = ContextVar("study_id", default=None)


def get_current_theme() -> ExecutionContext | None:
    """Get the current executionContext from the context stack."""
    stack = _theme_stack.get()
    return stack[-1][0] if stack else None


def get_current_theme_stack() -> list[tuple[ExecutionContext, str]]:
    """Get the current executionContext and function call stack."""
    stack = _theme_stack.get()
    return stack.copy() if stack else []


def get_last_captured_stack() -> list[tuple[ExecutionContext, str]]:
    """Get the last captured stack before an exception."""
    stack = _last_captured_stack.get()
    return stack.copy() if stack else []


def get_theme_for_logging() -> dict[str, str] | None:
    """Get the current executionContext and studyId as a dict for logging extra field."""
    result: dict[str, str] = {}
    executionContext = get_current_theme()
    if executionContext:
        result["executionContext"] = executionContext.value
    study_id = get_study_id()
    if study_id:
        result["studyId"] = study_id
    return result if result else None


def set_study_id(study_id: str | None) -> None:
    """Set the current study ID in the context."""
    _study_id.set(study_id)


def get_study_id() -> str | None:
    """Get the current study ID from the context."""
    return _study_id.get()


def track_theme(executionContext: ExecutionContext) -> Callable[[F], F]:
    """
    Decorator to track the executionContext and function name in the call stack.

    Usage:
        @track_theme(ExecutionContext.LINK)
        def generate_link_capacity_df(link_data):
            ...
    """

    def decorator(func: F) -> F:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            # Create a new list (copy) to avoid modifying the shared default
            current_stack = _theme_stack.get()
            stack = current_stack.copy() if current_stack else []
            stack.append((executionContext, func.__name__))
            token = _theme_stack.set(stack)
            try:
                return func(*args, **kwargs)
            except Exception:
                # Capture the full stack at the time of exception if not already captured
                # Only the innermost exception should capture it (don't overwrite if already set)
                if not _last_captured_stack.get():
                    _last_captured_stack.set(stack)
                raise
            finally:
                # Reset to the previous stack
                _theme_stack.reset(token)

        return wrapper  # type: ignore[return-value]

    return decorator

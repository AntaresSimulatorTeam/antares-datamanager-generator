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

import time

from pathlib import Path
from typing import Any, Optional, Set

import numpy as np
import pandas as pd

from antares.craft import HydroAllocation, HydroPropertiesUpdate
from antares.datamanager.core.settings import settings
from antares.datamanager.core.theme_tags import ExecutionContext, get_theme_for_logging, track_theme
from antares.datamanager.logs.logging_setup import get_logger

logger = get_logger(__name__)

# Default value for maxpower series (columns 2 and 4 in the study file, but columns 1 and 3 here)
DEFAULT_MAXPOWER_VALUE = 24
EXPECTED_HOURS = 8760
EXPECTED_DAYS = 365
PSP_VIRTUAL_AREA_ID_PREFIX = "w_hydro"


@track_theme(ExecutionContext.HYDRO_PARAMETERS)
def generate_hydro(
    area_obj: Any,
    hydro: dict[str, Any],
    used_files: Optional[Set[Path]] = None,
    *,
    area_name: Optional[str] = None,
    is_psp: bool = False,
) -> None:
    """Apply a hydro (or PSP) data block to `area_obj`.

    `area_name` is used to parse the columns since they are named after the real area
    and not virtual even for psp
    """
    start_time = time.time()

    df_default = pd.DataFrame(np.ones((2, 101), dtype=int))
    area_obj.hydro.set_credits_modulation(df_default)
    ones = np.ones(EXPECTED_HOURS, dtype=int)
    data_inflow = np.column_stack([ones])
    df_inflow_default = pd.DataFrame(data_inflow)
    area_obj.hydro.set_inflow_pattern(df_inflow_default)

    if not hydro:
        df_reservoir_default = pd.DataFrame(
            {0: np.zeros(EXPECTED_DAYS), 1: np.full(EXPECTED_DAYS, 0.5), 2: np.ones(EXPECTED_DAYS)}
        )
        area_obj.hydro.set_reservoir(df_reservoir_default)
        return

    resolved_area_name = area_name or area_obj.name
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "generate_hydro"})
    logger.info(f"Generating hydro for area: {resolved_area_name}", extra=extra)

    # "properties"/"series" might be null if only psp is linked
    properties = hydro.get("properties") or {}
    if isinstance(properties, list):
        properties = properties[0] if properties else {}

    series_list = hydro.get("series") or []

    # Update properties
    # Mapping intra_daily_modulation from input JSON's inter_daily_modulation
    properties_to_update = properties.copy()
    if "inter_daily_modulation" in properties:
        properties_to_update["intra_daily_modulation"] = properties_to_update.pop("inter_daily_modulation")

    # allocation and series are not fields in HydroPropertiesUpdate
    if "allocation" in properties_to_update:
        properties_to_update.pop("allocation")
    if "series" in properties_to_update:
        properties_to_update.pop("series")

    # HydroPropertiesUpdate can be instantiated with **properties_to_update
    hydro_props_update = HydroPropertiesUpdate(**properties_to_update)
    area_obj.hydro.update_properties(hydro_props_update)

    # Set allocation
    allocation_data = hydro.get("allocation")
    if not allocation_data:
        allocation_data = properties.get("allocation", {})

    if allocation_data:
        set_hydro_allocation(area_obj, allocation_data)

    # Set series
    base_dir = _resolve_hydro_base_directory()
    for series_file in series_list:
        file_path = base_dir / series_file
        if used_files is not None:
            used_files.add(file_path)
        if not file_path.exists():
            raise FileNotFoundError(f"ERROR: file {file_path} doesn't exist")

        df = pd.read_feather(file_path)

        if "_mod" in series_file:
            area_obj.hydro.set_mod_series(df)
        elif "_ror" in series_file:
            area_obj.hydro.set_ror_series(df)
        elif "_mingen" in series_file:
            area_obj.hydro.set_mingen(df)
        elif "_reservoir" in series_file:
            area_obj.hydro.set_reservoir(df)
        elif "_maxpower" in series_file:
            # maxpower series should have 4 columns:
            # Col 0: _generating max power from arrow file
            # Col 1: DEFAULT_MAXPOWER_VALUE (24)
            # Col 2: _pumping max power (0 for regular hydro, extracted from the arrow file for PSP)
            # Col 3: DEFAULT_MAXPOWER_VALUE (24)
            generating, pumping = _extract_generating_and_pumping(df, resolved_area_name, is_psp)
            maxpower_df = pd.DataFrame()
            maxpower_df["0"] = generating
            maxpower_df["1"] = DEFAULT_MAXPOWER_VALUE
            maxpower_df["2"] = pumping
            maxpower_df["3"] = DEFAULT_MAXPOWER_VALUE
            area_obj.hydro.set_maxpower(maxpower_df)

    if not any("_reservoir" in series_file for series_file in series_list):
        df_reservoir_default = pd.DataFrame(
            {0: np.zeros(EXPECTED_DAYS), 1: np.full(EXPECTED_DAYS, 0.5), 2: np.ones(EXPECTED_DAYS)}
        )
        area_obj.hydro.set_reservoir(df_reservoir_default)

    execution_time_s = time.time() - start_time
    extra = get_theme_for_logging() or {}
    extra.update({"executionTime": str(round(execution_time_s, 3)), "methodName": "generate_hydro"})
    logger.info(
        f"Hydro generation completed for area {resolved_area_name}",
        extra=extra,
    )


@track_theme(ExecutionContext.HYDRO_SERIES)
def _extract_generating_and_pumping(df: pd.DataFrame, area_name: str, is_psp: bool) -> tuple[pd.Series, pd.Series]:
    logger.info(
        f"Extracting generating and pumping for area {area_name}. "
        f"is_psp={is_psp}, shape={df.shape}, "
        f"columns={df.columns.tolist()}",
        extra=get_theme_for_logging(),
    )

    # Handle empty DataFrames
    if df.shape[1] == 0:
        logger.warning(
            f"No columns found for area {area_name}. Returning zero generating and pumping series.",
            extra=get_theme_for_logging(),
        )
        zeros = pd.Series(0.0, index=df.index)
        return zeros, zeros.copy()

    if not is_psp:
        # We assume the input df has only 1 column.
        # If it has more, we only use the first one.
        return df.iloc[:, 0], pd.Series(0, index=df.index)

    generating_col = f"{area_name.lower()}_generating"
    pumping_col = f"{area_name.lower()}_pumping"

    columns_lower = {str(col).lower(): col for col in df.columns}

    if generating_col in columns_lower and pumping_col in columns_lower:
        return (df[columns_lower[generating_col]], df[columns_lower[pumping_col]])

    # Fallback if retrieval by name didn't work
    if df.shape[1] >= 2:
        logger.warning(
            f"Expected columns '{generating_col}' and '{pumping_col}' "
            f"not found for area {area_name}. Using the first two columns.",
            extra=get_theme_for_logging(),
        )
        return df.iloc[:, 0], df.iloc[:, 1]

    # PSP DataFrame with only one column
    logger.warning(
        f"PSP data for area {area_name} contains only one column. "
        f"Returning the first column as generating and zero as pumping.",
        extra=get_theme_for_logging(),
    )

    return df.iloc[:, 0], pd.Series(0.0, index=df.index)


@track_theme(ExecutionContext.HYDRO_ALLOCATION)
def set_hydro_allocation(area_obj: Any, allocation_data: dict[str, float]) -> None:
    # Antares includes the current area automatically.
    current_area_id = area_obj.name.lower()
    unique_allocations = {}
    for target_area, coefficient in allocation_data.items():
        target_area_lower = target_area.lower()
        if target_area_lower != current_area_id:
            unique_allocations[target_area_lower] = HydroAllocation(area_id=target_area_lower, coefficient=coefficient)
    area_obj.hydro.set_allocation(list(unique_allocations.values()))
    _remove_psp_virtual_areas_from_allocation(area_obj.hydro)


def _remove_psp_virtual_areas_from_allocation(hydro: Any) -> None:
    # antares-craft always writes the current area in its allocation and exposes no public API to remove it
    allocations = [
        allocation for allocation in hydro.allocation if not allocation.area_id.startswith(PSP_VIRTUAL_AREA_ID_PREFIX)
    ]
    if len(allocations) == len(hydro.allocation):
        return
    save_allocation_ini = getattr(getattr(hydro, "_service", None), "save_allocation_ini", None)
    if save_allocation_ini is not None:  # local studies only
        content = {allocation.area_id: allocation.coefficient for allocation in allocations}
        save_allocation_ini({"[allocation]": content}, hydro.area_id)
    hydro._allocation = allocations


@track_theme(ExecutionContext.HYDRO_PARAMETERS)
def _resolve_hydro_base_directory() -> Path:
    return settings.hydro_ts_directory

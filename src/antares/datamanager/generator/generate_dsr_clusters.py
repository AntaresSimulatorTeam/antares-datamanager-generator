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
from __future__ import annotations

import time

from pathlib import Path
from typing import Any, Dict, Optional, Set

import numpy as np
import pandas as pd

from antares.craft import (
    BindingConstraintFrequency,
    BindingConstraintOperator,
    BindingConstraintProperties,
    ClusterData,
    ConstraintTerm,
    Month,
    ThermalClusterProperties,
)
from antares.craft.model.area import Area
from antares.craft.model.study import Study
from antares.craft.tools.contents_tool import transform_name_to_id
from antares.datamanager.core.settings import settings
from antares.datamanager.core.theme_tags import ExecutionContext, get_theme_for_logging, track_theme
from antares.datamanager.logs.logging_setup import configure_ecs_logger, get_logger
from antares.datamanager.utils.season_utils import SeasonManager

configure_ecs_logger()
logger = get_logger(__name__)


@track_theme(ExecutionContext.DSR)
def generate_dsr_clusters(
    study: Study,
    area_obj: Area,
    dsr: Dict[str, Any],
    first_month: Optional[Month] = None,
    used_files: Optional[Set[Path]] = None,
) -> None:
    """
    Generates thermal clusters for DSR (Demand Side Response) based on provided area and DSR data.
    """
    start_time = time.time()
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "generate_dsr_clusters"})
    logger.info(f"Generating DSR clusters for area: {area_obj.name}", extra=extra)

    # DSR as Thermals
    base_dir = generator_dsr_modulation_directory()
    cluster_series = {}

    # 1. Collect all series to find the global max for this zone
    for cluster_name, values in dsr.items():
        cluster_modulation = values.get("modulation", [])
        if not cluster_modulation:
            cluster_series[cluster_name] = pd.Series(np.ones(8760))
            continue

        cm_file = next((f for f in cluster_modulation if "cm_" in f.lower()), None)
        if cm_file:
            cm_path = base_dir / cm_file
            if used_files is not None:
                used_files.add(cm_path)
            if cm_path.exists():
                df_cm = pd.read_feather(cm_path)
                series = df_cm.iloc[:, 0]
                cluster_series[cluster_name] = series
            else:
                extra = get_theme_for_logging() or {}
                extra.update({"methodName": "generate_dsr_clusters"})
                logger.warning(f"DSR CM file '{cm_file}' not found at {cm_path}", extra=extra)

    # 2. Create clusters with normalized modulation
    for cluster_name, values in dsr.items():
        extra = get_theme_for_logging() or {}
        extra.update({"methodName": "generate_dsr_clusters"})
        logger.info(f"Creating dsr cluster: {cluster_name}", extra=extra)

        cluster_series_data: Optional[pd.Series[Any]] = cluster_series.get(cluster_name)
        modulation_matrix = create_dsr_modulation_matrix_from_series(cluster_series_data)

        create_dsr_cluster(area_obj, cluster_name, values, modulation_matrix, first_month)
        # 3. Generate coupling constraints
        generate_dsr_binding_constraints(study, area_obj.name, cluster_name, dsr, cluster_series_data)

    execution_time_s = time.time() - start_time
    extra = get_theme_for_logging() or {}
    extra.update({"executionTime": str(round(execution_time_s, 3)), "methodName": "generate_dsr_clusters"})
    logger.info(
        f"DSR clusters generation completed for area {area_obj.name}",
        extra=extra,
    )


@track_theme(ExecutionContext.DSR_CAPACITY_MODULATION)
def create_dsr_modulation_matrix_from_series(series: "pd.Series[Any] | None") -> pd.DataFrame:
    """
    Returns a 4-column DataFrame without column names:
        [1, 1, capacity_modulation, 0]

    If series is None:
        returns 8760 rows of [1, 1, 1, 0]
    """
    if series is None:
        extra = get_theme_for_logging() or {}
        extra.update({"methodName": "create_dsr_modulation_matrix_from_series"})
        logger.info(
            "DSR modulation series is None, skipping dsr modulation matrix generation.",
            extra=extra,
        )
        data = np.tile([1, 1, 1, 0], (8760, 1))
        return pd.DataFrame(data)

    df = pd.DataFrame([[1, 1, cm, 0] for cm in series.round(3)])
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "create_dsr_modulation_matrix_from_series"})
    logger.info(
        f"Final dsr modulation matrix shape: {df.shape}",
        extra=extra,
    )
    return df


def _build_dsr_constraint_names(area_name: str, cluster_name: str) -> tuple[str, str]:
    # bc_term_name is expected to be {area_name}_{cluster_name} : BE_DSR_1
    # bc_name is expected to be {cluster_name}_{area_name}_stock : DSR_tertiaire_BE_stock
    cluster_name_raw = cluster_name.split("_", 1)[1]
    bc_term_name = f"{area_name}_{cluster_name_raw}"
    bc_name = f"{cluster_name_raw}_{area_name}_stock"
    return bc_name, bc_term_name


def _create_dsr_binding_constraints(
    study: Study, area_name: str, cluster_name: str, less_term_matrix: pd.DataFrame
) -> None:
    """Create the constraint with craft IDs while preserving its display name."""
    if less_term_matrix.empty:
        return

    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "_create_dsr_binding_constraints"})
    logger.info(
        f"DSR constraints generated for {area_name}: {cluster_name}",
        extra=extra,
    )
    bc_name, bc_term_name = _build_dsr_constraint_names(area_name, cluster_name)

    properties = BindingConstraintProperties(
        enabled=True,
        time_step=BindingConstraintFrequency.DAILY,
        operator=BindingConstraintOperator.LESS,
    )
    terms = [
        ConstraintTerm(
            data=ClusterData(area=transform_name_to_id(area_name), cluster=transform_name_to_id(bc_term_name)),
            weight=1,
            offset=0,
        )
    ]

    # The matrix should be a single column DataFrame for the binding constraint
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "_create_dsr_binding_constraints"})
    logger.debug(
        f"Generated less term matrix for {bc_name}: {less_term_matrix.shape}",
        extra=extra,
    )

    study.create_binding_constraint(
        name=bc_name,
        properties=properties,
        terms=terms,
        less_term_matrix=less_term_matrix,
    )

    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "_create_dsr_binding_constraints"})
    logger.info(
        f"Created binding constraint {bc_name} for area {area_name}",
        extra=extra,
    )


@track_theme(ExecutionContext.DSR)
def generate_dsr_binding_constraints(
    study: Study,
    area_name: str,
    cluster_name: str,
    dsr_data: Dict[str, Any],
    cluster_series_data: Optional[pd.Series[Any]],
) -> None:
    """
    Calculates coupling constraints for each DSR cluster.

    Rules:
    1. For each day, calculate the mean of hourly values per column (capacity modulation).
    2. Coefficient per DSR node: coefficient = 24 * max_hour_per_day / nb_hour_per_day.
    3. Multiply daily mean by the coefficient.
    4. The result is a 366-day matrix.

    """

    data = dsr_data.get(cluster_name, {}).get("data", {})
    max_hour_per_day = data.get("max_hour_per_day", 1)
    nb_hour_per_day = data.get("nb_hour_per_day", 1)
    capacity = data.get("capacity", 1)
    binding_constraint = data.get("binding_constraint")

    coefficient = 24 * max_hour_per_day / nb_hour_per_day
    volume_no_modulation = capacity * coefficient

    if binding_constraint is True and cluster_series_data is not None:
        daily_mean = cluster_series_data.groupby(cluster_series_data.index // 24).mean()
        less_term_matrix = (volume_no_modulation * daily_mean).to_frame(name=cluster_name)
    else:
        less_term_matrix = pd.DataFrame({cluster_name: [volume_no_modulation] * 365})

    # Antares always expects 366 rows for bc_daily
    if len(less_term_matrix) == 365:
        less_term_matrix = pd.concat(
            [less_term_matrix, pd.DataFrame([[0] * less_term_matrix.shape[1]], columns=less_term_matrix.columns)],
            ignore_index=True,
        )
    _create_dsr_binding_constraints(study, area_name, cluster_name, less_term_matrix)
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "generate_dsr_binding_constraints"})
    logger.info(
        f"Generated coupling constraints matrix with shape {less_term_matrix.shape}",
        extra=extra,
    )


@track_theme(ExecutionContext.DSR)
def create_dsr_cluster(
    area_obj: Area,
    cluster_name: str,
    cluster_values: Dict[str, Any],
    modulation_matrix: pd.DataFrame,
    first_month: Optional[Month] = None,
) -> None:
    """
    Creates a DSR cluster, generates its prepro matrix, and sets it.
    """
    cluster_properties = ThermalClusterProperties(**cluster_values.get("properties", {}))

    # If cluster_properties doesn't expose attributes (e.g., patched as dict in tests),
    if not hasattr(cluster_properties, "unit_count"):
        area_obj.create_thermal_cluster(cluster_name, cluster_properties)
        return

    cluster_data = cluster_values.get("data", {})
    prepro_matrix = create_dsr_prepro_data_matrix(cluster_data, first_month=first_month)

    thermal_cluster = area_obj.create_thermal_cluster(cluster_name, cluster_properties)
    thermal_cluster.set_prepro_data(prepro_matrix)
    thermal_cluster.set_prepro_modulation(modulation_matrix)


@track_theme(ExecutionContext.DSR_CAPACITY_MODULATION)
def generator_dsr_modulation_directory() -> Path:
    return settings.dsr_modulation_directory


@track_theme(ExecutionContext.DSR_CAPACITY_MODULATION)
def create_dsr_prepro_data_matrix(data: Dict[str, Any], first_month: Optional[Month] = None) -> pd.DataFrame:
    """
    Generates a data matrix for preprocessed DSR values.

    This function computes a 365x6 pandas DataFrame based on provided data and default
    values for missing data. If no data input is provided,
    it returns a default 365x6 matrix initialized with predefined constant values.

    Parameters:
    data: Dict[str, Any]
        A dictionary of input data containing parameters like durations and monthly rates.
        Mandatory keys include:
            - "fo_duration" (int): The constant duration for the first operation.
            - "fo_monthly_rate" (List[float]): Per-month rate for the first operation (12 values).
            If these keys are not provided, default values are used.
    unit_count: int
        The number of units in the cluster.
    first_month: Optional[Month]
        The first month of the study.

    Returns:
    pd.DataFrame
        A pandas DataFrame with shape (365, 6). Columns represent the following:
            - fo_duration_daily: Daily duration for the first operation.
            - po_duration: default: 1.
            - fo_rate_daily: Daily rate for the first operation, derived from monthly rates.
            - po_rate: default: 0
            - npo_min: default: 0.
            - npo_max: default: 0.
    """
    # If no data is provided  return the default 365x6 matrix
    if not data:
        # fo_duration, po_duration, fo_rate, po_rate, npo_min, npo_max
        return pd.DataFrame([[1, 1, 0, 0, 0, 0]] * 365)

    fo_duration_const = data.get("fo_duration", 1)
    fo_monthly_rate = data.get("fo_monthly_rate", [])

    if not fo_monthly_rate:
        extra = get_theme_for_logging() or {}
        extra.update({"methodName": "create_dsr_prepro_data_matrix"})
        logger.info(
            "fo_monthly_rate area empty skipping modulation matrix generation.",
            extra=extra,
        )
        return pd.DataFrame()

    if len(fo_monthly_rate) != 12:
        raise ValueError("fo_monthly_rate must have 12 values")

    season_manager = SeasonManager(first_month)
    month_order = season_manager.get_month_order()
    days_in_month = season_manager.get_days_per_month()

    # Build 365-day arrays directly
    fo_rate_daily = []

    for i in range(12):
        month_idx_in_data = month_order[i] - 1
        for _ in range(days_in_month[i]):
            fo_rate_daily.append(fo_monthly_rate[month_idx_in_data])

    # Constant daily durations
    fo_duration_daily = np.full(365, fo_duration_const)
    po_duration = np.full(365, 1)
    po_rate = np.zeros(365)
    npo_min = np.zeros(365)
    npo_max = np.zeros(365)

    df = pd.DataFrame(
        list(
            zip(
                fo_duration_daily,
                po_duration,
                fo_rate_daily,
                po_rate,
                npo_min,
                npo_max,
            )
        )
    )

    return df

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

"""
Integration test demonstrating error enrichment with HVDC example from the issue.
"""

import pytest

from antares.datamanager.core.error_context import handle_error
from antares.datamanager.core.theme_tags import ExecutionContext, _last_captured_stack, track_theme


def test_hvdc_error_simulation():
    """
    Simulate the HVDC error from the original issue to verify enrichment works correctly.
    Original error: '<=' not supported between instances of 'NoneType'
    Original stack: generate_study → add_links_to_study → generate_link_capacity_df → _generate_hvdc_ts
    """
    _last_captured_stack.set([])  # Reset captured stack

    @track_theme(ExecutionContext.SETTINGS)
    def generate_study(study_id: str):
        """Simulates the main generate_study function."""
        return add_links_to_study(study_id)

    @track_theme(ExecutionContext.LINK)
    def add_links_to_study(study_id: str):
        """Simulates adding links to study."""
        return generate_link_capacity_df({"hvdcnbdirect": None, "hvdcnbindirect": None})

    @track_theme(ExecutionContext.LINK)
    def generate_link_capacity_df(link_data: dict):
        """Simulates generating link capacity - where the error occurs."""
        return _generate_hvdc_ts(link_data)

    @track_theme(ExecutionContext.LINK)
    def _generate_hvdc_ts(link_data_lower: dict):
        """Simulates HVDC timeseries generation - where the actual error is raised."""
        # Simulating the error from np.minimum with None values
        _hvdc_nb = min(
            link_data_lower.get("hvdcnbdirect", 1),
            link_data_lower.get("hvdcnbindirect", 1),
        )
        # This line would cause: TypeError: '<=' not supported between instances of 'NoneType'
        # because both values are None, causing min() to fail

    # Test that error is raised with proper enrichment
    with pytest.raises(TypeError):
        try:
            generate_study("529")
        except Exception as e:
            enriched = handle_error(e)

            # Verify executionContext is set to LINK (the domain where error occurred)
            assert enriched.executionContext == ExecutionContext.LINK
            assert enriched.exc_type == "TypeError"

            # Verify call stack is properly traced
            user_message = enriched.get_user_message()
            assert "[LINK]" in user_message
            assert "generate_study → add_links_to_study → generate_link_capacity_df → _generate_hvdc_ts" in user_message

            # Verify enriched logs data contains call stack
            logs_data = enriched.get_enriched_logs_data()
            assert logs_data["executionContext"] == "LINK"
            assert len(logs_data["call_stack"]) == 4
            assert (
                logs_data["call_path"]
                == "generate_study → add_links_to_study → generate_link_capacity_df → _generate_hvdc_ts"
            )

            # Print what the user would see
            print(f"\nEnriched Error Message:\n{user_message}")
            print(f"\nEnriched Logs Data:\n{logs_data}")

            raise


def test_thermal_error_enrichment():
    """Test error enrichment for thermal-related errors."""
    _last_captured_stack.set([])

    @track_theme(ExecutionContext.THERMAL_CAPACITY)
    def process_thermal_cluster(cluster_name: str):
        """Process a thermal cluster."""
        return calculate_thermal_parameters(cluster_name)

    @track_theme(ExecutionContext.THERMAL_ECONOMIC_COST_PARAMETER)
    def calculate_thermal_parameters(cluster_name: str):
        """Calculate thermal economic parameters."""
        raise ValueError(f"Invalid thermal data for cluster {cluster_name}: missing fuel cost")

    with pytest.raises(ValueError) as _exc_info:
        try:
            process_thermal_cluster("FR_THERMAL_01")
        except Exception as e:
            enriched = handle_error(e)

            # Verify executionContext reflects the error location
            assert enriched.executionContext == ExecutionContext.THERMAL_ECONOMIC_COST_PARAMETER
            user_message = enriched.get_user_message()
            assert "[THERMAL_ECONOMIC_COST_PARAMETER]" in user_message
            assert "Invalid thermal data" in user_message

            raise

    print(f"\nThermal Error Message:\n{enriched.get_user_message()}")

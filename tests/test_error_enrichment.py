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

import pytest

from antares.datamanager.core.error_context import EnrichedError, handle_error
from antares.datamanager.core.theme_tags import Theme, get_current_theme, get_current_theme_stack, track_theme


class TestThemeTags:
    """Test theme tagging and tracking functionality."""

    def test_get_current_theme_no_stack(self):
        """Test that get_current_theme returns None when no theme is set."""
        assert get_current_theme() is None

    def test_track_theme_decorator_single_level(self):
        """Test that track_theme decorator properly sets and removes theme."""

        @track_theme(Theme.LINK)
        def sample_function():
            return get_current_theme()

        theme = sample_function()
        assert theme == Theme.LINK
        assert get_current_theme() is None  # Theme should be cleared after function

    def test_track_theme_decorator_nested(self):
        """Test that track_theme decorator properly handles nested calls."""

        @track_theme(Theme.AREA)
        def outer_function():
            assert get_current_theme() == Theme.AREA
            return inner_function()

        @track_theme(Theme.LINK)
        def inner_function():
            theme = get_current_theme()
            stack = get_current_theme_stack()
            return theme, stack

        theme, stack = outer_function()
        assert theme == Theme.LINK
        assert len(stack) == 2
        assert stack[0] == (Theme.AREA, "outer_function")
        assert stack[1] == (Theme.LINK, "inner_function")

    def test_track_theme_decorator_clears_on_exception(self):
        """Test that track_theme decorator properly clears theme even on exception."""

        @track_theme(Theme.THERMAL_CAPACITY)
        def failing_function():
            raise ValueError("Test error")

        with pytest.raises(ValueError):
            failing_function()

        assert get_current_theme() is None


class TestEnrichedError:
    """Test error enrichment functionality."""

    def test_enriched_error_basic(self):
        """Test basic error enrichment without theme."""
        from antares.datamanager.core.theme_tags import _last_captured_stack
        _last_captured_stack.set([])  # Reset captured stack
        
        exc = ValueError("Test error")
        enriched = EnrichedError(exc)

        assert enriched.exc_type == "ValueError"
        assert enriched.exc_message == "Test error"
        assert enriched.theme is None
        assert enriched.theme_stack == []

    def test_enriched_error_with_theme(self):
        """Test error enrichment with theme."""

        @track_theme(Theme.LINK)
        def failing_operation():
            raise TypeError("'<=' not supported between instances of 'NoneType'")

        try:
            failing_operation()
        except TypeError as e:
            enriched = EnrichedError(e)

            assert enriched.exc_type == "TypeError"
            assert "'<=' not supported between instances of 'NoneType'" in enriched.exc_message
            assert enriched.theme == Theme.LINK
            assert len(enriched.theme_stack) == 1

    def test_enriched_error_user_message(self):
        """Test that user-friendly message includes theme and call path."""

        @track_theme(Theme.LINK)
        def operation_link():
            raise ValueError("Missing required parameter")

        try:
            operation_link()
        except ValueError as e:
            enriched = EnrichedError(e)
            user_message = enriched.get_user_message()

            assert "[LINK]" in user_message
            assert "ValueError" in user_message
            assert "Missing required parameter" in user_message
            assert "operation_link" in user_message

    def test_enriched_error_nested_theme_message(self):
        """Test that nested theme calls are reflected in call stack message."""

        @track_theme(Theme.AREA)
        def area_operation():
            return link_operation()

        @track_theme(Theme.LINK)
        def link_operation():
            raise RuntimeError("Connection failed")

        try:
            area_operation()
        except RuntimeError as e:
            enriched = EnrichedError(e)
            user_message = enriched.get_user_message()

            assert "[LINK]" in user_message
            assert "RuntimeError" in user_message
            assert "area_operation → link_operation" in user_message

    def test_enriched_logs_data_with_theme(self):
        """Test that enriched logs data includes theme information."""

        @track_theme(Theme.THERMAL_CAPACITY)
        def thermal_operation():
            raise KeyError("Invalid thermal data")

        try:
            thermal_operation()
        except KeyError as e:
            enriched = EnrichedError(e)
            logs_data = enriched.get_enriched_logs_data()

            assert logs_data["error.type"] == "KeyError"
            assert logs_data["theme"] == "THERMAL_CAPACITY"
            assert "call_stack" in logs_data
            assert "call_path" in logs_data
            assert logs_data["call_path"] == "thermal_operation"

    def test_handle_error_function(self):
        """Test handle_error convenience function."""

        @track_theme(Theme.DSR)
        def dsr_operation():
            raise ValueError("DSR configuration error")

        try:
            dsr_operation()
        except ValueError as e:
            enriched = handle_error(e)

            assert enriched.theme == Theme.DSR
            assert enriched.exc_type == "ValueError"
            assert "[DSR]" in enriched.get_user_message()

import numpy as np
import pytest

from app.services import area_irrigated_fields as fields


@pytest.mark.parametrize("pattern,expected", [("rings", True), ("rows", False), ("disk", False)])
def test_pivot_tracks_require_repeated_concentric_arcs(pattern, expected):
    y, x = np.mgrid[-90:91, -90:91]
    radius = np.hypot(x, y) / 80
    if pattern == "rings":
        light = 0.3 + 0.07 * np.cos(radius * 12 * np.pi)
    elif pattern == "rows":
        light = 0.3 + 0.07 * np.cos(x * np.pi / 8)
    else:
        light = np.where(radius < 1, 0.3, 0.5)
    assert bool(fields._has_tracks(light, radius)) == expected

import numpy as np
import pytest

from app.services import area_irrigated_fields as fields


@pytest.mark.parametrize(
    "pattern,expected", [("rings", True), ("rows", False), ("disk", False)]
)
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


@pytest.mark.parametrize("transpose", [True, False])
def test_strip_interior_recovers_gap_and_excludes_side_spur(transpose):
    strips = np.zeros((60, 160), bool)
    strips[20:40, 10:150] = True
    strips[24:34, 60:75] = False
    strips[15:20, 80:100] = True
    inside = np.ones_like(strips)
    inside[:, :15] = False
    if transpose:
        strips, inside = strips.T, inside.T
    core, margin = fields._strip_interior(strips, inside, 10)
    assert not (core & ~inside).any()
    if transpose:
        core, margin = core.T, margin.T
    assert core[28, 65]
    assert margin[17, 90] and not core[17, 90]


def test_compact_field_is_not_extended():
    strips = np.zeros((70, 70), bool)
    strips[10:60, 10:60] = True
    core, margin = fields._strip_interior(strips, np.ones_like(strips), 10)
    assert not core.any() and not margin.any()


@pytest.mark.parametrize(
    "scene", ["pasture", "cluster", "rows", "bare", "low", "no_conflict"]
)
def test_scattered_crowns_require_open_field_and_conflicting_canopy(scene):
    inside = np.ones((30, 30), bool)
    image = np.full((90, 90, 3), 145, dtype=np.uint8)
    if scene != "bare":
        spacing = 7 if scene == "cluster" else 22
        for y in range(5, 5 + 4 * spacing, spacing):
            for x in range(5, 5 + 4 * spacing, spacing):
                image[y : y + 3, x : x + 3] = 45
    aux = {
        "field_rgb": image,
        "lum": np.full(inside.size, 0.5),
        "exg": np.zeros(inside.size),
        "row_periodicity": np.full(inside.size, 0.03 if scene == "rows" else 0.005),
        "chm_mean": np.full(inside.size, 0 if scene == "low" else 7),
    }
    forest = np.full(inside.shape, 0.1 if scene == "no_conflict" else 0.65)
    result = fields.scattered_tree_pasture(aux, inside, 10, forest)
    assert bool(result.any()) == (scene == "pasture")


@pytest.mark.parametrize("mode", ["weak_rows", "smooth", "outside", "isolated"])
def test_perennial_block_requires_interior_and_row_evidence(mode):
    inside = np.ones((80, 90), bool)
    orchard = np.zeros_like(inside)
    orchard[10:70, 10:80] = True
    orchard[25:48, 30:55] = False
    if mode == "isolated":
        orchard[:, 25:] = False
    if mode == "outside":
        inside[35, 42] = False
    periodic = np.where(orchard, 0.04, 0.012).astype("float32")
    texture = np.full(inside.shape, 0.05, "float32")
    if mode == "smooth":
        texture[25:48, 30:55] = 0.015
    blocks = fields._orchard_blocks(
        orchard, orchard.astype("float32"), periodic, texture, inside, 10
    )
    assert bool(blocks[35, 42]) == (mode == "weak_rows")
    assert not blocks[10, 20]
    assert not blocks[5, 42]


def test_pasture_gaps_respect_pivot_edge_and_distance_to_grass():
    light = np.full((9, 9), 0.65, "float32")
    distance = np.full_like(light, 1.2)
    distance[0, :3] = [0.9, 1.02, 2.1]
    boundary = np.full_like(light, 120)
    near = np.full_like(light, 25)
    near[1, 0] = 80
    periodic = np.zeros_like(light)
    periodic[2, 0] = 0.04
    result = fields._pasture_gaps(
        distance, boundary, near, np.zeros_like(light), light, periodic
    )
    assert result[4, 4]
    assert not result[0, :3].any()
    assert not result[1, 0] and not result[2, 0]


def test_corner_needs_grass_and_low_native_vote():
    light = np.full((5, 5), 0.35, "float32")
    near = np.full_like(light, 30)
    native = np.zeros_like(light)
    native[:, 1] = 0.8
    near[:, 2] = 100
    result = fields._pasture_gaps(
        np.full_like(light, 1.7),
        np.full_like(light, 40),
        near,
        native,
        light,
        np.zeros_like(light),
    )
    assert result[:, 0].all()
    assert not result[:, 1:3].any()


def test_slanted_rows_recover_clipped_tips_inside_property():
    y, x = np.indices((110, 180))
    strips = (abs(y - 0.4 * x - 20) < 15) & (x >= 20) & (x < 160)
    inside = x >= 16
    core, _ = fields._strip_interior(strips, inside, 10)
    assert core[:, 16:20].any()
    assert core[:, 160:].any()
    assert not core[:, :16].any()


@pytest.mark.parametrize("pattern", ["mata", "plantio", "pasto", "pomar", "lavoura", "sem_arvores"])
def test_cover_structure_requires_independent_evidence(pattern):
    from app.services.area_esri_engine import _V7_INDEX as idx

    shape = (40, 40)
    y, x = np.indices(shape)
    inside = (x > 1) & (y > 1)
    forest = pattern in {"mata", "plantio"}
    height = np.full(shape, 10 if forest else 0, dtype=np.float32)
    if not forest and pattern != "sem_arvores":
        height[::2, ::2] = 4
    green = np.full(shape, 0.28, dtype=np.float32)
    if pattern == "mata":
        green[::2] -= 0.12
    aux = dict(
        exg=green, chm_mean=height, chm_p95=height,
        row_periodicity=np.full(shape, 0.025 if pattern == "pomar" else 0.005, np.float32),
        std_9=np.full(shape, 0.023, np.float32),
    )
    probs = np.zeros((inside.size, len(idx)), dtype=np.float32)
    if forest:
        probs[:, idx["silvicultura"]] = 1
    else:
        probs[:, idx["lavoura"]] = 0.9 if pattern == "lavoura" else 0.6
        probs[:, idx["pastagem"]] = 1 - probs[:, idx["lavoura"]]
    before = probs.copy()
    fields.refine_cover(aux, probs, inside, 10, idx, inside & forest, inside & (not forest))
    expected = {"mata": "vegetacao", "pasto": "pastagem"}.get(pattern)
    if expected:
        assert np.all(probs[inside.ravel()].argmax(axis=1) == idx[expected])
    else:
        np.testing.assert_array_equal(probs, before)
    np.testing.assert_array_equal(probs[~inside.ravel()], before[~inside.ravel()])
    np.testing.assert_allclose(probs.sum(axis=1), 1)


def test_metric_context_is_stable_when_only_crop_extent_changes():
    rng = np.random.default_rng(33)
    rgb = rng.integers(0, 256, (640, 600, 3), dtype=np.uint8)
    axis = np.arange(10, 590, 10)
    halo = 8
    full = fields.field_context(rgb, 1, axis, axis, halo, halo)
    small = fields.field_context(rgb, 1, axis[7:-6], axis[3:-9], halo, halo)
    for a, b in zip(full, small):
        np.testing.assert_allclose(a[7:-6, 3:-9], b, atol=1e-5)
    rgb[10:70, :, 1] = 255
    new = fields.field_context(rgb, 1, axis, axis, halo, halo)
    assert not np.allclose(full[0][0], new[0][0])
    np.testing.assert_allclose(full[0][10:], new[0][10:], atol=1e-5)


def test_context_cannot_label_outside_the_property_or_use_external_pasture_votes():
    from app.services.area_esri_engine import _V7_INDEX as idx

    shape = (40, 40)
    inside = np.zeros(shape, bool)
    inside[15:25, 15:25] = True
    aux = {k: np.full(shape, v, np.float32) for k, v in
           (("exg", 0.3), ("std_9", 0.02), ("chm_p95", 0), ("row_periodicity", 0.01))}
    aux["field_context"] = np.stack([np.full(shape, v) for v in (0.15, 0.10, 0.5, 0.55)])
    probs = np.zeros((inside.size, len(idx)), np.float32)
    probs[:, idx["pastagem"]] = np.where(inside.ravel(), 0.5, 1)
    probs[:, idx["lavoura_perene"]] = 1 - probs[:, idx["pastagem"]]
    before = probs.copy()
    fields.refine_field_context(aux, probs, inside, 10, idx, np.ones(shape, bool), np.zeros(shape, bool))
    np.testing.assert_array_equal(probs, before)

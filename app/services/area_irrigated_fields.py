"""Leitura por talhão de pastos arborizados e áreas irrigadas, complementar ao classificador por pixel do Motor 7."""

from __future__ import annotations

import cv2
import numpy as np

# O plano flex do worker dispõe de uma CPU.
cv2.setNumThreads(1)


def field_image(rgb, cx, cy):
    """Contexto para o detector de retas, alinhado aos centros da grade de classificação."""
    height, width = len(cy), len(cx)
    scale = min(3, 1024 / max(height, width))
    ow, oh = max(1, round(width * scale)), max(1, round(height * scale))

    def bounds(centers, limit):
        half = (centers[-1] - centers[0]) / max(1, 2 * (len(centers) - 1))
        start = max(0, round(centers[0] + 0.5 - half))
        stop = min(limit, max(start + 1, round(centers[-1] + 0.5 + half)))
        return slice(start, stop)

    crop = rgb[bounds(cy, rgb.shape[0]), bounds(cx, rgb.shape[1])]
    return cv2.resize(crop, (ow, oh), interpolation=cv2.INTER_AREA)


def scattered_tree_pasture(aux, inside, cell_m, forest_vote):
    """Procura copas isoladas em campo aberto onde o dossel sugere floresta contínua."""
    if aux.get("field_rgb") is None:
        return np.zeros_like(inside)
    shape = inside.shape
    light, green, rows, height = (
        aux[key].reshape(shape) for key in ("lum", "exg", "row_periodicity", "chm_mean")
    )
    open_soil = (light > 0.38) & (green < 0.04) & (rows < 0.014)
    radius = max(2, round(50 / cell_m))
    kernel = (2 * radius + 1,) * 2
    coverage = cv2.blur(open_soil.astype("float32"), kernel)
    field = inside & (coverage > 0.50)
    count, labels, stats, _ = cv2.connectedComponentsWithStats(field.astype("uint8"))
    area = stats[:, cv2.CC_STAT_AREA]
    tall = np.bincount(labels[height >= 5], minlength=count)
    candidates = (area * cell_m**2 >= 20000) & (tall > 0.25 * area)
    disputed = np.bincount(labels[forest_vote > 0.45], minlength=count)
    candidates &= disputed > 0.10 * area
    candidates[0] = False
    if not candidates.any():
        return np.zeros_like(inside)
    detail = cv2.cvtColor(aux["field_rgb"], cv2.COLOR_RGB2GRAY)
    pixel_area = cell_m**2 * inside.size / detail.size
    dark = (detail < 75).astype("uint8")
    _, _, crowns, centers = cv2.connectedComponentsWithStats(dark)
    sizes = crowns[:, cv2.CC_STAT_AREA] * pixel_area
    selected = (sizes >= 25) & (sizes <= 450)
    selected[0] = False
    x, y = (
        ((centers[selected] + 0.5) * (np.array(shape[::-1]) / detail.shape[::-1]))
        .astype(int)
        .T
    )
    # Exige distribuição espacial das copas, evitando um único grupo de sombras.
    field_ids = labels[y, x]
    quadrants = (x >= stats[field_ids, 0] + stats[field_ids, 2] / 2).astype(int)
    quadrants += 2 * (y >= stats[field_ids, 1] + stats[field_ids, 3] / 2)
    blocks = np.bincount(field_ids * 4 + quadrants, minlength=4 * count).reshape(
        count, 4
    )
    candidates &= (blocks > 0).sum(axis=1) >= 3
    candidates &= blocks.sum(axis=1) >= np.maximum(5, area * cell_m**2 / 10000)
    dense = cv2.blur((light < 0.32).astype("float32"), (5, 5)) > 0.45
    near_forest = (
        cv2.distanceTransform((~dense).astype("uint8"), cv2.DIST_L2, 3) * cell_m < 30
    )
    return candidates[labels] & ~near_forest


def _pivot_ellipses(green, inside, cell_m):
    """Hough propõe círculos. Transições em 96 direções refinam a borda com uma elipse."""
    scale = min(1.0, 512 / max(green.shape))
    width, height = (max(1, round(size * scale)) for size in green.shape[::-1])
    minimum = max(8, round(120 * scale / cell_m))
    maximum = min(min(width, height) // 2, round(850 * scale / cell_m))
    if maximum <= minimum or not inside.any():
        return
    smooth = cv2.medianBlur(
        cv2.resize(green, (width, height), interpolation=cv2.INTER_AREA), 3
    )
    binary = np.uint8(smooth > np.percentile(green[inside], 70)) * 255
    circles = cv2.HoughCircles(
        cv2.GaussianBlur(binary, (5, 5), 1),
        cv2.HOUGH_GRADIENT,
        dp=1,
        minDist=minimum,
        param1=80,
        param2=22,
        minRadius=minimum,
        maxRadius=maximum,
    )
    if circles is None:
        return
    angles = np.arange(96) * (2 * np.pi / 96)
    dx, dy = np.cos(angles), np.sin(angles)
    accepted = []
    for x, y, r in circles[0][:32]:
        iy, ix = round(y / scale), round(x / scale)
        if iy >= inside.shape[0] or ix >= inside.shape[1] or not inside[iy, ix]:
            continue
        if min(x, y, width - 1 - x, height - 1 - y) < r * 0.85:
            continue
        radii = np.arange(max(minimum, r * 0.9), r * 1.15 + 1)

        def sample(offset):
            radius = radii[:, None] + offset
            xx = np.rint(x + radius * dx).astype(int).clip(0, width - 1)
            yy = np.rint(y + radius * dy).astype(int).clip(0, height - 1)
            return smooth[yy, xx]

        support = (sample(-2) - sample(3) > 0.045).mean(axis=1)
        if support.max() < 0.72:
            continue
        crossing = sample(-1) - sample(1)
        best = crossing.argmax(axis=0)
        valid = crossing[best, np.arange(len(dx))] > 0.035
        if valid.sum() < 40:
            continue
        points = np.column_stack((x + radii[best] * dx, y + radii[best] * dy))
        (cx, cy), (a, b), angle = cv2.fitEllipse(points[valid].astype("float32"))
        if min(a, b) < 1.65 * r or max(a, b) > 2.35 * r:
            continue
        if any(np.hypot(cx - px, cy - py) < r / 2 for px, py in accepted):
            continue
        accepted.append((cx, cy))
        yield (
            cx / scale,
            cy / scale,
            a / (2 * scale),
            b / (2 * scale),
            np.deg2rad(angle),
        )


def _has_tracks(light, radial):
    """Detecta picos claros repetidos na mesma distância ao centro em vários setores."""
    yy, xx = np.where(radial < 1.05)
    if not len(xx):
        return False
    # Linhas paralelas podem produzir picos radiais em setores opostos.
    # O tensor de estrutura separa essa orientação única da simetria circular.
    gy, gx = np.gradient(light)
    core = radial < 0.9
    horizontal, vertical = gx[core], gy[core]
    energy = np.sum(horizontal**2 + vertical**2)
    anisotropy = np.hypot(
        np.sum(horizontal**2 - vertical**2), 2 * np.sum(horizontal * vertical)
    )
    if energy == 0 or anisotropy > 0.75 * energy:
        return False
    angle = np.mod(np.arctan2(yy - yy.mean(), xx - xx.mean()), 2 * np.pi)
    bins = np.minimum((radial[yy, xx] * 40).astype(int), 39) * 12 + (
        angle * (12 / (2 * np.pi))
    ).astype(int).clip(0, 11)
    counts = np.bincount(bins, minlength=480).reshape(40, 12)
    sums = np.bincount(bins, weights=light[yy, xx], minlength=480).reshape(40, 12)
    valid = (counts[:-2] > 0) & (counts[1:-1] > 0) & (counts[2:] > 0)
    profile = sums / np.maximum(counts, 1)
    peaks = profile[1:-1] - (profile[:-2] + profile[2:]) * 0.5
    common = np.quantile(np.where(valid, peaks, 0), 0.35, axis=1)
    maxima = (
        np.flatnonzero(
            (common[1:-1] > common[:-2])
            & (common[1:-1] > common[2:])
            & (common[1:-1] > 0.004)
        )
        + 1
    )
    return np.count_nonzero((maxima >= 7) & (maxima < 36)) >= 2


def _annual_pivots(light, green, texture, periodic, annual_vote, inside, cell_m):
    distance = np.full(light.shape, np.inf, "float32")
    for x, y, a, b, theta in _pivot_ellipses(green, inside, cell_m):
        reach = 2 * max(a, b)
        y0, y1 = max(0, int(y - reach)), min(light.shape[0], int(y + reach) + 1)
        x0, x1 = max(0, int(x - reach)), min(light.shape[1], int(x + reach) + 1)
        window = np.s_[y0:y1, x0:x1]
        yy, xx = np.ogrid[y0:y1, x0:x1]
        rx, ry = xx - x, yy - y
        radial = np.hypot(
            (rx * np.cos(theta) + ry * np.sin(theta)) / a,
            (ry * np.cos(theta) - rx * np.sin(theta)) / b,
        )
        core = radial < 0.90
        if not _has_tracks(light[window], radial):
            continue
        # Um pivô pode irrigar perenes. Exige superfície herbácea uniforme e
        # evidência independente de cultura anual no classificador original.
        if (
            np.median(texture[window][core]) > 0.035
            or np.median(periodic[window][core]) > 0.025
            or np.quantile(annual_vote[window][core], 0.90) < 0.25
        ):
            continue
        np.minimum(distance[window], radial, out=distance[window])
    return distance


def _strip_candidates(light, green, cell_m, detail=None):
    """Faixas entre bordas longas e paralelas detectadas na luminosidade e no excesso de verde."""
    detector = cv2.createLineSegmentDetector()
    segments = []
    for plane in (light, green):
        contrast = np.uint8(np.clip(plane * 380 + 20, 0, 255))
        lines = detector.detect(contrast)[0]
        if lines is not None:
            segments.extend(lines[:, 0])
    if detail is not None:
        fine = cv2.cvtColor(detail, cv2.COLOR_RGB2GRAY)
        detected = detector.detect(fine)[0]
        if detected is not None:
            ratio = np.tile(np.array(light.shape[::-1]) / np.array(fine.shape[::-1]), 2)
            segments.extend((detected[:, 0] + 0.5) * ratio - 0.5)
    if not segments:
        return
    seg = np.asarray(segments)
    start = seg[:, :2]
    vectors = seg[:, 2:] - start
    length = np.linalg.norm(vectors, axis=1)
    selected = np.argsort(length)[::-1][:300]
    selected = selected[length[selected] >= max(12, 110 / cell_m)]
    start, vectors, length = start[selected], vectors[selected], length[selected]
    unit = vectors / length[:, None]
    mid = start + vectors / 2
    for i, direction in enumerate(unit):
        normal = np.array([-direction[1], direction[0]])
        separation = np.abs((mid - mid[i]) @ normal)
        parallel = np.abs(unit @ direction) >= np.cos(np.deg2rad(6))
        matches = np.flatnonzero(
            parallel
            & (separation >= max(3, 25 / cell_m))
            & (separation < length[i] * 0.65)
        )
        for j in matches[matches > i]:
            delta = start[j] - start[i]
            t0, t1 = sorted([delta @ direction, (delta + vectors[j]) @ direction])
            lo, hi = max(t0, 0), min(t1, length[i])
            if hi - lo < max(10, 1.8 * separation[j]):
                continue
            extension = max(0, 1.5 * separation[j])
            lo = max(min(t0, 0), lo - extension)
            hi = min(max(t1, length[i]), hi + extension)
            a, b = start[i] + lo * direction, start[i] + hi * direction
            offset = ((mid[j] - mid[i]) @ normal) * normal
            yield np.int32(np.rint([a, b, b + offset, a + offset]))


def _annual_strips(light, green, texture, detail, annual_core, inside, cell_m):
    shape = light.shape

    # Usa os talhões irrigados como amostra espectral local de cultivo ativo.
    green_floor = np.percentile(green[annual_core], 10)
    bright_limit = np.percentile(light[annual_core], 90)
    strips = np.zeros(shape, "uint8")
    dry = np.zeros(shape, "uint8")
    for polygon in _strip_candidates(light, green, cell_m, detail):
        x, y, w, h = cv2.boundingRect(polygon)
        x, y = max(x, 0), max(y, 0)
        w, h = min(w, shape[1] - x), min(h, shape[0] - y)
        if w < 1 or h < 1:
            continue
        local = np.zeros((h, w), "uint8")
        cv2.fillConvexPoly(local, np.int32(polygon - [x, y]), 1)
        cells = local.astype(bool)
        region = np.s_[y : y + h, x : x + w]
        if not cells.any():
            continue
        if (
            inside[region][cells].mean() < 0.3
            or annual_core[region][cells].mean() > 0.15
        ):
            continue
        t = np.median(texture[region][cells])
        if t > 0.048:
            continue
        if (
            np.median(green[region][cells]) > green_floor * 0.55
            and np.median(light[region][cells]) < bright_limit + 0.04
        ):
            strips[region] |= local
        else:
            dry[region] |= local
    gap = cv2.distanceTransform(1 - strips, cv2.DIST_L2, 3) * cell_m
    strips |= dry & (gap < 140)
    # Reconstitui intervalos curtos entre margens paralelas da mesma quadra.
    # O eixo é estimado pelas faixas encontradas na própria cena.
    for contour in cv2.findContours(strips, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)[
        0
    ]:
        (cx, cy), (w, h), angle = cv2.minAreaRect(contour)
        if min(w, h) < 1 or max(w, h) < 3 * min(w, h):
            continue
        box = np.int32(np.rint(cv2.boxPoints(((cx, cy), (w, h), angle))))
        cover = cv2.contourArea(contour) / (w * h)
        if cover > 0.35:
            cv2.fillConvexPoly(strips, box, 1)
    # Refina os limites dos talhões com GrabCut. As margens retilíneas
    # inicializam o objeto e o corte no grafo procura a transição radiométrica.
    if strips.any():
        gap = cv2.distanceTransform(1 - strips, cv2.DIST_L2, 3) * cell_m
        roi = gap < 100
        seed = np.full(shape, cv2.GC_BGD, "uint8")
        seed[roi] = cv2.GC_PR_BGD
        seed[gap < 45] = cv2.GC_PR_FGD
        seed[strips.astype(bool)] = cv2.GC_FGD
        image = np.uint8(
            np.clip(
                np.stack([light * 410, (green + 0.15) * 490, texture * 2300], axis=2),
                0,
                255,
            )
        )
        if np.count_nonzero(seed == cv2.GC_BGD) >= 5 and strips.sum() >= 5:
            cv2.setRNGSeed(0)
            cv2.grabCut(image, seed, None, None, None, 2, cv2.GC_INIT_WITH_MASK)
            strips = (seed % 2).astype("uint8")
    return strips.astype(bool)


def _strip_interior(strips, inside, cell_m):
    """Estima a largura útil de cada conjunto alongado pela continuidade transversal."""
    interior = np.zeros_like(inside)
    margin = np.zeros_like(inside)
    contours = cv2.findContours(
        (strips & inside).astype("uint8"), cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE
    )[0]
    for contour in contours:
        center, (width, height), angle = cv2.minAreaRect(contour)
        if min(width, height) < 3 or max(width, height) < 4 * min(width, height):
            continue
        if cv2.contourArea(contour) < 0.5 * width * height:
            continue
        theta = np.deg2rad(angle + (90 if height > width else 0))
        # A caixa do contorno corta as pontas ausentes em faixas inclinadas.
        # Projeta a largura no retângulo orientado, limitado à grade da cena.
        x, y, w, h = cv2.boundingRect(cv2.boxPoints((center, (width, height), angle)))
        right, bottom = min(x + w, inside.shape[1]), min(y + h, inside.shape[0])
        x, y = max(0, x), max(0, y)
        w, h = right - x, bottom - y
        region = np.s_[y : y + h, x : x + w]
        yy, xx = np.ogrid[y : y + h, x : x + w]
        along = (xx - center[0]) * np.cos(theta) + (yy - center[1]) * np.sin(theta)
        across = (yy - center[1]) * np.cos(theta) - (xx - center[0]) * np.sin(theta)
        bins = np.rint(across).astype(int)
        bins -= bins.min()
        valid = inside[region] & (np.abs(along) <= max(width, height) / 2)
        footprint = np.zeros((h, w), "uint8")
        cv2.drawContours(footprint, [contour], -1, 1, cv2.FILLED, offset=(-x, -y))
        component = footprint.astype(bool) & strips[region]
        total = np.bincount(bins[valid], minlength=bins.max() + 1)
        count = np.bincount(bins[valid & component], minlength=len(total))
        # Uma borda curta ou uma falha local não define a largura do talhão.
        supported = (count >= 0.75 * total) & (total > max(width, height) * 0.5)
        radius = max(1, round(30 / cell_m))
        stable = cv2.erode(
            supported.astype("uint8")[None, :], np.ones((1, 2 * radius + 1), "uint8")
        )[0]
        core = valid & stable[bins].astype(bool)
        if not core.any():
            continue
        interior[region] |= core
        margin[region] |= valid & component & ~core
    return interior, margin


def _orchard_blocks(orchard, perennial, periodic, texture, inside, cell_m):
    """Reconstrói quadras com fileiras descontínuas a partir de talhões perenes vizinhos."""
    seeds = orchard & (perennial > 0.4) & inside
    blocks = np.zeros_like(inside)
    contours = cv2.findContours(
        seeds.astype("uint8"), cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE
    )[0]
    for contour in contours:
        box = cv2.minAreaRect(contour)
        width, height = box[1]
        if min(width, height) * cell_m < 100 or max(width, height) > 3 * min(
            width, height
        ):
            continue
        corners = cv2.boxPoints(box)
        x, y, w, h = cv2.boundingRect(corners)
        x, y = max(0, x), max(0, y)
        region = np.s_[y : y + h, x : x + w]
        polygon = np.zeros(seeds[region].shape, "uint8")
        cv2.fillConvexPoly(polygon, np.rint(corners - [x, y]).astype("int32"), 1)
        mask = polygon.astype(bool) & inside[region]
        if np.count_nonzero(seeds[region] & mask) < 0.50 * width * height:
            continue
        blocks[region] |= mask
    # O retângulo pode incluir pasto nas extremidades. Reserva uma faixa
    # de transição de 50 m e exige textura e repetição locais no interior.
    if not blocks.any():
        return blocks
    weak_rows = (periodic > 0.008) & (texture > 0.035)
    support = cv2.blur(weak_rows.astype("float32"), (7, 7))
    padded = np.pad(blocks.astype("uint8"), 1)
    depth = cv2.distanceTransform(padded, cv2.DIST_L2, 5)[1:-1, 1:-1] * cell_m
    return (depth > 50) & (support > 0.15) & (cv2.blur(texture, (5, 5)) > 0.035)


def _pasture_gaps(distance, boundary, near_grass, native, light, periodic):
    """Admite lacunas curtas junto ao pasto em cantos ou solo aberto e claro."""
    nearby = (near_grass < 50) & (distance > 1) & (distance < 1.9)
    corner = (boundary < 70) & (native < 0.35)
    # Uma margem de segurança evita cruzar o arco ajustado do pivô.
    open_patch = (
        (distance > 1.05)
        & (light > 0.50)
        & (periodic < 0.018)
        & (cv2.blur(light, (5, 5)) > 0.56)
    )
    return nearby & (corner | open_patch)


def refine_irrigated_fields(aux, probs, shape, inside, cell_m, indices):
    """Ajusta os votos de uso apenas em cenas com pivô de cultivo anual corroborado."""
    pasture, annual = indices["pastagem"], indices["lavoura"]
    light, green, texture, periodic = (
        aux[k].reshape(shape) for k in ("lum", "exg", "std_9", "row_periodicity")
    )
    distance = _annual_pivots(
        light, green, texture, periodic, probs[:, annual].reshape(shape), inside, cell_m
    )
    pivot = distance <= 1
    if not pivot.any():
        return
    strips = _annual_strips(
        light, green, texture, aux.get("field_rgb"), pivot, inside, cell_m
    )
    grass_seed = inside & (probs[:, pasture].reshape(shape) > 0.65) & (distance > 1)
    fringe = (distance > 1) & (distance < 1.65)
    grass = np.zeros(shape, bool)
    if grass_seed.sum() >= 50:

        def compatible(plane):
            values = plane[grass_seed]
            return np.abs(plane - np.median(values)) <= max(
                np.ptp(np.percentile(values, [10, 90])), 0.025
            )

        grass = fringe & compatible(light) & compatible(green) & compatible(texture)
        grass &= periodic < np.percentile(periodic[grass_seed], 95)
        open_ground = light > np.percentile(light[pivot], 90)
        weak_rows = periodic < np.median(periodic[pivot])
        support = cv2.blur((open_ground & weak_rows).astype("float32"), (5, 5))
        grass |= fringe & (support >= 0.50) & (light > np.median(light[pivot]))
    orchard = (
        cv2.blur(((periodic > 0.020) & (texture > 0.04)).astype("float32"), (7, 7))
        > 0.35
    )
    band, margin = _strip_interior(strips, inside, cell_m)
    dry = (light > np.percentile(light[pivot], 90)) & (
        green < np.percentile(green[pivot], 10)
    )
    native = probs[:, indices["vegetacao"]].reshape(shape)
    protected = (probs[:, indices["agua"]] + probs[:, indices["construcoes"]]).reshape(
        shape
    ) > 0.5
    core = (
        band
        & ~protected
        & (texture < 0.08)
        & ((native < 0.6) | dry | (texture < 0.045))
    )
    strips = (strips & ~(margin & dry & (texture < 0.04))) | core
    orchard_density = cv2.blur(orchard.astype("float32"), (15, 15))
    crop = pivot | (strips & (~orchard | (core & (dry | (orchard_density < 0.5)))))
    grass &= inside & (orchard_density < 0.20)
    # Nos cantos junto ao perímetro, exige pasto observado dentro do imóvel.
    boundary = cv2.distanceTransform(inside.astype("uint8"), cv2.DIST_L2, 3) * cell_m
    near_grass = (
        cv2.distanceTransform((~grass).astype("uint8"), cv2.DIST_L2, 3) * cell_m
    )
    grass |= (
        fringe
        & ~protected
        & (native < 0.25)
        & (boundary < 100)
        & (near_grass < 100)
        & (orchard_density < 0.15)
        & (texture < 0.08)
    )
    grass |= margin & ~protected & dry & (orchard_density < 0.08) & (texture < 0.04)
    perennial = probs[:, indices["lavoura_perene"]].reshape(shape)
    grove = (orchard_density > 0.04) & (perennial > 0.25) & ~core
    crop &= ~grove | pivot
    grass &= ~grove | (boundary < 100)
    blocks = _orchard_blocks(
        orchard, perennial, periodic, texture, inside & ~pivot & ~core, cell_m
    )
    blocks &= ~protected & (native < 0.5)
    # As fileiras de uma faixa anual podem se parecer com um pomar.
    # Exige a geometria longitudinal e preserva os blocos perenes confirmados.
    aligned = band & (orchard | (boundary < 60))
    grass_density = cv2.blur(grass_seed.astype("float32"), (15, 15))
    dry_margin = margin & (cv2.blur(green, (5, 5)) < -0.03) & (grass_density < 0.90)
    crop |= (aligned | dry_margin) & ~protected & ((native < 0.80) | (texture < 0.06))
    crop &= ~blocks

    gaps = _pasture_gaps(distance, boundary, near_grass, native, light, periodic)
    grass = ((grass & ~orchard) | (gaps & ~protected)) & ~blocks & ~crop
    for label, mask in (
        (indices["lavoura_perene"], blocks),
        (pasture, grass),
        (annual, crop),
    ):
        active = (mask & inside).ravel()
        probs[active] *= 0.10
        probs[active, label] += 0.90


def refine_cover(
    aux, probs, inside, cell_m, index, native_base, annual_base, *, cover_votes=None, orchard=None
):
    """Revisa conflitos em pastos arborizados e maciços florestais pela estrutura local."""
    shape = inside.shape
    green, height, top, rows, texture = (
        aux[key].reshape(shape) for key in ("exg", "chm_mean", "chm_p95", "row_periodicity", "std_9")
    )
    votes = probs.reshape(*shape, -1)
    native, grass, annual, perennial, forest = (
        index[key] for key in ("vegetacao", "pastagem", "lavoura", "lavoura_perene", "silvicultura")
    )

    def mean(values, meters):
        size = 2 * max(1, round(meters / cell_m)) + 1
        return cv2.blur(values.astype(np.float32, copy=False), (size, size))

    def reinforce(mask, target):
        votes[mask] *= 0.25
        votes[:, :, target][mask] += 0.75

    # Avalia o maciço inteiro. Copas com altura parecida em poucos pixels
    # podem fazer parte de uma mata heterogênea na escala de um talhão.
    planted = inside & (votes.argmax(axis=2) == forest) & native_base.reshape(shape)
    if planted.any():
        count, labels = cv2.connectedComponents(planted.astype(np.uint8))
        ids = labels[planted]
        size = np.bincount(ids, minlength=count).clip(1)

        def fraction(mask):
            return np.bincount(ids, weights=mask[planted], minlength=count) / size

        variance = mean(green * green, 50) - mean(green, 50) ** 2
        varied = (variance > 0.035 ** 2) & (rows < 0.010)
        irregular = (size * cell_m ** 2 >= 10000) & (fraction(varied) > 0.60) & (fraction(height >= 5) > 0.65)
        reinforce(planted & irregular[labels], native)

    # Pasto verde com árvores esparsas. Exige mistura de chão aberto e
    # copas, sem um núcleo consistente de lavoura ou fileiras regulares.
    low = top <= 1
    open_cover = mean(low, 80)
    trees = mean(top >= 4, 80)
    mixed = (open_cover >= 0.35) & (trees >= 0.10)
    if cover_votes is None:
        pasture = votes[:, :, grass]
        crop = np.maximum(votes[:, :, annual], votes[:, :, perennial])
    else:
        pasture, crop = (plane.reshape(shape) for plane in cover_votes)
    disputed = (
        inside & annual_base.reshape(shape) & (green > 0.18) & (height < 5)
        & (crop > 0.10) & (crop < 0.70) & (pasture > 0.10)
        & (votes[:, :, index["agua"]] + votes[:, :, index["construcoes"]] < 0.20)
    )
    if orchard is not None:
        disputed &= ~orchard.reshape(shape)
    candidate = (
        disputed & mixed
        & (mean(green, 30) > 0.15) & (mean(texture, 30) > 0.012)
        & (mean(rows, 30) < 0.020) & (mean(pasture, 50) > 0.15)
    )
    # Exige pelo menos meio hectare de vegetação verde no mesmo componente.
    seed = candidate & (green > 0.25)
    if not seed.any():
        return
    count, labels = cv2.connectedComponents(candidate.astype(np.uint8))
    viable = np.bincount(labels[seed], minlength=count) * cell_m ** 2 >= 5000
    core = candidate & viable[labels]
    fringe = (
        disputed & (mean(core, 100) > 0.08) & (green > 0.20)
        & (pasture + crop > 0.45) & (rows < 0.025)
    )
    reinforce(core | fringe, grass)


def field_context(rgb, mpp, y, x, ry, rx):
    """Resume a foto num entorno de 80 m, inclusive fora do limite do imóvel.

    As coordenadas já incluem o halo de células. Os blocos de processamento
    se sobrepõem apenas para calcular gradientes e médias sem emendas.
    """
    radius = max(1, round(4 / mpp))
    kernel = (2 * radius + 1,) * 2
    shape = len(y), len(x)
    green, u, v = (np.empty(shape, np.float32) for _ in range(3))
    block = max(1, int(500_000 / rgb.shape[1] * mpp / 10))
    for start in range(0, len(y), block):
        rows = slice(start, start + block)
        ys = y[rows]
        origin = max(0, int(ys[0]) - radius - 1)
        strip = rgb[origin:int(ys[-1]) + radius + 2]
        sample = np.ix_(ys - origin, x)

        def average(values):
            return cv2.blur(values, kernel)[sample]

        color = average(strip).astype(np.float32)
        green[rows] = (2 * color[:, :, 1] - color[:, :, 0] - color[:, :, 2]) / 255
        lum = cv2.cvtColor(strip, cv2.COLOR_RGB2GRAY)
        gx = cv2.Sobel(lum, cv2.CV_32F, 1, 0, scale=1 / (8 * 255))
        gy = cv2.Sobel(lum, cv2.CV_32F, 0, 1, scale=1 / (8 * 255))
        xx, yy, xy = average(gx * gx), average(gy * gy), average(gx * gy)
        # O tensor normalizado evita que uma única borda forte domine o talhão.
        energy = xx + yy + 1e-6
        u[rows] = (xx - yy) / energy
        v[rows] = 2 * xy / energy

    def mean(values):
        return cv2.blur(values, (2 * rx + 1, 2 * ry + 1))[ry:-ry, rx:-rx].copy()

    center = mean(green)
    spread = np.sqrt(np.maximum(0, mean(green * green) - center ** 2))
    direction = np.hypot(mean(u), mean(v))
    strength = mean(np.hypot(u, v))
    return center, spread, direction, strength


def refine_field_context(aux, probs, inside, cell_m, index, annual_base, orchard):
    """Resolve apenas conflitos agrícolas com suporte local na imagem e no dossel."""
    center, spread, direction, strength = aux["field_context"]
    votes = probs.reshape(*inside.shape, -1)
    green, top, texture, rows = (
        aux[key].reshape(inside.shape) for key in ("exg", "chm_p95", "std_9", "row_periodicity")
    )
    grass, annual, perennial = (index[k] for k in ("pastagem", "lavoura", "lavoura_perene"))
    open_field = (
        inside & annual_base.reshape(inside.shape) & (top <= 2)
        & (votes[:, :, index["agua"]] + votes[:, :, index["construcoes"]] < 0.20)
    )

    # Fileiras fracas na célula podem continuar ao longo de todo o talhão.
    # Exige contraste entre linhas, vegetação e direção persistente no entorno.
    aligned = (
        open_field & (direction > np.maximum(0.32, 0.60 * strength))
        & (spread > 0.018) & (spread < 0.045) & (green > 0.09) & (center > 0.08)
        & (rows > 0.008) & (texture < 0.035) & (votes[:, :, annual] < 0.60)
    )
    # Descarte respostas isoladas. Uma ilha pequena não define um talhão.
    count, labels = cv2.connectedComponents(aligned.astype(np.uint8))
    area = np.bincount(labels.ravel(), minlength=count) * cell_m ** 2
    aligned &= area[labels] >= 2500

    # Vegetação baixa entre copas dispersas. Só o interior do perímetro
    # pode fornecer votos de pasto, sem replicar pixels na borda da grade.
    core = inside & (votes[:, :, grass] > 0.65) & (green > 0.20)
    kernel = (2 * max(1, round(80 / cell_m)) + 1,) * 2
    support = cv2.blur(core.astype(np.float32), kernel, borderType=cv2.BORDER_CONSTANT)
    pasture = (
        open_field & (green > 0.25) & (green > center) & (support > 0.15)
        & (spread > 0.08) & (rows > 0.008) & (votes[:, :, perennial] > 0.20) & (votes[:, :, annual] < 0.60)
        & ~orchard.reshape(inside.shape)
    )
    for mask, target in ((aligned, perennial), (pasture, grass)):
        votes[mask] *= 0.25
        votes[:, :, target][mask] += 0.75

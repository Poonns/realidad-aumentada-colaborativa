"""Proyección temporal de solo lectura de los dominios de una campaña LAN."""
from dataclasses import dataclass
from bisect import bisect_right

LIMIT_NS = 12_000_000
DRIFT_PPM = 200
MAX_EXTRAPOLATION_NS = 30_000_000_000
MIN_BASELINE_NS = 3_000_000_000


@dataclass(frozen=True)
class ClockModel:
    reference: str
    domain: object
    basis: str
    anchors: tuple  # (instant original, offset, incertidumbre)
    rejected: int
    drift_ppm: float
    valid_before: int = None

    def at(self, stamp):
        anchors = self.anchors
        slot = bisect_right(anchors, (stamp, float("inf"), float("inf")))
        first, last = anchors[0], anchors[-1]
        if slot == 0 or slot == len(anchors):
            anchor = first if slot == 0 else last
            elapsed = stamp - anchor[0]
            offset = anchor[1] + round(elapsed * self.drift_ppm / 1e6)
            uncertainty = anchor[2] + abs(elapsed) * (2 * DRIFT_PPM) // 1_000_000
            if abs(elapsed) > MAX_EXTRAPOLATION_NS:
                uncertainty = max(uncertainty, LIMIT_NS + 1)
        else:
            a, b = anchors[slot - 1], anchors[slot]
            width = b[0] - a[0]
            offset = a[1] + round((b[1] - a[1]) * (stamp - a[0]) / width)
            uncertainty = max(a[2], b[2]) + min(stamp - a[0], b[0] - stamp) * (2 * DRIFT_PPM) // 1_000_000
        if self.valid_before is not None and stamp > self.valid_before:
            uncertainty = max(uncertainty, LIMIT_NS + 1)
        return stamp + offset, uncertainty

    def details(self):
        return dict(reference=self.reference, offset_ns=self.anchors[0][1],
                    uncertainty_ns=max(a[2] for a in self.anchors), rejected=self.rejected,
                    anchors=len(self.anchors), valid_before_ns=self.valid_before,
                    drift_ppm=self.drift_ppm if self.anchors[-1][0] - self.anchors[0][0] >= MIN_BASELINE_NS else None)


def fit(document):
    """Las cuatro marcas acotan el offset sin suponer latencia simétrica."""
    references = {}
    rejected = 0
    bursts = document.get("bursts", [])
    if not isinstance(bursts, list) or len(bursts) > 2000:
        return None
    for burst in bursts:
        if not isinstance(burst, dict) or not isinstance(burst.get("samples"), list) or len(burst["samples"]) > 20:
            return None
        failed = burst.get("failed", 0)
        rejected += failed if type(failed) is int and failed >= 0 else 0
        if not burst.get("shared"):
            rejected += len(burst.get("samples", []))
            continue
        candidates = {}
        for sample in burst["samples"]:
            if not isinstance(sample, dict):
                rejected += 1
                continue
            a, b, c, d = (sample.get(key) for key in "abcd")
            ref = sample.get("reference")
            if (any(type(value) is not int for value in (a, b, c, d)) or not isinstance(ref, str)
                    or a > d or b > c or not 0 <= (d-a)-(c-b) <= 2 * LIMIT_NS):
                rejected += 1
                continue
            candidates.setdefault(ref, []).append(((a+d)//2, c-d, b-a))
        for ref, values in candidates.items():
            if len(values) < 2:
                rejected += len(values)
                continue
            best, low, high = min(values, key=lambda sample: sample[2] - sample[1])
            for other in values:
                if other[1] > high or other[2] < low or other[2] - other[1] > (high-low) + 4_000_000:
                    rejected += 1
                    continue
                low, high = max(low, other[1]), min(high, other[2])
            references.setdefault(ref, []).append((best, (low+high)//2, (high-low+1)//2 + 250_000, burst.get("domain"), burst.get("basis", "perf")))
    if not references:
        return None
    ref, values = max(references.items(), key=lambda pair: len(pair[1]))
    rejected += sum(len(anchors) for other, anchors in references.items() if other != ref)
    ordered = sorted(values, key=lambda row: row[0])
    domain, basis = ordered[0][3:]
    anchors = []
    valid_before = None
    for index, (stamp, offset, error, origin, source_basis) in enumerate(ordered):
        if origin != domain or source_basis != basis or (anchors and stamp <= anchors[-1][0]):
            rejected += 1
            continue
        if anchors:
            prev, last_offset, last_error = anchors[-1]
            if (stamp + offset <= prev + last_offset
                    or abs(offset-last_offset) > error + last_error + (stamp-prev)*DRIFT_PPM//1_000_000):
                # Si el muestreo final discrepa de una serie estable, conserva
                # lo acreditado hasta la última ancla y evita extrapolar.
                if index == len(ordered) - 1 and len(anchors) >= 3:
                    rejected += 1
                    valid_before = prev
                    break
                return None
        anchors.append((stamp, offset, error))
    first, last = anchors[0], anchors[-1]
    span = last[0] - first[0]
    delta = last[1] - first[1]
    drift = delta * 1e6 / span if span >= MIN_BASELINE_NS and abs(delta) > first[2]+last[2] else 0.
    return ClockModel(ref, domain, basis, tuple(anchors), rejected, drift, valid_before)


@dataclass(frozen=True)
class ProducerClock:
    model: ClockModel
    start: int
    end: int
    offset: int
    change: int
    bridge_error: int

    @property
    def reference(self):
        return self.model.reference

    @property
    def anchors(self):
        return tuple((stamp - self.offset, offset, error) for stamp, offset, error in self.model.anchors)

    def at(self, stamp):
        relative = min(1., max(0., (stamp-self.start) / max(1, self.end-self.start)))
        t, error = self.model.at(stamp + self.offset + round(self.change * relative))
        return t, error + self.bridge_error


def projection(model, meta, first, last):
    if not model or model.domain != meta.get("clock_domain"):
        return None
    if model.basis == "perf":
        return model
    if model.basis != "host" or not first or not last:
        return None
    start, end = first.get("monotonic_ns"), last.get("monotonic_ns")
    a, b = first.get("host_monotonic_ns"), last.get("host_monotonic_ns")
    p, q = first.get("bracket_ns"), last.get("bracket_ns")
    if any(type(n) is not int for n in (start, end, a, b, p, q)) or end < start or b < a or min(p, q) < 0:
        return None
    offset, change = a-start, (b-end)-(a-start)
    error = (max(p, q)+1)//2 + 100_000
    if abs(change) > 2 * error + (end-start) * DRIFT_PPM // 1_000_000:
        return None
    return ProducerClock(model, start, end, offset, change, error)


def compatible(model, start, end):
    if not model or type(start) is not int or type(end) is not int or end < start:
        return False
    stamps = [start, end]
    for a, b in zip(model.anchors, model.anchors[1:]):
        middle = (a[0]+b[0])//2
        if start <= middle <= end:
            stamps.append(middle)
    return all(projected >= 0 and uncertainty <= LIMIT_NS for projected, uncertainty in map(model.at, stamps))

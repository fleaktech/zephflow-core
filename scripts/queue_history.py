"""Learn PR queue priorities without changing discovery or runtime enforcement."""

import json
from pathlib import Path
from statistics import median

MAX_BYTES = 1024 * 1024
# A successful PR cannot contain an hour-long class. Bound arithmetic on foreign data.
MAX_SECONDS = 3600


def _unique(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError('duplicate key in queue history')
    return values


def _read(path, configuration):
    try:
        with path.open('rb') as stream:
            raw = stream.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            return {}
        snapshot = json.loads(raw, object_pairs_hook=_unique)
        for key in ('task', 'workers', 'max_heap'):
            if snapshot[key] != configuration[key]:
                return {}
        if type(snapshot['workers']) is not int or type(snapshot['selected_classes']) is not int:
            return {}
        values = snapshot['durations_seconds']
        count = snapshot['completed_classes']
        if (not isinstance(values, dict) or type(count) is not int or count < 1
                or len(values) != count or snapshot['selected_classes'] != count
                or snapshot['success'] is not True):
            return {}
        if any(not name.strip() or type(value) not in (int, float)
               or not 0 <= value <= MAX_SECONDS for name, value in values.items()):
            return {}
        return values
    except (OSError, KeyError, TypeError, ValueError, RecursionError):
        return {}


def estimates(directory, configuration, selected, seed):
    """Use only the current inventory, including on the first run after a split."""
    samples = [_read(Path(directory) / f'prior-{index}.json', configuration) for index in range(5)]
    estimates_by_name = {}
    learned = 0
    for name in selected:
        observed = [sample[name] for sample in samples if name in sample]
        if observed:
            estimates_by_name[name] = median(observed)
            learned += 1
        elif name in seed:
            estimates_by_name[name] = seed[name]
    missing = len(selected) - len(estimates_by_name)
    print(f'Queue estimates: {learned} from history, {len(estimates_by_name) - learned} '
          f'from seed, {missing} new', flush=True)
    default = median(estimates_by_name.values()) if estimates_by_name else 0
    return {name: estimates_by_name.get(name, default) for name in selected}


def save(directory, result, completed):
    """Never merge old entries into the measurements made by this run."""
    if (not result['success'] or not completed
            or len(completed) != result['completed_classes']
            or len(completed) != result['selected_classes']):
        return
    snapshot = {key: result[key] for key in (
        'task', 'workers', 'max_heap', 'selected_classes', 'completed_classes', 'success')}
    snapshot['durations_seconds'] = completed
    path = Path(directory) / 'queue-times.json'
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix('.tmp')
        temporary.write_text(json.dumps(snapshot, allow_nan=False), encoding='utf-8')
        temporary.replace(path)
        print(f'Saved queue estimates for {len(completed)} classes', flush=True)
    except (OSError, ValueError) as error:
        print(f'Could not save queue estimates: {type(error).__name__}', flush=True)

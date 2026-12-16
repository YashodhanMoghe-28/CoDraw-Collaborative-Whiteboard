"""Check drawing requests and compare saved board histories."""
import hashlib
import json
import math
import re

def digest(history):
    """Make a short fingerprint to compare two histories."""
    return hashlib.sha256(json.dumps(history, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def validate_operation(op):
    """Reject invalid drawing data before any server saves it."""
    if not isinstance(op, dict) or not isinstance(op.get('op_id'), str) or not 1 <= len(op['op_id']) <= 100:
        raise ValueError('Invalid operation ID')
    kind = op.get('kind')
    if kind not in ('STROKE', 'ERASE', 'CLEAR'):
        raise ValueError('Supported operations: STROKE, ERASE and CLEAR')
    data = op.get('data', {})
    if not isinstance(data, dict):
        raise ValueError('Invalid operation data')
    clean = {'user': str(data.get('user', 'Guest'))[:40]}
    if kind in ('STROKE', 'ERASE'):
        pts, width, color = data.get('points'), data.get('width'), data.get('color')
        if not isinstance(pts, list) or not 1 <= len(pts) <= 5000:
            raise ValueError('A stroke needs 1–5000 points')
        if not isinstance(width, (float, int)) or not math.isfinite(width) or not 1 <= width <= 30:
            raise ValueError('Invalid line width')
        if kind == 'STROKE' and (not isinstance(color, str) or not re.fullmatch(r'#[0-9a-fA-F]{6}', color)):
            raise ValueError('Invalid colour')
        for p in pts:
            if not isinstance(p, list) or len(p) != 2 or any(not isinstance(x, (int, float)) or not math.isfinite(x) or not 0 <= x <= 1 for x in p):
                raise ValueError('Points must be normalized to [0,1]')
        # An eraser needs a path and size, but no ink colour.
        clean.update(points=pts, width=width)
        if kind == 'STROKE':
            clean['color'] = color
    return dict(op_id=op['op_id'], kind=kind, data=clean)



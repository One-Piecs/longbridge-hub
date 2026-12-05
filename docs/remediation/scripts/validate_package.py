#!/usr/bin/env python3
"""Static package/fixture checks only; not Hub, Go or live integration tests."""
from pathlib import Path
from datetime import datetime, timezone
import json, re, hashlib
root=Path(__file__).resolve().parents[1]
def read(name): return (root/name).read_text(encoding='utf-8')
def ids(s,prefix,n):
    return set(re.findall(r'\b'+prefix+r'\d{2}\b',s)) >= {f'{prefix}{i:02}' for i in range(1,n+1)}
assert ids(read('TASKS.md'),'H',15)
assert ids(read('TESTS.md'),'T',16)
assert ids(read('FAULT_INJECTION.md'),'J',24)
assert ids(read('INTEGRATION.md'),'F',22)
assert all(g in read('INTEGRATION.md') for g in ('G-H','G-S','G-L','G-R','G-O'))
assert '8901898748f66d278f2ef680bc9fc1d8748c13d7' in read('AGENTS.md')
assert 'enabled: false' in read('configs/remediation.example.yaml')
assert 'allow_live_probe: false' in read('configs/remediation.example.yaml')
frames=json.loads(read('tests/fixtures/reliable-events.json'))['frames']
legacy=json.loads(read('tests/fixtures/legacy-events.json'))['frames']
schema=json.loads(read('tests/fixtures/reliable-frame.schema.json'))
features={'epoch','scoped_sequence','revision','observed_at','gap','snapshot_watermark','recovery_state','session_filter'}
assert frames[0]['type']=='capabilities' and features<=set(frames[0]['features'])
assert frames[0]['sequenceScope']=='connection'
assert frames[0]['protocol']=='reliable-v1'
assert [f['type'] for f in frames[:3]]==['capabilities','ack','candlesticks_snapshot']
def time(s):
    t=datetime.fromisoformat(s.replace('Z','+00:00')); assert t.utcoffset().total_seconds()==0; return t

def candle(c):
    assert datetime.fromtimestamp(c['time'],timezone.utc)==time(c['timestamp'])
    assert 0<c['low']<=min(c['open'],c['close'])<=max(c['open'],c['close'])<=c['high']
    assert type(c['volume']) is int and c['volume']>=0
    assert c['session']=='Intraday' # fixture specifically RTH
for i,f in enumerate(frames,1):
    assert f['sequence']==str(i) and int(f['sequence'])<2**64
    assert (f['connectionId'],f['streamEpoch'])==(frames[0]['connectionId'],frames[0]['streamEpoch'])
    for rule in schema['allOf']:
        if f['type']==rule['if']['properties']['type']['const']:
            assert set(rule['then']['required'])<=f.keys()
    if f['type']=='candlesticks_snapshot':
        assert f['watermark']==f['sequence']
        for r in f['candlesticks']:
            candle(r['candlestick']); assert r['finalKnown'] and r['isConfirmed'] and r['quality']=='CONFIRMED'
            assert time(r['observedAt']).timestamp()>=r['candlestick']['time']+60
    if f['type']=='candlestick':
        candle(f['candlestick']); assert f['isConfirmed'] and f['quality']=='CONFIRMED'
        assert time(f['observedAt']).timestamp()>=f['candlestick']['time']+60
        assert f['revision']>frames[2]['candlesticks'][0]['revision']
    if f['type']=='gap' and f['rangeKnown']: assert time(f['start'])<time(f['end'])
for f in legacy:
    assert 'sequence' not in f and 'streamEpoch' not in f
    if 'candlestick' in f: candle(f['candlestick'])
    for c in f.get('candlesticks',[]): candle(c)
print('PASS: H01-H15, T01-T16, J01-J24, F01-F22, five gates, fixture sequence/time/OHLCV, disabled defaults')
try:
    import jsonschema
except ImportError:
    print('SKIP: optional jsonschema dependency; basic fixture checks passed')
else:
    validator=jsonschema.Draft202012Validator(schema,format_checker=jsonschema.FormatChecker())
    validator.check_schema(schema)
    for f in frames: validator.validate(f)
    print('PASS: JSON Schema draft 2020-12 and all reliable fixture frames')
print('No Go or live Hub tests executed by this script.')

"""Minimal /v1/stream client for longbridge-hub (Python).

    pip install websockets
    LB_HUB_API_TOKEN=... python3 docs/examples/stream_client.py
    LB_HUB_API_TOKEN=... python3 docs/examples/stream_client.py --reliable

Legacy mode shows what an old client sees. Reliable mode negotiates
protocol=reliable-v1: capabilities first (sequence "1"), every frame carries
connectionId/streamEpoch/sequence, and a reconnect arrives as
upstream_reconnected -> gap -> close, so reconnect instead of continuing the
sequence scope.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
import json
import os


async def stream(url: str, token: str, symbol: str, period: str, session: str, reliable: bool) -> None:
    # Loaded dynamically so the module stays importable (and lint-clean) without the
    # optional dependency installed; install it with `pip install websockets`.
    websockets = importlib.import_module("websockets")

    endpoint = url + ("?protocol=reliable-v1" if reliable else "")
    headers = {"Authorization": f"Bearer {token}"}
    async with websockets.connect(endpoint, additional_headers=headers, ping_interval=20) as ws:
        await ws.send(json.dumps({
            "action": "subscribe_candlesticks",
            "symbol": symbol,
            "period": period,
            "session": session,
        }))
        print(f"subscribed {symbol} {period} session={session} ({'reliable-v1' if reliable else 'legacy'})")

        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            kind = msg.get("type")
            if kind == "capabilities":
                print(f"capabilities: protocol={msg.get('protocol')} scope={msg.get('sequenceScope')} "
                      f"features={msg.get('features')} epoch={msg.get('upstreamEpoch')} state={msg.get('recoveryState')}")
            elif kind == "candlesticks_snapshot":
                print(f"snapshot: {len(msg.get('candlesticks') or [])} rows "
                      f"watermark={msg.get('watermark')} sequence={msg.get('sequence')}")
            elif kind == "candlestick":
                bar = msg.get("candlestick") or {}
                print(f"bar {bar.get('timestamp')} session={bar.get('session')} close={bar.get('close')} "
                      f"volume={bar.get('volume')} confirmed={msg.get('isConfirmed')} sequence={msg.get('sequence')}")
            elif kind == "upstream_reconnected":
                print(f"upstream reconnected: epoch={msg.get('epoch')} state={msg.get('recoveryState')}")
            elif kind == "subscription_recovered":
                print(f"subscription recovered: epoch={msg.get('epoch')} state={msg.get('recoveryState')} "
                      f"symbols={msg.get('symbols')}")
            elif kind == "gap":
                print(f"GAP: reason={msg.get('reason')} rangeKnown={msg.get('rangeKnown')} "
                      f"start={msg.get('start')} end={msg.get('end')} -> reconcile history")
            elif kind == "error":
                print(f"error: code={msg.get('code')} message={msg.get('message')}")
            else:
                print(f"{kind}: {raw[:160]}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="ws://127.0.0.1:44130/v1/stream")
    parser.add_argument("--token", default=os.environ.get("LB_HUB_API_TOKEN", ""))
    parser.add_argument("--symbol", default="SOXL.US")
    parser.add_argument("--period", default="1m")
    parser.add_argument("--session", default="all", help="all|intraday (overnight bars only reach session=all)")
    parser.add_argument("--reliable", action="store_true")
    args = parser.parse_args()

    if not args.token:
        raise SystemExit("missing token: pass --token or set LB_HUB_API_TOKEN")
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(stream(args.url, args.token, args.symbol, args.period, args.session, args.reliable))


if __name__ == "__main__":
    main()

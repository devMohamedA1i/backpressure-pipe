# dist-backpressure-pipe

Async producer-consumer pipeline over a bounded asyncio queue with block/drop-newest/drop-oldest policies and flow metrics. A Python package for distributed systems, queues, and resilience that runs locally, with a test suite designed to pass completely offline.

## Problem

Unbounded queues turn slow consumers into OOM kills. This pipe caps buffering and makes overload explicit: block the producer, drop the newest, or shed the oldest — each counted in stats.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Run the demo pipeline:

```bash
dist-backpressure-pipe --items 50 --maxsize 5 --policy drop_newest --json
```

3. Slow consumer, block policy:

```bash
dist-backpressure-pipe --items 20 --maxsize 2 --policy block --slow-consumer-ms 10
```

## Architecture

`run(producer, consumer)` streams an async iterable through the bounded queue to an async consumer, using a sentinel for shutdown. Depth is sampled on every put; `max_depth` shows how close the pipe came to shedding.

## Usage

```python
from dist_backpressure_pipe import BackpressurePipe

pipe = BackpressurePipe(maxsize=10, policy="block")
stats = await pipe.run(produce(), consume)
```

CLI flags: `--items`, `--maxsize`, `--policy {block,drop_newest,drop_oldest}`, `--slow-consumer-ms`, and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).

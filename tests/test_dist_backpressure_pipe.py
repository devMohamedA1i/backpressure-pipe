import asyncio

from dist_backpressure_pipe import BackpressurePipe
from dist_backpressure_pipe.cli import main


def test_block_policy_delivers_all():
    async def scenario():
        pipe = BackpressurePipe(maxsize=2, policy="block")
        seen = []

        async def produce():
            for i in range(5):
                yield i

        async def consume(item):
            seen.append(item)

        stats = await pipe.run(produce(), consume)
        return seen, stats

    seen, stats = asyncio.run(scenario())
    assert seen == [0, 1, 2, 3, 4]
    assert stats["dropped"] == 0


def test_drop_policies_bound_memory():
    async def scenario(policy):
        pipe = BackpressurePipe(maxsize=2, policy=policy)
        results = [await pipe.put(i) for i in range(5)]
        return pipe, results

    pipe, results = asyncio.run(scenario("drop_newest"))
    assert results == [True, True, False, False, False]
    assert pipe.stats()["dropped"] == 3
    pipe, _ = asyncio.run(scenario("drop_oldest"))
    assert pipe.stats()["dropped_oldest"] == 3
    remaining = []
    while not pipe.queue.empty():
        remaining.append(pipe.queue.get_nowait())
    assert remaining == [3, 4]


def test_cli(capsys):
    assert main(["--items", "10", "--maxsize", "3", "--json"]) == 0
    assert '"produced"' in capsys.readouterr().out

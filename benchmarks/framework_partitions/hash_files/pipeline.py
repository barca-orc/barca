from barca import asset, partitions
from workload import calculate, keys


@asset(partitions={"key": partitions(keys())})
def compute(key: str) -> str:
    return calculate(key)

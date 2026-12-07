from dagster import DynamicOut, DynamicOutput, job, op
from workload import calculate, keys


@op(out=DynamicOut(str))
def source():
    for key in keys():
        yield DynamicOutput(key, mapping_key=key)


@op
def compute(key: str) -> str:
    return calculate(key)


@job
def workflow():
    source().map(compute)


if __name__ == "__main__":
    assert workflow.execute_in_process().success

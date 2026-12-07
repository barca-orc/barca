from prefect import flow, task
from prefect.task_runners import ThreadPoolTaskRunner
from workload import calculate, keys


@task
def compute(key):
    return calculate(key)


@flow(task_runner=ThreadPoolTaskRunner(max_workers=16))
def workflow():
    for future in compute.map(keys()):
        future.result()


if __name__ == "__main__":
    workflow()

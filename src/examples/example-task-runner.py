import time
from typing import Any, cast

from prefect import flow, task
from prefect.task_runners import ConcurrentTaskRunner


@task
def print_values(values: list[str]) -> None:
    for value in values:
        time.sleep(1)
        print(value, end="\r")


@flow(
    name="My Example Flow",
    task_runner=cast(Any, ConcurrentTaskRunner()),
)
def my_flow() -> None:
    print_values.submit(["AAAA"] * 15)
    print_values.submit(["BBBB"] * 10)


if __name__ == "__main__":
    my_flow()

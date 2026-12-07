import hashlib
import os
from pathlib import Path


def keys():
    return [f"k{i:04d}" for i in range(int(os.environ["KEYS"]))]


def calculate(key):
    digest = hashlib.sha256(key.encode()).hexdigest()
    (Path(os.environ["RESULTS"]) / key).write_text(digest)
    return digest

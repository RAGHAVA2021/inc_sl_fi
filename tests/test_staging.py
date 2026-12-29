from types import SimpleNamespace

import pytest
from test_readiness import delivery

from ingestion.readiness import DeliveryError
from ingestion.staging import copy_delivery


class Files:
    def __init__(self):
        self.sizes = {"/landing/date/file.parquet": 100}
        self.copies = 0
        self.fail = False

    def mkdirs(self, path):
        return True

    def ls(self, path):
        if path in self.sizes:
            return [SimpleNamespace(path=path, size=self.sizes[path])]
        return [
            SimpleNamespace(path=p, size=n)
            for p, n in self.sizes.items()
            if p.rsplit("/", 1)[0] == path
        ]

    def rm(self, path):
        del self.sizes[path]

    def cp(self, source, target):
        self.copies += 1
        self.sizes[target] = 20 if self.fail else self.sizes[source]
        return not self.fail


def test_repeated_admission_does_not_copy_again():
    fs = Files()
    copy_delivery(fs, "/landing", "/staging", delivery())
    copy_delivery(fs, "/landing", "/staging", delivery())
    assert fs.copies == 1


def test_interrupted_copy_is_repaired_before_success():
    fs = Files()
    fs.fail = True
    with pytest.raises(DeliveryError):
        copy_delivery(fs, "/landing", "/staging", delivery())
    fs.fail = False
    copy_delivery(fs, "/landing", "/staging", delivery())
    assert fs.copies == 2
    assert fs.sizes["/staging/s4/batch=b1/version=1/date/file.parquet"] == 100

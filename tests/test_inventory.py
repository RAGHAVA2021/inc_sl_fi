import pytest

from ingestion import inventory


class InventoryError(Exception):
    def __init__(self, condition):
        self.condition = condition

    def getCondition(self):
        return self.condition


def test_first_member_can_arrive_before_other_source_directory(monkeypatch):
    def missing(*args):
        raise InventoryError("PATH_NOT_FOUND")

    monkeypatch.setattr(inventory, "_update_inventory", missing)
    assert inventory.update_inventory(None, {}, {}, "s5") is False


@pytest.mark.parametrize("condition", ["PERMISSION_DENIED", "INVALID_STATE", "IO_ERROR"])
def test_inventory_failures_are_not_disguised_as_missing_deliveries(monkeypatch, condition):
    def failure(*args):
        raise InventoryError(condition)

    monkeypatch.setattr(inventory, "_update_inventory", failure)
    with pytest.raises(InventoryError):
        inventory.update_inventory(None, {}, {}, "s5")

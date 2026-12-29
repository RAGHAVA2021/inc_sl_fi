from ingestion.runtime import finalize


def test_completion_only_updates_successful_pipeline_run_ownership(config):
    calls = []

    class Spark:
        def sql(self, query, args):
            calls.append((query, args))

    finalize(Spark(), config, "combined", "run-42")
    query, args = calls[0]
    assert "status = 'SUCCEEDED'" in query
    assert "owner_run_id = :run_id" in query
    assert "group_id = :group_id" in query
    assert "status = 'STAGED'" in query
    assert args == {"group_id": "combined", "run_id": "run-42"}

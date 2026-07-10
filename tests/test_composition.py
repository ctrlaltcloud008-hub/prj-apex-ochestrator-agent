"""Behavior tests for environment-based adapter composition."""

from investigation_orchestrator import __main__ as main_module
from investigation_orchestrator import memory


def test_local_environment_selects_in_memory_adapters(monkeypatch) -> None:
    monkeypatch.setenv("ENV", "local")

    assert isinstance(
        main_module.get_repository(),
        memory.InMemoryInvestigationRepository,
    )
    assert isinstance(main_module.get_kg_client(), memory.InMemoryKgAgentClient)
    assert isinstance(main_module.get_scheduler(), memory.InMemoryTaskScheduler)
    assert isinstance(
        main_module.get_publisher(),
        memory.InMemoryEventPublisher,
    )


def test_production_environment_selects_configured_spanner(monkeypatch) -> None:
    """Production composition supplies explicit GCP resource identities."""
    captured: dict[str, str] = {}

    def build_repository(**configuration):
        captured.update(configuration)
        return "spanner-repository"

    monkeypatch.setenv("ENV", "production")
    monkeypatch.setenv("GCP_PROJECT_ID", "apex-production")
    monkeypatch.setenv("SPANNER_INSTANCE_ID", "investigator")
    monkeypatch.setenv("SPANNER_DATABASE_ID", "runtime")
    monkeypatch.setattr(
        main_module.gcp,
        "SpannerInvestigationRepository",
        build_repository,
    )

    repository = main_module.get_repository()

    assert repository == "spanner-repository"
    assert captured == {
        "project_id": "apex-production",
        "instance_id": "investigator",
        "database_id": "runtime",
    }

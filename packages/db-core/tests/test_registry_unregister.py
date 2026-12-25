"""ConnectorRegistry.unregister: a connector removed while the engine runs is forgotten."""
from datalic_db_core import ConnectorRegistry


class _Fake:
    database_type = "fake-unregister"


def test_unregister_forgets_a_registered_connector() -> None:
    ConnectorRegistry.register("fake-unregister", _Fake)
    assert ConnectorRegistry.is_available("fake-unregister")
    assert ConnectorRegistry.unregister("fake-unregister") is True
    assert ConnectorRegistry.get("fake-unregister") is None
    assert ConnectorRegistry.unregister("fake-unregister") is False

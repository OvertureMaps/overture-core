import pytest

pytest_plugins = ["pytester"]


@pytest.fixture(scope="session")
def spark():
    """A session started the way a consumer's own fixture would, before Litmus runs.

    Started online, so it also records the JVM dependencies offline runs use.
    """
    from overture_testkit.hermetic import hermetic_environment
    from overture_testkit.session import build_session

    with hermetic_environment():
        session = build_session(offline=False, app_name="overture-testkit-tests")
    yield session
    session.stop()

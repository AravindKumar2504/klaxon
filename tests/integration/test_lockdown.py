"""Each Compose container locked down as compose.yaml says (2026-12-16), asked of Docker and from inside each one:
make up, then make test-integration. Reads only, but for one file each Python service writes and removes in /tmp."""

import pytest

from klaxon.patient import stack
from tests.kind.test_guardrails import LOOK
from tests.test_cluster import OURS, PATIENT, ROOT, SERVICES, tmpfs, user_of

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def inspected() -> dict[str, dict]:
    """Each service's container, as docker inspect describes it, running or done (kafka-init runs once)."""
    listed = {each["Service"]: each["ID"] for each in stack.containers()}
    if sorted(listed) != sorted(SERVICES):
        pytest.fail(f"the Compose stack is not up whole (make up): {sorted(listed)}")
    return {each["Config"]["Labels"]["com.docker.compose.service"]: each for each in stack.inspect(*listed.values())}


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_docker_runs_each_container_locked_down_as_compose_yaml_says(inspected, name):
    service, container = SERVICES[name], inspected[name]
    config, host = container["Config"], container["HostConfig"]
    assert config["User"] == str(service.get("user", ""))
    assert host["ReadonlyRootfs"] is bool(service.get("read_only", False))
    assert host["CapDrop"] == service.get("cap_drop") and not host.get("CapAdd")
    assert host["SecurityOpt"] == ["no-new-privileges:true"] and host["Privileged"] is False
    assert (host.get("Tmpfs") or {}) == {path: f"size={size}" for path, size in tmpfs(name).items()}


def inside(name: str, *command: str) -> str:
    return stack.compose("exec", "-T", name, *command).strip()


@pytest.mark.parametrize("name", sorted(n for n in SERVICES if SERVICES[n]["image"] == PATIENT))
def test_each_python_service_runs_as_10001_on_a_read_only_root_and_writes_only_in_memory(name):
    uid, gid, read_only, tmp = inside(name, "python", "-c", LOOK).split()
    assert (int(uid), read_only, tmp) == (10001, "True", "tmpfs") and int(gid) != 0


@pytest.mark.parametrize(
    "name", sorted(n for n in SERVICES if SERVICES[n]["image"] not in OURS and SERVICES[n].get("restart") != "no")
)
def test_each_official_image_runs_as_compose_yamls_user(name):
    uid = int(inside(name, "id", "-u"))
    if name in ROOT:
        assert uid == 0
    else:
        assert (uid, int(inside(name, "id", "-g"))) == user_of(name)


def test_every_container_is_healthy_or_done(inspected):
    # The Go receiver's image has no shell to look from: that it is healthy, on its read-only root, is the check.
    for name, container in inspected.items():
        state = container["State"]
        if SERVICES[name].get("restart") == "no":
            assert (state["Status"], state["ExitCode"]) == ("exited", 0), name
        else:
            assert state["Running"] and state.get("Health", {}).get("Status", "healthy") == "healthy", name
            assert container["RestartCount"] == 0, name

"""The kind cluster's guardrails (2026-12-16), asked of Kubernetes itself: make kind-up, then make test-kind, each
run with Aravind's OK.

What tests/test_rollback_on_kind.py and tests/test_cluster.py read as text: the admission policy that says which
fields Klaxon's rollback account may change, Pod Security on the namespace, each container's lockdown, and what each
of Klaxon's two accounts may do. Each change the policy must refuse is sent as a server dry run (checked in full,
never saved), so a policy that let one through would still change nothing; one is sent for real. Klaxon's own
rollback patch runs for real, as klaxon-rollback: the payments API's log level changed and put back, logged in a
scratch deploy log, never kind's own.
"""

import json
import re
import subprocess
import time

import pytest

from klaxon.patient import cluster, deploys
from tests.test_cluster import OURS, PATIENT, ROOT, SERVICES, SIDECARS, WORKLOADS, user_of, workload
from tests.test_rollback_on_kind import FIELDS, POLICY, VERSION

pytestmark = pytest.mark.kind

NAME = POLICY["metadata"]["name"]
SERVICE = "payments-api"
CONTAINER = "/spec/template/spec/containers/0"
LEVEL = VERSION.rsplit(".", 1)[0]  # Pod Security's version: v1.37
DENIED = f"ValidatingAdmissionPolicy '{NAME}' with binding '{NAME}' denied request: {cluster.ROLLBACK} may "


@pytest.fixture(scope="module")
def rollback():
    """klaxon-rollback's kubectl, with a token made for these tests: the access the approval gate rolls back with."""
    try:
        cluster.ensure_cluster_local()
    except cluster.ClusterError as exc:
        pytest.fail(f"no kind cluster to test: make kind-up first ({exc})")
    cluster.make_rollback_kubeconfig()
    return cluster.rollback_kubectl


def deployment() -> dict:
    return json.loads(cluster.kubectl("get", "deployment", SERVICE, "--output", "json"))


def patch(kubectl, steps: list[dict], *extra: str) -> str:
    return kubectl("patch", "deployment", SERVICE, "--type", "json", "--patch", json.dumps(steps), *extra)


def dry_run(kubectl, steps: list[dict]) -> dict:
    """The Deployment as the cluster would save it after these steps, checked in full but not saved. kubectl v1.36.1's
    patch prints no "(server dry run)" (its scale does), so the check is the cluster's: nothing saved."""
    before = deployment()["metadata"]["generation"]
    would = json.loads(patch(kubectl, steps, "--dry-run=server", "--output", "json"))
    assert deployment()["metadata"]["generation"] == before
    return would


def with_warnings(*args: str) -> subprocess.CompletedProcess:
    """An admin kubectl call on this cluster, as cluster.kubectl makes it, keeping what it prints on stderr: the
    cluster's warnings."""
    cluster.ensure_cluster_local()
    target = ["--kubeconfig", str(cluster.KUBECONFIG), "--context", cluster.CONTEXT, "--namespace", cluster.NAMESPACE]
    target += ["--cache-dir", str(cluster.KUBECONFIG.parent / "cache")]
    done = subprocess.run([cluster.kubectl_binary(), *target, *args], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    return done


# The admission policy


def test_the_policy_is_in_place_bound_to_refuse_and_type_checks_without_a_warning():
    deadline = time.monotonic() + 60  # the API server checks a new policy's expressions in the background
    while True:
        policy = json.loads(cluster.kubectl("get", "validatingadmissionpolicy", NAME, "--output", "json"))
        status = policy.get("status") or {}
        if status.get("observedGeneration") == policy["metadata"]["generation"] or time.monotonic() > deadline:
            break
        time.sleep(2)
    assert status.get("observedGeneration") == policy["metadata"]["generation"]
    # A field the cluster does not know would be a warning here, and would compare nothing.
    assert not (status.get("typeChecking") or {}).get("expressionWarnings"), status
    binding = json.loads(cluster.kubectl("get", "validatingadmissionpolicybinding", NAME, "--output", "json"))
    assert (binding["spec"]["policyName"], binding["spec"]["validationActions"]) == (NAME, ["Deny"])


SCHEMAS = {
    "DeploymentSpec": "io.k8s.api.apps.v1.DeploymentSpec",
    "PodSpec": "io.k8s.api.core.v1.PodSpec",
    "Container": "io.k8s.api.core.v1.Container",
    "EnvVar": "io.k8s.api.core.v1.EnvVar",
    "ObjectMeta": "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta",
}


def test_the_cluster_is_v1_37_0_and_its_own_api_has_exactly_the_fields_the_policy_compares():
    version = json.loads(cluster.kubectl("version", "--output", "json"))["serverVersion"]["gitVersion"]
    assert version == VERSION
    schemas = json.loads(cluster.kubectl("get", "--raw", "/openapi/v3/apis/apps/v1"))["components"]["schemas"]
    assert {kind: set(schemas[full]["properties"]) for kind, full in SCHEMAS.items()} == FIELDS


def test_klaxons_own_rollback_patch_as_klaxon_rollback_still_rolls_a_service_out(rollback, tmp_path):
    deployer = cluster.ClusterDeployer(deploys.DeployLog(tmp_path / "deploys-kind.jsonl"), kubectl=rollback)
    before = deployer.running(SERVICE).settings
    changed = before | {"API_LOG_LEVEL": "debug" if before["API_LOG_LEVEL"] == "info" else "info"}
    try:
        assert deployer.deploy(SERVICE, changed, by="tests/kind: Klaxon's own patch") is not None
        assert deployer.running(SERVICE).settings == changed
    finally:
        deployer.deploy(SERVICE, before, by="tests/kind: put back")
    assert deployer.running(SERVICE).settings == before
    assert [line.by for line in deployer.log.records()] == ["tests/kind: Klaxon's own patch", "tests/kind: put back"]


def test_a_dry_run_of_a_declared_settings_new_value_passes(rollback):
    found = deployment()
    (container,) = found["spec"]["template"]["spec"]["containers"]
    level = {item["name"]: item.get("value") for item in container["env"]}["LOG_LEVEL"]
    value = "debug" if level == "info" else "info"
    would = dry_run(rollback, [step(found, "replace", "{LOG_LEVEL}/value", value)])
    (container,) = would["spec"]["template"]["spec"]["containers"]
    assert {item["name"]: item.get("value") for item in container["env"]}["LOG_LEVEL"] == value


SPEC = "change only the Deployment's pod template"
META = "not change the Deployment's labels, annotations, finalizers or owners"
TEMPLATE = "not change the pod template's labels or annotations"
POD = "change only the pod's containers"
CONTAINERS = "change only the containers' environment"
ENV = "change only the values of the settings its Deployment declares"
SECRET = "patient-dev-secrets"
SETTINGS = WORKLOADS[SERVICE]["spec"]["template"]["metadata"]["annotations"]["klaxon.behavior-settings"]
MADE_UP = {"name": "made-up", "image": "busybox:1.37"}  # never pulled: a dry run, refused before any pod is made

# Each change Klaxon's rollback may not make, as one step of a JSON patch of the payments API's Deployment ({NAME}:
# the place of that variable in its environment), and the rule that refuses it, the first that fails.
REFUSED = {
    "more replicas": (SPEC, "replace", "/spec/replicas", 2),
    "paused": (SPEC, "add", "/spec/paused", True),
    "fewer old revisions kept": (SPEC, "replace", "/spec/revisionHistoryLimit", 0),
    "a label of the Deployment": (META, "add", "/metadata/labels/made-up", "x"),
    "a label of the pods": (TEMPLATE, "add", "/spec/template/metadata/labels/made-up", "x"),
    "one more setting declared": (
        TEMPLATE,
        "replace",
        "/spec/template/metadata/annotations/klaxon.behavior-settings",
        f"{SETTINGS},PROVIDER_URL",
    ),
    "another account": (POD, "add", "/spec/template/spec/serviceAccountName", cluster.ROLLBACK),
    "the node's network": (POD, "add", "/spec/template/spec/hostNetwork", True),
    "a folder of the node": (POD, "add", "/spec/template/spec/volumes/-", {"name": "node", "hostPath": {"path": "/"}}),
    "root": (POD, "replace", "/spec/template/spec/securityContext/runAsUser", 0),
    "an init container": (POD, "add", "/spec/template/spec/initContainers", [MADE_UP]),
    "a second container": (CONTAINERS, "add", "/spec/template/spec/containers/-", MADE_UP),
    "another image": (CONTAINERS, "replace", f"{CONTAINER}/image", "busybox:1.37"),
    "another command": (CONTAINERS, "add", f"{CONTAINER}/command", ["sh", "-c", "id"]),
    "a privileged container": (CONTAINERS, "replace", f"{CONTAINER}/securityContext", {"privileged": True}),
    "a capability added": (CONTAINERS, "replace", f"{CONTAINER}/securityContext/capabilities", {"add": ["SYS_ADMIN"]}),
    "a writable root": (CONTAINERS, "replace", f"{CONTAINER}/securityContext/readOnlyRootFilesystem", False),
    "each key of a Secret": (CONTAINERS, "add", f"{CONTAINER}/envFrom", [{"secretRef": {"name": SECRET}}]),
    "a variable that is no setting": (ENV, "replace", "{PROVIDER_URL}/value", "http://made-up:8000"),
    "a variable added": (ENV, "add", f"{CONTAINER}/env/-", {"name": "MADE_UP", "value": "x"}),
    "a variable taken away": (ENV, "remove", "{PROVIDER_URL}", None),
    "two variables swapped": (ENV, "move", f"{CONTAINER}/env/1", f"{CONTAINER}/env/0"),  # the second from the first
    "another key of the Secret": (ENV, "replace", "{DATABASE_URL}/valueFrom/secretKeyRef/key", "POSTGRES_PASSWORD"),
    "a setting read from a Secret": (
        ENV,
        "replace",
        "{LOG_LEVEL}",
        {"name": "LOG_LEVEL", "valueFrom": {"secretKeyRef": {"name": SECRET, "key": "POSTGRES_PASSWORD"}}},
    ),
}


def step(found: dict, op: str, path: str, value: object) -> dict:
    """One step of a JSON patch, each {NAME} in its path the place of that variable in the Deployment's environment."""
    (container,) = found["spec"]["template"]["spec"]["containers"]
    places = {item["name"]: f"{CONTAINER}/env/{n}" for n, item in enumerate(container["env"])}
    made = {"op": op, "path": path.format(**places)}
    return made if op == "remove" else made | ({"from": value} if op == "move" else {"value": value})


@pytest.mark.parametrize("change", sorted(REFUSED))
def test_the_cluster_refuses_every_other_change_by_klaxons_rollback(rollback, change):
    rule, *made = REFUSED[change]
    found = deployment()
    with pytest.raises(cluster.ClusterError) as refused:
        patch(rollback, [step(found, *made)], "--dry-run=server")
    assert DENIED + rule in str(refused.value)
    assert deployment()["metadata"]["generation"] == found["metadata"]["generation"]


def test_a_refused_change_sent_for_real_is_refused_too_and_changes_nothing(rollback):
    found = deployment()
    try:
        with pytest.raises(cluster.ClusterError, match=re.escape(DENIED + SPEC)):
            patch(rollback, [{"op": "replace", "path": "/spec/replicas", "value": 2}])
    finally:
        if deployment()["spec"]["replicas"] != found["spec"]["replicas"]:  # let through: put back, and the test fails
            cluster.kubectl("scale", "deployment", SERVICE, f"--replicas={found['spec']['replicas']}")
    assert deployment()["metadata"]["generation"] == found["metadata"]["generation"]


def test_the_harness_admin_access_is_not_bound_by_the_policy():
    assert dry_run(cluster.kubectl, [{"op": "replace", "path": "/spec/replicas", "value": 2}])["spec"]["replicas"] == 2


# Pod Security on the namespace

NODE_FOLDER = {"volumes": [{"name": "node", "hostPath": {"path": "/"}}], "containers": [MADE_UP]}


@pytest.mark.parametrize(
    "spec, rule",
    [
        ({"containers": [MADE_UP | {"securityContext": {"privileged": True}}]}, "privileged"),
        ({"hostNetwork": True, "containers": [MADE_UP]}, "host namespaces"),
        (NODE_FOLDER, "hostPath volumes"),
    ],
)
def test_pod_security_refuses_a_pod_that_breaks_baseline(spec, rule):
    made_up = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "made-up", "namespace": cluster.NAMESPACE}}
    with pytest.raises(cluster.ClusterError, match=re.escape(f'violates PodSecurity "baseline:{LEVEL}": {rule}')):
        cluster.kubectl("create", "--dry-run=server", "--filename", "-", stdin=json.dumps(made_up | {"spec": spec}))


def test_every_pod_but_otel_lgtms_meets_restricted_as_the_cluster_checks_it():
    label = "pod-security.kubernetes.io/enforce=restricted"
    done = with_warnings("label", "--dry-run=server", "--overwrite", "namespace", cluster.NAMESPACE, label)
    assert f'violate the new PodSecurity enforce level "restricted:{LEVEL}"' in done.stderr
    named = re.findall(r"^Warning: (\S+?)(?: \(and \d+ other pods?\))?: ", done.stderr, re.MULTILINE)
    assert named and all(name.startswith("otel-lgtm-") for name in named), done.stderr


# Each container's lockdown, from inside it

LOOK = (
    "import os\n"
    "mounts = {line.split()[1]: line.split() for line in open('/proc/mounts')}\n"
    "with open('/tmp/klaxon-lockdown-check', 'w') as out:\n"
    "    out.write('written')\n"
    "os.remove('/tmp/klaxon-lockdown-check')\n"
    "print(os.getuid(), os.getgid(), 'ro' in mounts['/'][3].split(','), mounts['/tmp'][2])\n"
)


def inside(name: str, *command: str) -> str:
    """A command in the service's own container: in its own pod, or for a SIDECARS service, in the pod it shares."""
    where = f"{workload(name)['kind'].lower()}/{SIDECARS.get(name, name)}"
    return cluster.kubectl("exec", where, "--container", name, "--", *command).strip()


@pytest.mark.parametrize("name", sorted(n for n in SERVICES if SERVICES[n]["image"] == PATIENT))
def test_each_python_service_runs_as_10001_on_a_read_only_root_and_writes_only_in_memory(name):
    uid, gid, read_only, tmp = inside(name, "python", "-c", LOOK).split()
    assert (int(uid), read_only, tmp) == (10001, "True", "tmpfs") and int(gid) != 0


@pytest.mark.parametrize(
    "name", sorted(n for n in SERVICES if SERVICES[n]["image"] not in OURS and workload(n)["kind"] != "Job")
)
def test_each_official_image_runs_as_compose_yamls_user(name):
    uid = int(inside(name, "id", "-u"))
    if name in ROOT:
        assert uid == 0
    else:
        assert (uid, int(inside(name, "id", "-g"))) == user_of(name)


def test_every_pod_is_ready_and_none_restarted():
    # The Go receiver's image has no shell to look from: that it is ready, on its read-only root, is the check. A pod
    # on its way out (the payments API's old one, after the rollout above) is not counted.
    for each in json.loads(cluster.kubectl("get", "pods", "--output", "json"))["items"]:
        if each["metadata"].get("deletionTimestamp"):
            continue
        status = each.get("status") or {}
        containers = status.get("containerStatuses") or []
        ready = bool(containers) and all(c.get("ready") for c in containers)
        assert ready or status.get("phase") == "Succeeded", each["metadata"]["name"]
        assert sum(c.get("restartCount", 0) for c in containers) == 0, each["metadata"]["name"]


# What each of Klaxon's accounts may do, as Kubernetes answers for a token of its own (known gap 14 (d): in week 6, a
# scratch script outside the repo checked it).


@pytest.fixture(scope="module")
def reader():
    """klaxon-reader's kubectl, with a token made for these tests: the access Klaxon's tools read the cluster with."""
    try:
        cluster.ensure_cluster_local()
    except cluster.ClusterError as exc:
        pytest.fail(f"no kind cluster to test: make kind-up first ({exc})")
    cluster.make_reader_kubeconfig()
    return cluster.reader_kubectl


def can(kubectl, *question: str) -> bool:
    """kubectl auth can-i, as the account: yes, or no (it exits 1 for no)."""
    try:
        return kubectl("auth", "can-i", *question).strip() == "yes"
    except cluster.ClusterError as exc:
        if " failed (1): " in str(exc):
            return False
        raise


ELSEWHERE = ("--namespace", "default")
ROLLBACK_MAY = [
    (("get", "deployment/payments-api"), True),
    (("patch", "deployment/payments-api"), True),
    (("patch", "deployment/webhook-receiver"), True),
    (("list", "replicasets"), True),
    (("patch", "deployment/redis"), False),  # not one of our four
    (("patch", "statefulset/fake-provider"), False),
    (("update", "deployment/payments-api"), False),
    (("delete", "deployment/payments-api"), False),
    (("create", "deployments"), False),
    (("patch", "deployment/payments-api", "--subresource=scale"), False),
    (("get", "secrets"), False),
    (("get", "pods"), False),
    (("create", "pods", "--subresource=exec"), False),
    (("patch", "deployment/payments-api", *ELSEWHERE), False),
]
READER_MAY = [
    (("get", "pods"), True),
    (("list", "events"), True),
    (("watch", "deployments"), True),
    (("get", "statefulset/postgres"), True),
    (("get", "secrets"), False),
    (("get", "configmaps"), False),
    (("get", "pods", "--subresource=log"), False),
    (("create", "pods", "--subresource=exec"), False),
    (("patch", "deployment/payments-api"), False),
    (("delete", "pods"), False),
    (("list", "pods", *ELSEWHERE), False),
]


@pytest.mark.parametrize("question, allowed", ROLLBACK_MAY, ids=[" ".join(q) for q, _ in ROLLBACK_MAY])
def test_klaxons_rollback_may_patch_and_read_only_our_four_deployments(rollback, question, allowed):
    assert can(rollback, *question) is allowed


@pytest.mark.parametrize("question, allowed", READER_MAY, ids=[" ".join(q) for q, _ in READER_MAY])
def test_klaxons_tools_may_only_read_the_workloads_pods_and_events(reader, question, allowed):
    assert can(reader, *question) is allowed

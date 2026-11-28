"""预热服务端到端测试：通过 ASGI 测试客户端走完整 HTTP 流程。"""

from __future__ import annotations

import os
import tempfile

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(monkeypatch):
    tmpdir = tempfile.mkdtemp(prefix="preheat-test-")
    monkeypatch.setenv("PREHEAT_DATA_DIR", tmpdir)
    monkeypatch.setenv("PREHEAT_NODE_COUNT", "4")

    # 延迟导入，确保环境变量生效
    from app.main import app

    with TestClient(app) as c:
        yield c, tmpdir


def _layers(client):
    resp = client.get("/api/v1/samples")
    assert resp.status_code == 200
    return resp.json()["layers"], resp.json()["requests"]


def test_samples_are_validated_and_listed(client):
    c, data_dir = client
    manifest, _ = _layers(c)
    assert len(manifest) == 5
    for item in manifest:
        path = os.path.join(data_dir, "registry", "blobs", item["digest"])
        assert os.path.getsize(path) == item["size"]


def test_direct_happy_path_transfers_and_charges(client):
    c, _ = client
    _, requests = _layers(c)
    resp = c.post("/api/v1/rounds", json=requests["1_direct"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["feasible"] is True
    assert body["status"] == "completed"
    assert body["missing_layers"] == []
    assert len(body["plan"]) == 5
    assert all(t["source"] == "registry" and t["destination"] == "node-0" for t in body["plan"])

    node0 = next(n for n in body["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True
    assert all(layer["present"] for layer in node0["layers"])

    total = sum(item["size"] for item in _layers(c)[0])
    assert body["sources"]["registry"]["sent"] == total
    assert body["sources"]["registry"]["remaining"] == 100
    # 节点没有转发，实发为 0
    assert all(body["sources"][f"node-{i}"]["sent"] == 0 for i in range(4))


def test_relay_uses_non_target_node_as_intermediate(client):
    c, data_dir = client
    layers, requests = _layers(c)
    resp = c.post("/api/v1/rounds", json=requests["2_relay"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["feasible"] is True
    # node-1 必须实际参与中转，且 registry 不能直达 node-0
    assert all(not (t["source"] == "registry" and t["destination"] == "node-0") for t in body["plan"])
    assert any(t["source"] == "node-1" and t["destination"] == "node-0" for t in body["plan"])
    # 仓库把五层送到中转节点 node-1（一跳 total），node-1 再转发五层（又一跳 total）
    total_size = sum(item["size"] for item in layers)
    assert body["sources"]["registry"]["sent"] == total_size
    assert body["sources"]["node-1"]["sent"] == total_size
    node0 = next(n for n in body["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True

    # 落盘核对：node-1 与 node-0 上的 blob 文件都存在
    for item in layers:
        assert os.path.isfile(os.path.join(data_dir, "nodes/node-0/blobs", item["digest"]))
        assert os.path.isfile(os.path.join(data_dir, "nodes/node-1/blobs", item["digest"]))


def test_infeasible_reports_missing_and_transfers_nothing(client):
    c, data_dir = client
    _, requests = _layers(c)
    before = {
        n: sorted(os.listdir(os.path.join(data_dir, "nodes", n, "blobs")))
        for n in ("node-0", "node-1", "node-2", "node-3")
    }
    resp = c.post("/api/v1/rounds", json=requests["3_infeasible"])
    assert resp.status_code == 200
    body = resp.json()
    assert body["feasible"] is False
    assert body["status"] == "infeasible"
    assert body["plan"] == []
    assert set(body["missing_layers"]) == {layer["digest"] for layer in _layers(c)[0]}
    assert all(usage["sent"] == 0 for usage in body["sources"].values())
    # 确实没传任何文件
    for n in ("node-0", "node-1", "node-2", "node-3"):
        after = sorted(os.listdir(os.path.join(data_dir, "nodes", n, "blobs")))
        assert after == before[n]


def test_interrupt_discards_partial_and_retry_succeeds(client):
    c, data_dir = client
    layers, requests = _layers(c)
    first_layer = layers[0]

    resp = c.post("/api/v1/rounds", json=requests["4_interrupt"])
    body = resp.json()
    assert body["status"] == "interrupted"
    interrupted = body["attempts"][0]["interrupted_transfer"]
    assert interrupted["bytes_sent"] == 50
    assert interrupted["status"] == "interrupted"

    # 半成品被丢弃：node-0 上没有任何 .part，也没有完整层
    node0_dir = os.path.join(data_dir, "nodes/node-0/blobs")
    assert os.listdir(node0_dir) == []
    # 已发字节照计
    assert body["sources"]["registry"]["sent"] == 50

    # 重试：无新中断，按剩余额度重新规划
    retry = c.post("/api/v1/rounds/retry", json={})
    assert retry.status_code == 200, retry.text
    rbody = retry.json()
    assert rbody["status"] == "completed"
    assert rbody["feasible"] is True
    total = sum(item["size"] for item in layers)
    # 中断的 50 字节 + 重试成功的完整五层
    assert rbody["sources"]["registry"]["sent"] == 50 + total
    assert len(rbody["attempts"]) == 2
    node0 = next(n for n in rbody["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True


def test_retry_without_active_round_rejected(client):
    c, _ = client
    resp = c.post("/api/v1/rounds/retry", json={})
    assert resp.status_code == 400


def test_rejects_bad_digest_and_unknown_node(client):
    c, _ = client
    layers, _ = _layers(c)
    bad = {
        "layers": [{"digest": "not-a-sha256", "size": 10}],
        "target_node": "node-0",
        "direction": "both",
        "caps": {"registry": 9999},
    }
    assert c.post("/api/v1/rounds", json=bad).status_code == 422

    unknown = {
        "layers": [{"digest": layers[0]["digest"], "size": layers[0]["size"]}],
        "target_node": "node-9",
        "direction": "both",
        "caps": {"registry": 9999},
    }
    assert c.post("/api/v1/rounds", json=unknown).status_code == 400

    wrong_size = {
        "layers": [{"digest": layers[0]["digest"], "size": layers[0]["size"] + 1}],
        "target_node": "node-0",
        "direction": "both",
        "caps": {"registry": 9999},
    }
    assert c.post("/api/v1/rounds", json=wrong_size).status_code == 400


def test_direction_registry_only_blocks_node_relay(client):
    c, _ = client
    layers, _ = _layers(c)
    total = sum(item["size"] for item in layers)
    # 仓库额度只够两层，又禁止节点转发 -> 无解
    body_req = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-0",
        "direction": "registry_to_node",
        "caps": {
            "registry": layers[0]["size"] + layers[1]["size"],
            "node-0": 0,
            "node-1": total,
            "node-2": 0,
            "node-3": 0,
        },
    }
    resp = c.post("/api/v1/rounds", json=body_req)
    assert resp.json()["status"] == "infeasible"


def test_status_endpoint_tracks_ready_and_missing(client):
    c, _ = client
    layers, requests = _layers(c)
    c.post("/api/v1/rounds", json=requests["1_direct"])
    status = c.get("/api/v1/status").json()
    assert status["active"] is False
    node0 = next(n for n in status["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True
    node1 = next(n for n in status["nodes"] if n["node_id"] == "node-1")
    assert node1["ready"] is False
    assert all(not layer["present"] for layer in node1["layers"])
    assert status["sources"]["registry"]["sent"] == sum(x["size"] for x in layers)


def test_retry_with_depleted_quota_reports_infeasible_without_double_charge(client):
    c, _ = client
    layers, _ = _layers(c)
    total = sum(item["size"] for item in layers)
    body = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-0",
        "direction": "both",
        # 总额度只比五层总量多 30，第一笔发 50 字节断流后，剩余额度差 20 无法补齐
        "caps": {"registry": total + 30, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
        "interrupt": {"transfer_index": 0, "fail_after_bytes": 50},
    }
    first = c.post("/api/v1/rounds", json=body).json()
    assert first["status"] == "interrupted"
    assert first["sources"]["registry"]["sent"] == 50

    retry = c.post("/api/v1/rounds/retry", json={}).json()
    assert retry["status"] == "infeasible"
    assert retry["feasible"] is False
    assert retry["plan"] == []
    # 无解不传文件，已发 50 字节照计且不重复扣账
    assert retry["sources"]["registry"]["sent"] == 50
    assert len(retry["missing_layers"]) == 5


def test_repeated_submit_is_idempotent_for_existing_layers(client):
    c, _ = client
    _, requests = _layers(c)
    first = c.post("/api/v1/rounds", json=requests["1_direct"]).json()
    total = sum(usage["sent"] for usage in first["sources"].values())
    # 再开一轮相同请求：层已在 node-0 且校验通过，计划为空、不重复扣账
    second = c.post("/api/v1/rounds", json=requests["1_direct"]).json()
    assert second["plan"] == []
    assert all(usage["sent"] == 0 for usage in second["sources"].values())
    assert total > 0


def test_reset_clears_nodes(client):
    c, data_dir = client
    _, requests = _layers(c)
    c.post("/api/v1/rounds", json=requests["1_direct"])
    assert os.listdir(os.path.join(data_dir, "nodes/node-0/blobs"))
    resp = c.post("/api/v1/admin/reset")
    assert resp.status_code == 200
    for n in ("node-0", "node-1", "node-2", "node-3"):
        assert os.listdir(os.path.join(data_dir, "nodes", n, "blobs")) == []
    # 仓库样例仍在
    assert len(os.listdir(os.path.join(data_dir, "registry/blobs"))) == 5


# ---------- 坏层（内容损坏、文件名与长度不变）场景 ----------

def _corrupt_blob(path: str, size: int) -> None:
    """把 blob 改写成同长度的坏内容（模拟节点上镜像层损坏）。"""
    with open(path, "wb") as fh:
        fh.write(b"\xff" * size)


def _registry_blob(data_dir, digest):
    return os.path.join(data_dir, "registry", "blobs", digest)


def _node_blob(data_dir, node_id, digest):
    return os.path.join(data_dir, "nodes", node_id, "blobs", digest)


def test_corrupted_target_layer_is_detected_and_refetched(client):
    """目标节点上的层内容坏了（长度不变）：重新提交应检出坏层并重传，而不是报已完成。"""
    c, data_dir = client
    layers, requests = _layers(c)
    total = sum(item["size"] for item in layers)

    first = c.post("/api/v1/rounds", json=requests["1_direct"]).json()
    assert first["status"] == "completed"

    # 篡改 node-0 上的第一层：文件名与长度都不变，内容坏掉
    victim = layers[0]
    _corrupt_blob(_node_blob(data_dir, "node-0", victim["digest"]), victim["size"])

    resp = c.post("/api/v1/rounds", json=requests["1_direct"])
    assert resp.status_code == 200, resp.text
    body = resp.json()
    # 坏层被检出 → 只重传这一层，其余四层不重传不扣账
    assert body["status"] == "completed"
    assert [t["digest"] for t in body["plan"]] == [victim["digest"]]
    assert body["plan"][0]["source"] == "registry"
    assert body["sources"]["registry"]["sent"] == victim["size"]
    # 规划验读：目标 5 层各读一遍（含坏层）+ 仓库上该层一遍；跳过其他节点副本
    assert body["verified_bytes"] == total + victim["size"]
    node0 = next(n for n in body["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True
    # 落盘内容已修复
    from app.store import LocalStore
    assert LocalStore.sha256_file(_node_blob(data_dir, "node-0", victim["digest"])) == victim["digest"]


def test_registry_direct_skips_relay_copy_verification(client):
    """仓库能直发备齐时，规划不验读任何中转副本。"""
    c, _ = client
    layers, requests = _layers(c)
    total = sum(item["size"] for item in layers)

    # 先让 node-0 / node-1 都持有全部层（中转场景）
    relay = c.post("/api/v1/rounds", json=requests["2_relay"]).json()
    assert relay["status"] == "completed"

    # 新目标 node-2，仓库额度充足：应全部直发，且不去读 node-0/node-1 的副本
    req = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-2",
        "direction": "both",
        "caps": {"registry": total + 100, "node-0": 0, "node-1": 0, "node-2": 0, "node-3": 0},
    }
    body = c.post("/api/v1/rounds", json=req).json()
    assert body["status"] == "completed"
    assert all(t["source"] == "registry" and t["destination"] == "node-2" for t in body["plan"])
    # 只验读了仓库上的 5 层（node-2 上没有文件，节点副本被跳过）
    assert body["verified_bytes"] == total


def test_corrupted_source_replicas_are_skipped_for_good_copy(client):
    """仓库与 node-0 的副本都坏了：规划改用完好的 node-1 副本。"""
    c, data_dir = client
    layers, requests = _layers(c)
    total = sum(item["size"] for item in layers)

    relay = c.post("/api/v1/rounds", json=requests["2_relay"]).json()
    assert relay["status"] == "completed"  # node-0、node-1 各持 5 层

    # 第一层在 registry 与 node-0 上都坏掉，只剩 node-1 的完好副本
    victim = layers[0]
    _corrupt_blob(_registry_blob(data_dir, victim["digest"]), victim["size"])
    _corrupt_blob(_node_blob(data_dir, "node-0", victim["digest"]), victim["size"])

    req = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-2",
        "direction": "both",
        "caps": {
            "registry": total,
            "node-0": total,
            "node-1": total,
            "node-2": 0,
            "node-3": 0,
        },
    }
    resp = c.post("/api/v1/rounds", json=req)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "completed"
    # 坏层从 node-1 的完好副本发出，其余四层仍由仓库直发
    by_digest = {t["digest"]: t for t in body["plan"]}
    assert by_digest[victim["digest"]]["source"] == "node-1"
    assert by_digest[victim["digest"]]["destination"] == "node-2"
    assert all(
        t["source"] == "registry" for d, t in by_digest.items() if d != victim["digest"]
    )
    assert body["sources"]["registry"]["sent"] == total - victim["size"]
    assert body["sources"]["node-1"]["sent"] == victim["size"]
    # 规划验读：仓库 5 层 + node-0 5 层 + node-1 5 层（坏副本同样被读并排除）
    assert body["verified_bytes"] == 3 * total
    node2 = next(n for n in body["nodes"] if n["node_id"] == "node-2")
    assert node2["ready"] is True


def test_copy_verification_failure_marks_interrupted_then_retry(client, monkeypatch):
    """复制后校验失败：丢弃临时文件、记为中断、实发字节照计；重试改用完好副本成功。"""
    c, data_dir = client
    layers, requests = _layers(c)
    total = sum(item["size"] for item in layers)

    # node-1 先备齐 5 层，作为后续重试的完好副本来源
    warm = dict(requests["1_direct"])
    warm["target_node"] = "node-1"
    assert c.post("/api/v1/rounds", json=warm).json()["status"] == "completed"

    # 在第一笔传输执行前篡改该笔的来源副本（规划验证通过之后才坏）
    store = c.app.state.store
    original_transfer = store.transfer
    corrupted: list[str] = []

    def sabotaged_transfer(**kwargs):
        if not corrupted:
            corrupted.append(kwargs["digest"])
            _corrupt_blob(_registry_blob(data_dir, kwargs["digest"]), kwargs["size"])
        return original_transfer(**kwargs)

    monkeypatch.setattr(store, "transfer", sabotaged_transfer)

    req = {
        "layers": [{"digest": x["digest"], "size": x["size"]} for x in layers],
        "target_node": "node-0",
        "direction": "both",
        "caps": {
            "registry": total + 100,
            "node-0": 0,
            "node-1": total,
            "node-2": 0,
            "node-3": 0,
        },
    }
    first = c.post("/api/v1/rounds", json=req).json()
    assert first["status"] == "interrupted"
    bad_digest = corrupted[0]
    bad_size = next(x["size"] for x in layers if x["digest"] == bad_digest)
    interrupted = first["attempts"][0]["interrupted_transfer"]
    # 复制后校验失败 → 记为中断，实发字节（整层）计入来源用量
    assert "SHA-256" in interrupted["reason"]
    assert interrupted["bytes_sent"] == bad_size
    assert first["sources"]["registry"]["sent"] == bad_size
    # 临时文件已丢弃，目标上没有该层
    assert not os.path.exists(_node_blob(data_dir, "node-0", bad_digest))
    assert not os.path.exists(_node_blob(data_dir, "node-0", bad_digest) + ".part")

    # 重试：仓库副本已坏 → 规划改用 node-1 的完好副本，其余层仍由仓库直发
    retry = c.post("/api/v1/rounds/retry", json={}).json()
    assert retry["status"] == "completed", retry
    by_digest = {t["digest"]: t for t in retry["plan"]}
    assert by_digest[bad_digest]["source"] == "node-1"
    # 仓库累计实发 = 失败那笔的整层 + 其余四层；node-1 转发坏层一份
    assert retry["sources"]["registry"]["sent"] == bad_size + (total - bad_size)
    assert retry["sources"]["node-1"]["sent"] == bad_size
    node0 = next(n for n in retry["nodes"] if n["node_id"] == "node-0")
    assert node0["ready"] is True
    assert len(retry["attempts"]) == 2

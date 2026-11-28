"""轮次状态机：校验请求、调用规划器、执行真实文件传输并记账。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from .errors import PreheatError
from .models import (
    AttemptReport,
    InterruptSpec,
    LayerInfo,
    LayerSpec,
    NodeStatus,
    PlanTransferView,
    RoundRequest,
    RoundResponse,
    SourceUsage,
    StatusResponse,
)
from .planner import Infeasible, PlannedTransfer, plan_round
from .store import REGISTRY, LocalStore


@dataclass
class RoundState:
    round_id: int
    request: RoundRequest
    caps: dict[str, int]
    sent: dict[str, int] = field(default_factory=dict)
    attempts: list[AttemptReport] = field(default_factory=list)
    status: str = "interrupted"  # completed | interrupted | infeasible
    active: bool = True
    last_note: str | None = None


class _VerifyCache:
    """一次请求处理内的层内容验证缓存。

    同一 (holder, digest) 副本的正文最多读一遍；``bytes_read`` 累计实际验读字节数。
    传输成功/失败后通过 :meth:`mark` 就地更新目标副本状态，避免重复读盘。
    """

    def __init__(self, store: LocalStore):
        self._store = store
        self._cache: dict[tuple[str, str], tuple[bool, str | None]] = {}
        self.bytes_read = 0

    def verify(self, holder: str, digest: str, size: int) -> tuple[bool, str | None]:
        key = (holder, digest)
        if key not in self._cache:
            ok, reason, read = self._store.verify_blob(holder, digest, size)
            self.bytes_read += read
            self._cache[key] = (ok, reason)
        return self._cache[key]

    def ok(self, holder: str, digest: str, size: int) -> bool:
        return self.verify(holder, digest, size)[0]

    def mark(self, holder: str, digest: str, ok: bool, reason: str | None = None) -> None:
        self._cache[(holder, digest)] = (ok, reason)


class RoundManager:
    def __init__(self, store: LocalStore):
        self.store = store
        self._lock = asyncio.Lock()
        self._round: RoundState | None = None
        self._next_id = 1

    # ---------- 对外入口 ----------

    async def submit(self, request: RoundRequest) -> RoundResponse:
        async with self._lock:
            self._validate_request(request)
            caps = self._initial_caps(request)
            round_id = self._next_id
            self._next_id += 1
            state = RoundState(
                round_id=round_id,
                request=request,
                caps=caps,
                sent={k: 0 for k in caps},
            )
            self._round = state
            return self._run_attempt(state, request.interrupt)

    async def retry(self, interrupt: InterruptSpec | None) -> RoundResponse:
        async with self._lock:
            if self._round is None or not self._round.active:
                raise PreheatError("当前没有可重试的轮次（先提交一轮预热）")
            return self._run_attempt(self._round, interrupt)

    async def status(self) -> StatusResponse:
        async with self._lock:
            return self._status()

    async def reset(self, wipe_registry: bool) -> dict:
        async with self._lock:
            if wipe_registry:
                self.store.reset_all()
            else:
                self.store.reset_nodes()
            self._round = None
            self._next_id = 1
            return {"reset": "all" if wipe_registry else "nodes", "ok": True}

    # ---------- 校验 ----------

    def _validate_request(self, request: RoundRequest) -> None:
        self.store.require_node(request.target_node)
        digests = [layer.digest for layer in request.layers]
        if len(set(digests)) != len(digests):
            raise PreheatError("layers 中存在重复 digest")
        for layer in request.layers:
            actual_size = self.store.registry_layer_size(layer.digest)
            if actual_size is None:
                raise PreheatError(
                    f"层 {layer.digest[:12]}… 在仓库中不存在，请先通过样例初始化或上传 blob"
                )
            if actual_size != layer.size:
                raise PreheatError(
                    f"层 {layer.digest[:12]}… 字节数不符: 请求声明 {layer.size}，仓库实际 {actual_size}"
                )

    def _initial_caps(self, request: RoundRequest) -> dict[str, int]:
        caps = {REGISTRY: request.caps[REGISTRY]}
        for node_id in self.store.node_ids:
            caps[node_id] = request.caps.get(node_id, 0)
        return caps

    # ---------- 规划 + 执行 ----------

    def _run_attempt(self, state: RoundState, interrupt: InterruptSpec | None) -> RoundResponse:
        request = state.request
        sizes = {layer.digest: layer.size for layer in request.layers}
        remaining = {k: state.caps[k] - state.sent.get(k, 0) for k in state.caps}
        blocked = (
            frozenset(tuple(link) for link in request.blocked_links)
            if request.blocked_links
            else frozenset()
        )

        # 规划前快照：只验读清单内的层，同一副本正文最多读一遍
        cache = _VerifyCache(self.store)
        holders = self._snapshot_holders(request, remaining, blocked, cache)
        verified_bytes = cache.bytes_read

        try:
            plan = plan_round(
                layers=request.layers,
                target_node=request.target_node,
                node_ids=self.store.node_ids,
                holders=holders,
                remaining_caps=remaining,
                sizes=sizes,
                direction=request.direction,
                blocked_links=blocked,
            )
        except Infeasible as exc:
            state.status = "infeasible"
            state.last_note = exc.reason
            # 无解：本次不传任何文件
            return self._response(state, plan=[], feasible=False, note=exc.reason,
                                  verified_bytes=verified_bytes, cache=cache)

        attempt_no = len(state.attempts) + 1
        transfers_log: list[dict] = []
        interrupted_record: dict | None = None
        attempt_status = "completed"

        for index, transfer in enumerate(plan):
            fail_after = None
            if interrupt is not None and interrupt.matches(
                index, transfer.source, transfer.destination
            ):
                fail_after = interrupt.fail_after_bytes

            result = self.store.transfer(
                source=transfer.source,
                destination=transfer.destination,
                digest=transfer.digest,
                size=transfer.size,
                fail_after=fail_after,
            )
            # 已发出的字节照计（包括断流/校验失败时的半成品字节）
            state.sent[transfer.source] = state.sent.get(transfer.source, 0) + result.bytes_sent
            # 就地更新验证缓存：成功落盘的层视为完好；中断的层目标上不可用
            if result.completed and not result.interrupted:
                cache.mark(transfer.destination, transfer.digest, True)
            elif result.interrupted:
                cache.mark(transfer.destination, transfer.digest, False)
            record = {
                "index": index,
                "source": transfer.source,
                "destination": transfer.destination,
                "digest": transfer.digest,
                "size": transfer.size,
                "bytes_sent": result.bytes_sent,
                "status": "interrupted" if result.interrupted else "completed",
            }
            if result.reason:
                record["reason"] = result.reason
            transfers_log.append(record)

            if result.interrupted:
                attempt_status = "interrupted"
                interrupted_record = record
                break

        state.attempts.append(
            AttemptReport(
                attempt=attempt_no,
                status=attempt_status,
                transfers=transfers_log,
                interrupted_transfer=interrupted_record,
            )
        )

        if attempt_status == "interrupted":
            state.status = "interrupted"
            reason = interrupted_record.get("reason") or "断流"
            note = (
                f"第 {attempt_no} 次尝试在传输 {interrupted_record['source']} -> "
                f"{interrupted_record['destination']} 时中断（{reason}），"
                f"已发 {interrupted_record['bytes_sent']} 字节照计、半成品已丢弃；"
                f"可调用 /retry 按剩余额度重新规划"
            )
            state.last_note = note
            return self._response(state, plan=plan, feasible=False, note=note,
                                  verified_bytes=verified_bytes, cache=cache)

        state.status = "completed"
        state.active = False
        state.last_note = None
        return self._response(state, plan=plan, feasible=True,
                              verified_bytes=verified_bytes, cache=cache)

    # ---------- 快照与状态汇总 ----------

    def _snapshot_holders(
        self,
        request: RoundRequest,
        remaining: dict[str, int],
        blocked: frozenset[tuple[str, str]],
        cache: _VerifyCache,
    ) -> dict[str, frozenset[str]]:
        """核对清单内的层，返回各来源当前持有的**完好**层集合。

        验读原则：
        * 只读清单内的层；同一副本经 ``cache`` 去重，正文最多读一遍；
        * 目标节点已有的完好层，不再核对其他副本（该层无需传输）；
        * 仓库按原方向/链路/余额能直发备齐时，跳过所有中转副本的核对；
        * 方向不允许发送的来源（registry 或节点）不核对。
        """
        target = request.target_node
        registry_may_send = request.direction in ("registry_to_node", "both")
        node_may_send = request.direction in ("node_to_node", "both")

        holders: dict[str, set[str]] = {REGISTRY: set()}
        for node_id in self.store.node_ids:
            holders[node_id] = set()

        # 1) 目标节点：清单内每层核对长度 + SHA-256，坏层视为缺失
        missing: list[LayerSpec] = []
        for layer in request.layers:
            if cache.ok(target, layer.digest, layer.size):
                holders[target].add(layer.digest)
            else:
                missing.append(layer)
        if not missing:
            return {k: frozenset(v) for k, v in holders.items()}

        # 2) 仓库副本（仅当方向允许仓库发送时才可能用得上）
        registry_ready: set[str] = set()
        if registry_may_send:
            for layer in missing:
                if cache.ok(REGISTRY, layer.digest, layer.size):
                    holders[REGISTRY].add(layer.digest)
                    registry_ready.add(layer.digest)

        # 3) 仓库直发即可备齐（方向、链路、余额都满足）→ 跳过所有中转副本核对
        need = sum(layer.size for layer in missing)
        if (
            registry_may_send
            and (REGISTRY, target) not in blocked
            and len(registry_ready) == len(missing)
            and remaining.get(REGISTRY, 0) >= need
        ):
            return {k: frozenset(v) for k, v in holders.items()}

        # 4) 需要中转/转发：核对非目标节点上缺失层的副本（坏副本不参与规划）
        if node_may_send:
            for node_id in self.store.node_ids:
                if node_id == target:
                    continue
                for layer in missing:
                    if cache.ok(node_id, layer.digest, layer.size):
                        holders[node_id].add(layer.digest)
        return {k: frozenset(v) for k, v in holders.items()}

    def _node_layers(
        self, node_id: str, layers: list[LayerSpec], cache: _VerifyCache
    ) -> list[LayerInfo]:
        infos: list[LayerInfo] = []
        for layer in layers:
            ok, reason = cache.verify(node_id, layer.digest, layer.size)
            infos.append(
                LayerInfo(
                    digest=layer.digest,
                    size=layer.size,
                    present=ok,
                    missing_reason=None if ok else reason,
                )
            )
        return infos

    def _missing_at_target(self, state: RoundState, cache: _VerifyCache) -> list[str]:
        target = state.request.target_node
        return [
            layer.digest
            for layer in state.request.layers
            if not cache.ok(target, layer.digest, layer.size)
        ]

    def _node_statuses(self, state: RoundState, cache: _VerifyCache) -> list[NodeStatus]:
        result: list[NodeStatus] = []
        for node_id in self.store.node_ids:
            infos = self._node_layers(node_id, state.request.layers, cache)
            ready = all(info.present for info in infos)
            result.append(
                NodeStatus(
                    node_id=node_id,
                    ready=ready,
                    layers=infos,
                    sent_bytes=state.sent.get(node_id, 0),
                    remaining_cap=state.caps[node_id] - state.sent.get(node_id, 0),
                )
            )
        return result

    def _source_usage(self, state: RoundState) -> dict[str, SourceUsage]:
        return {
            source: SourceUsage(
                cap=state.caps[source],
                sent=state.sent.get(source, 0),
                remaining=state.caps[source] - state.sent.get(source, 0),
            )
            for source in state.caps
        }

    def _response(
        self,
        state: RoundState,
        plan: list[PlannedTransfer],
        feasible: bool,
        note: str | None = None,
        verified_bytes: int = 0,
        cache: _VerifyCache | None = None,
    ) -> RoundResponse:
        cache = cache or _VerifyCache(self.store)
        return RoundResponse(
            round_id=state.round_id,
            feasible=feasible,
            status=state.status,
            target_node=state.request.target_node,
            missing_layers=self._missing_at_target(state, cache),
            plan=[
                PlanTransferView(
                    index=i,
                    source=t.source,
                    destination=t.destination,
                    digest=t.digest,
                    size=t.size,
                )
                for i, t in enumerate(plan)
            ],
            verified_bytes=verified_bytes,
            attempts=list(state.attempts),
            nodes=self._node_statuses(state, cache),
            sources=self._source_usage(state),
            note=note,
        )

    def _status(self) -> StatusResponse:
        if self._round is None:
            return StatusResponse(
                round_id=None,
                active=False,
                target_node=None,
                direction=None,
                layers=[],
                feasible=None,
                status=None,
                verified_bytes=0,
                nodes=[],
                sources={},
                attempts=[],
            )
        state = self._round
        cache = _VerifyCache(self.store)
        nodes = self._node_statuses(state, cache)
        return StatusResponse(
            round_id=state.round_id,
            active=state.active,
            target_node=state.request.target_node,
            direction=state.request.direction,
            layers=state.request.layers,
            feasible=(state.status == "completed"),
            status=state.status,
            verified_bytes=cache.bytes_read,
            nodes=nodes,
            sources=self._source_usage(state),
            attempts=list(state.attempts),
        )

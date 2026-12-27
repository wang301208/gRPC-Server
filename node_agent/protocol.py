from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional

DEFAULT_PROTOCOL_VERSION = "v1"
LEGACY_DICT_BASE_MAJOR = 1
LEGACY_DICT_CURRENT_MINOR = 2
LEGACY_DICT_SUPPORTED_MINOR_WINDOW = 2


def _parse_protocol_version(protocol_version: str) -> tuple[int, int]:
    """解析协议版本号，兼容 v1 / v1.2 两种写法。"""
    normalized = protocol_version.strip().lower()
    if not normalized.startswith("v"):
        raise ValueError(f"非法 protocol_version: {protocol_version}")

    raw = normalized[1:]
    parts = raw.split(".")
    if len(parts) == 1:
        return int(parts[0]), 0
    if len(parts) == 2:
        return int(parts[0]), int(parts[1])
    raise ValueError(f"非法 protocol_version: {protocol_version}")


def validate_legacy_protocol_version(protocol_version: str) -> None:
    """校验旧字典协议版本是否仍在兼容窗口内。"""
    major, minor = _parse_protocol_version(protocol_version)
    if major != LEGACY_DICT_BASE_MAJOR:
        raise ValueError(
            f"旧字典协议仅兼容 v{LEGACY_DICT_BASE_MAJOR}.x，当前收到 {protocol_version}"
        )

    min_minor = LEGACY_DICT_CURRENT_MINOR - LEGACY_DICT_SUPPORTED_MINOR_WINDOW
    if minor < min_minor or minor > LEGACY_DICT_CURRENT_MINOR:
        raise ValueError(
            "旧字典协议版本已超出兼容窗口，"
            f"仅支持 v{LEGACY_DICT_BASE_MAJOR}.{min_minor} ~ "
            f"v{LEGACY_DICT_BASE_MAJOR}.{LEGACY_DICT_CURRENT_MINOR}"
        )


@dataclass(slots=True)
class TaskSubmitMessage:
    task_id: str
    command: list[str]
    task_type: str
    require_gpu: bool = False
    prefer_gpu: bool = False
    priority: int = 0
    timeout_sec: float = 0
    resource_request: Dict[str, int] = field(
        default_factory=lambda: {
            "cpu_cores": 1,
            "memory_mb": 256,
            "gpu_vram_mb": 0,
        }
    )
    env: Dict[str, str] = field(default_factory=dict)
    workdir: str = ""
    protocol_version: str = DEFAULT_PROTOCOL_VERSION


@dataclass(slots=True)
class TaskCancelMessage:
    task_id: str
    protocol_version: str = DEFAULT_PROTOCOL_VERSION


@dataclass(slots=True)
class TaskSyncRequestMessage:
    protocol_version: str = DEFAULT_PROTOCOL_VERSION


@dataclass(slots=True)
class DeployRequestMessage:
    service_name: str
    workdir: str
    deploy_type: str = "service"
    command: Optional[list[str]] = None
    require_gpu: bool = False
    env: Dict[str, str] = field(default_factory=dict)
    protocol_version: str = DEFAULT_PROTOCOL_VERSION


@dataclass(slots=True)
class CloseMessage:
    protocol_version: str = DEFAULT_PROTOCOL_VERSION


@dataclass(slots=True)
class ControlRequestEnvelope:
    task_submit: Optional[TaskSubmitMessage] = None
    task_cancel: Optional[TaskCancelMessage] = None
    task_sync_request: Optional[TaskSyncRequestMessage] = None
    deploy_request: Optional[DeployRequestMessage] = None
    close: Optional[CloseMessage] = None

    def which_oneof(self) -> str:
        if self.task_submit is not None:
            return "task_submit"
        if self.task_cancel is not None:
            return "task_cancel"
        if self.task_sync_request is not None:
            return "task_sync_request"
        if self.deploy_request is not None:
            return "deploy_request"
        if self.close is not None:
            return "close"
        raise ValueError("ControlRequest 未设置任何 oneof 字段")


# 兼容旧字典协议输入，统一映射到 oneof 结构。
def parse_legacy_request(message: Dict[str, Any]) -> ControlRequestEnvelope:
    protocol_version = message.get("protocol_version") or DEFAULT_PROTOCOL_VERSION
    validate_legacy_protocol_version(protocol_version)
    # 兼容策略：仅新增字段，旧客户端缺失新增字段时使用稳定默认值。
    msg_type = message.get("type")
    if msg_type == "task_submit":
        task = message.get("task", {})
        resource_request = dict(task.get("resource_request") or {})
        return ControlRequestEnvelope(
            task_submit=TaskSubmitMessage(
                task_id=task["task_id"],
                command=list(task["command"]),
                task_type=task["task_type"],
                require_gpu=task.get("require_gpu", False),
                prefer_gpu=task.get("prefer_gpu", False),
                priority=int(task.get("priority", 0)),
                timeout_sec=float(task.get("timeout_sec", 0)),
                resource_request={
                    "cpu_cores": int(resource_request.get("cpu_cores", 1)),
                    "memory_mb": int(resource_request.get("memory_mb", 256)),
                    "gpu_vram_mb": int(resource_request.get("gpu_vram_mb", 0)),
                },
                env=dict(task.get("env") or {}),
                workdir=str(task.get("workdir") or ""),
                protocol_version=protocol_version,
            )
        )

    if msg_type == "task_cancel":
        return ControlRequestEnvelope(
            task_cancel=TaskCancelMessage(
                task_id=message["task_id"],
                protocol_version=protocol_version,
            )
        )

    if msg_type == "task_sync":
        return ControlRequestEnvelope(
            task_sync_request=TaskSyncRequestMessage(protocol_version=protocol_version)
        )

    if msg_type == "deploy":
        deploy = message.get("deploy", {})
        return ControlRequestEnvelope(
            deploy_request=DeployRequestMessage(
                service_name=deploy["service_name"],
                workdir=deploy["workdir"],
                deploy_type=deploy.get("deploy_type", "service"),
                command=deploy.get("command"),
                require_gpu=deploy.get("require_gpu", False),
                env=dict(deploy.get("env") or {}),
                protocol_version=protocol_version,
            )
        )

    if msg_type == "close":
        return ControlRequestEnvelope(close=CloseMessage(protocol_version=protocol_version))

    raise ValueError(f"未知消息类型: {msg_type}")

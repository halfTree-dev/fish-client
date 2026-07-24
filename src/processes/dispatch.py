"""
dispatch.py
分发器进程，直接获取 mqtt_receive_queue 的信息，
根据消息的 action_type 将其分发到对应模块的接收队列
"""

from __future__ import annotations

import multiprocessing
import queue

from src.services.mqtt import MQTTMessageContent
from src.tools.logger import add_log

def _route_command_to_device(command_type: str,
                             device_receive_queues: dict
                             ) -> multiprocessing.Queue | None:
    # 根据 command_type 选择目标设备队列
    if command_type == "mechanical_arm_control" or command_type == "light_control":
        return device_receive_queues.get("singlechip")
    return None


def dispatch_process(mqtt_receive_queue: multiprocessing.Queue,
                     watchdog_receive_queue: multiprocessing.Queue,
                     device_receive_queues: dict,
                     logging_queue: multiprocessing.Queue,
                     ):
    add_log(logging_queue, "info", "分发器进程启动")

    while True:
        try:
            message: MQTTMessageContent = mqtt_receive_queue.get(timeout=0.1)
        except queue.Empty:
            continue

        # 判定异常消息
        if not isinstance(message, MQTTMessageContent):
            add_log(logging_queue, "warning", "丢弃异常消息：消息类型不是 MQTTMessageContent")
            continue

        payload = message.payload
        if not isinstance(payload, dict):
            add_log(logging_queue, "warning", f"丢弃异常消息：payload 非 dict，主题: {message.topic}")
            continue

        action_type = payload.get("action_type")
        # 分发到看门狗
        if action_type == "server_watchdog":
            watchdog_receive_queue.put(message)
            continue

        # 分发到设备
        if action_type == "control_command":
            command = payload.get("command")
            if not isinstance(command, dict):
                add_log(logging_queue, "warning", "丢弃异常消息：control_command 缺少 command 字段")
                continue

            command_type = command.get("command_type")
            if not command_type:
                add_log(logging_queue, "warning", "丢弃异常消息：command 缺少 command_type")
                continue

            target_queue = _route_command_to_device(command_type, device_receive_queues)
            if target_queue is None:
                add_log(logging_queue, "warning", f"丢弃异常消息：无法路由 command_type={command_type}")
                continue

            target_queue.put(message)
            continue

        # 未知消息
        add_log(logging_queue, "warning", f"丢弃异常消息：未知 action_type={action_type}，主题: {message.topic}")

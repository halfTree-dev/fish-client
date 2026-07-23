"""
watchdog.py
看门狗进程
"""

import multiprocessing
import multiprocessing.managers
import queue
import time
import os
import socket

from src.services.mqtt import MQTTMessageContent
from src.tools.logger import add_log


def _load_client_id(client_id_path: str, logging_queue: multiprocessing.Queue) -> str:
    while True:
        if os.path.exists(client_id_path):
            try:
                with open(client_id_path, "r") as f:
                    val = f.read().strip()
                if val:
                    return val
            except Exception:
                pass
        add_log(logging_queue, "warning", "等待 client_id 文件就绪...")
        time.sleep(1)


def watchdog_process(mqtt_publish_queue: multiprocessing.Queue,
                     watchdog_receive_queue: multiprocessing.Queue,
                     config_status_dictionary: multiprocessing.managers.DictProxy,
                     mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                     watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                     logging_queue: multiprocessing.Queue,
                     ):
    # 等待所需配置加载完成
    while ("watchdog" not in config_status_dictionary or
           "mqtt" not in config_status_dictionary or
           "broadcast" not in config_status_dictionary):
        time.sleep(1)

    watchdog_config = config_status_dictionary["watchdog"]
    mqtt_config = config_status_dictionary["mqtt"]
    broadcast_config = config_status_dictionary["broadcast"]

    send_interval_ms = watchdog_config.get("watchdog_client_send_interval_ms", 3000)
    server_timeout_ms = watchdog_config.get("watchdog_server_timeout_ms", 8000)
    send_interval = send_interval_ms / 1000.0
    server_timeout = server_timeout_ms / 1000.0

    # 客户端身份信息
    client_id_path = mqtt_config.get("mqtt_client_id_path", "config/client_id.txt")
    client_id = _load_client_id(client_id_path, logging_queue)
    client_name = mqtt_config.get("mqtt_client_name", socket.gethostname())

    # 读取 functions 的同时替换 {client_id} 为船的真实 ID
    # 对每个功能项的所有字符串字段做替换，覆盖 path / mediamtx_path / meidamtx_path 等任意路径字段
    raw_functions = broadcast_config.get("functions", [])
    functions = []
    for func in raw_functions:
        func_copy = {}
        for key, value in dict(func).items():
            if isinstance(value, str):
                func_copy[key] = value.replace("{client_id}", client_id)
            else:
                func_copy[key] = value
        functions.append(func_copy)

    # 注册消息的发布主题，同时将 {client_id} 替换为船的真实 ID
    register_topic_pattern = mqtt_config.get("client_register_topic", "usv/client/register/{client_id}")
    publish_topic = register_topic_pattern.replace("{client_id}", client_id)

    add_log(logging_queue, "info",
            f"看门狗启动，注册间隔 {send_interval_ms}ms，服务器超时 {server_timeout_ms}ms，发布主题: {publish_topic}")

    watchdog_status_dictionary["server_active"] = False
    last_send_time = 0.0
    last_server_message_time = 0.0

    while True:
        now = time.time()

        # watchdog_receive_queue 处理服务器看门狗消息
        while True:
            try:
                message: MQTTMessageContent = watchdog_receive_queue.get_nowait()
            except queue.Empty:
                break

            payload = message.payload
            if not isinstance(payload, dict):
                continue

            if payload.get("action_type") == "server_watchdog":
                last_server_message_time = now
                add_log(logging_queue, "debug",
                        f"收到服务器看门狗消息，来源: {payload.get('server_name', 'unknown')}")

        # 更新 server_active
        is_active = (now - last_server_message_time) < server_timeout
        was_active = watchdog_status_dictionary.get("server_active", False)
        if is_active != was_active:
            watchdog_status_dictionary["server_active"] = is_active
            if is_active:
                add_log(logging_queue, "info", "已经检测到活跃的服务器")
            else:
                add_log(logging_queue, "warning", "服务器超时未响应")

        # MQTT 连接正常时按间隔发送注册与能力声明
        if mqtt_status_dictionary.get("connected", False):
            if (now - last_send_time) >= send_interval:
                register_payload = {
                    "action_type": "register",
                    "client_id": client_id,
                    "client_name": client_name,
                    "timestamp": int(round(now * 1000)),
                    "functions": functions,
                }
                mqtt_publish_queue.put(MQTTMessageContent(publish_topic, register_payload))
                last_send_time = now
                add_log(logging_queue, "debug", "已发送客户端注册与能力声明")

        time.sleep(0.1)

"""
broadcast.py
发布器进程，将 ship_status_dictionary 的信息以一定频率发送到 mqtt_publish_queue。
仅在看门狗正常且 MQTT 连接正常时发送。

broadcast 本身不负责初始化 ship_status_dictionary，该字典默认为空 {}，
每个设备子进程都有能力修改并向上添加内容，broadcast 将这些内容统一发送。
"""

import multiprocessing
import multiprocessing.managers
import time
import os

from src.services.mqtt import MQTTMessageContent
from src.tools.logger import add_log


def _load_client_id(client_id_path: str, logging_queue: multiprocessing.Queue) -> str:
    # 等待 mqtt 进程创建并写入 client_id 文件，避免启动竞态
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


def broadcast_process(mqtt_publish_queue: multiprocessing.Queue,
                      ship_status_dictionary: multiprocessing.managers.DictProxy,
                      config_status_dictionary: multiprocessing.managers.DictProxy,
                      mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                      watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                      logging_queue: multiprocessing.Queue,
                      ):
    # 等待所需配置加载完成
    while "broadcast" not in config_status_dictionary or "mqtt" not in config_status_dictionary:
        time.sleep(1)

    broadcast_config = config_status_dictionary["broadcast"]
    mqtt_config = config_status_dictionary["mqtt"]

    broadcast_interval_ms = broadcast_config.get("broadcast_interval_ms", 1000)
    broadcast_interval = broadcast_interval_ms / 1000.0

    # 状态发布主题：将 {client_id} 替换为实际客户端 ID
    client_id_path = mqtt_config.get("mqtt_client_id_path", "config/client_id.txt")
    client_id = _load_client_id(client_id_path, logging_queue)
    status_topic_pattern = mqtt_config.get("client_status_topic", "fish/client/status/{client_id}")
    publish_topic = status_topic_pattern.replace("{client_id}", client_id)

    add_log(logging_queue, "info",
            f"广播器启动，发送间隔 {broadcast_interval_ms}ms，发布主题: {publish_topic}")

    last_send_time = 0.0

    while True:
        now = time.time()

        # 仅在看门狗正常且 MQTT 连接正常时发送
        if (mqtt_status_dictionary.get("connected", False) and
                watchdog_status_dictionary.get("server_active", False)):

            if (now - last_send_time) >= broadcast_interval:
                # 拍摄 ship_status_dictionary 的快照，避免发送过程中被设备进程修改
                status_snapshot = dict(ship_status_dictionary)

                status_payload = {
                    "action_type": "status_update",
                    "client_id": client_id,
                    "timestamp": int(round(now * 1000)),
                    "data": status_snapshot,
                }
                mqtt_publish_queue.put(MQTTMessageContent(publish_topic, status_payload))
                last_send_time = now
                add_log(logging_queue, "debug",
                        f"已发送状态广播，字段: {list(status_snapshot.keys())}")

        time.sleep(broadcast_interval)

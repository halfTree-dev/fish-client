"""
mqtt.py
实现 MQTT 的发送和接受接口，并将接收到的消息放入共享队列中。
维持与 MQTT Broker 的稳定连接，断开时自然恢复。
连接情况同步到 mqtt_status_dictionary，包含字段：
    - connected，布尔值
"""

import multiprocessing
import multiprocessing.managers
import queue
import json
import time
import uuid
import os

from paho.mqtt import client as mqtt_client
from src.tools.logger import add_log


class MQTTMessageContent:
    def __init__(self, topic: str, payload: dict):
        self.topic = topic
        self.payload = payload


def _load_client_id(client_id_path: str, logging_queue: multiprocessing.Queue) -> str:
    if os.path.exists(client_id_path):
        with open(client_id_path, "r") as f:
            client_id_val = f.read().strip()
    else:
        client_id_val = f'{uuid.uuid4()}'
        with open(client_id_path, "w") as f:
            f.write(client_id_val)
    return client_id_val


def mqtt_process(mqtt_publish_queue: multiprocessing.Queue,
                 mqtt_receive_queue: multiprocessing.Queue,
                 config_status_dictionary: multiprocessing.managers.DictProxy,
                 mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                 logging_queue: multiprocessing.Queue,
                 ):
    # 等待 MQTT 配置加载完成
    while "mqtt" not in config_status_dictionary:
        time.sleep(1)
    mqtt_config = config_status_dictionary["mqtt"]

    # 连接配置
    broker = mqtt_config.get("mqtt_broker", "mqtt://localhost")
    port = mqtt_config.get("mqtt_port", 1883)
    client_id_prefix = mqtt_config.get("mqtt_client_id_prefix", "usv-client-")
    user_name = mqtt_config.get("mqtt_user_name", "usv")
    password_env_name = mqtt_config.get("mqtt_password_env_name", "MQTT_PASS")
    password = os.getenv(password_env_name, "")

    # TLS 开关
    use_tls = mqtt_config.get("mqtt_use_tls", False)
    cert_path = mqtt_config.get("cert_path", "")

    # 客户端 ID 文件路径
    client_id_path = mqtt_config.get("mqtt_client_id_path", "config/client_id.txt")

    # 重试参数
    connect_retry_interval = mqtt_config.get("mqtt_connect_retry_interval", 5)
    publish_queue_timeout = mqtt_config.get("mqtt_publish_queue_timeout", 5)

    if not password:
        add_log(logging_queue, "warning", f"未设置环境变量 {password_env_name}，将以空密码尝试连接")

    client_id_val = _load_client_id(client_id_path, logging_queue)
    client_id = f"{client_id_prefix}{client_id_val}"
    add_log(logging_queue, "info", f"MQTT 客户端 ID: {client_id}")

    # 需要订阅的服务器话题，将 {client_id} 替换为实际客户端 ID
    subscribe_topics = []
    for key in ("server_watchdog_topic", "server_command_topic"):
        topic = mqtt_config.get(key)
        if topic:
            subscribe_topics.append(topic.replace("{client_id}", client_id_val))

    mqtt_status_dictionary["connected"] = False

    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            mqtt_status_dictionary["connected"] = True
            add_log(logging_queue, "info", "成功连接到 MQTT Broker 服务器")
            # 每次连接（含重连）都重新订阅，因为 qos=0 订阅不跨会话保留
            for topic in subscribe_topics:
                client.subscribe(topic=topic, qos=0)
                add_log(logging_queue, "info", f"订阅 MQTT 主题: {topic}")
        else:
            mqtt_status_dictionary["connected"] = False
            add_log(logging_queue, "error", f"连接 MQTT Broker 服务器失败，返回码: {rc}")

    def on_disconnect(client, userdata, rc):
        mqtt_status_dictionary["connected"] = False
        if rc != 0:
            add_log(logging_queue, "warning", f"与 MQTT Broker 意外断开连接，返回码: {rc}，将自动重连")
        else:
            add_log(logging_queue, "info", "已正常断开 MQTT Broker 连接")

    def on_message(client, userdata, msg: mqtt_client.MQTTMessage):
        topic = msg.topic
        try:
            payload = json.loads(msg.payload.decode())
        except Exception as e:
            add_log(logging_queue, "warning", f"无法解析消息 JSON（{e}），主题: {topic}")
            return
        message_content = MQTTMessageContent(topic, payload)
        mqtt_receive_queue.put(message_content)
        add_log(logging_queue, "debug", f"收到 MQTT 消息，主题: {topic}")

    client = mqtt_client.Client(client_id=client_id)
    if use_tls:
        # 仅当 CA 证书需要时连接
        if cert_path and os.path.exists(cert_path):
            client.tls_set(ca_certs=cert_path)
        else:
            client.tls_set()
    client.username_pw_set(user_name, password)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # 设置自动重连
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    # 首次连接
    while True:
        try:
            client.connect(broker, port)
            add_log(logging_queue, "info", f"已与 MQTT Broker 建立连接：{broker}:{port}")
            break
        except Exception as e:
            add_log(logging_queue, "warning", f"连接 MQTT Broker 失败（{e}），{connect_retry_interval} 秒后重试...")
            time.sleep(connect_retry_interval)

    client.loop_start()

    # 主循环
    while True:
        try:
            message_content: MQTTMessageContent = mqtt_publish_queue.get(timeout=publish_queue_timeout)
        except queue.Empty:
            continue

        if not client.is_connected():
            add_log(logging_queue, "warning", "MQTT 未连接，丢弃待发送消息")
            continue

        try:
            client.publish(message_content.topic, json.dumps(message_content.payload), qos=0)
        except Exception as e:
            add_log(logging_queue, "error", f"发送 MQTT 消息失败（{e}）")

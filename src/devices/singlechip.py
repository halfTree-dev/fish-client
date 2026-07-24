"""
singlechip.py
通过串口驱动机械臂（舵机）和灯光，并按看门狗要求持续发送 ping 令单片机存活。

消息通路：Server → MQTT → dispatch → singlechip_receive_queue，投递完整
MQTTMessageContent，其 payload 形如 {action_type, command:{command_type, parameters}}。

串口协议见 src/devices/SingleChipProtocol.md。帧格式：
    27 CC <命令类型> <数据字节长度> <数据...> AF
多字节整数使用小端序。

并发模型：单线程主循环，无读串口守护线程。仅发送 ping，不读取/校验响应。
"""

import multiprocessing
import multiprocessing.managers
import os
import queue
import signal
import struct
import threading
import time

import serial

from src.services.mqtt import MQTTMessageContent
from src.tools.logger import add_log

# 协议常量
FRAME_HEADER = b"\x27\xCC"
FRAME_TAIL = b"\xAF"

CMD_PING = 0x00
CMD_SERVO_ENABLE = 0x01
CMD_LIGHT_ENABLE = 0x02
CMD_SERVO_ACTION = 0x11
CMD_LIGHT_BRIGHTNESS = 0x12

ENABLE_ON = 0xFF
ENABLE_OFF = 0x00

# 舵机方向字节：依据协议笔记 “FF放 00收”，stretch=伸出=FF，shrink=回缩=00
ACTION_STRETCH = 0xFF
ACTION_SHRINK = 0x00

# 灯光 PWM 高电平时间范围（us）
LIGHT_PWM_MIN_US = 1100
LIGHT_PWM_MAX_US = 1900

# 队列等待超时的下限，避免在 0 附近忙等
MIN_WAIT_S = 0.01


def _build_frame(cmd: int, data: bytes) -> bytes:
    # 组装一帧：27 CC <cmd> <len> <data> AF
    return FRAME_HEADER + bytes([cmd, len(data)]) + data + FRAME_TAIL


def _build_ping(byte: int) -> bytes:
    return _build_frame(CMD_PING, bytes([byte & 0xFF]))


def _build_servo_enable(enable: bool) -> bytes:
    return _build_frame(CMD_SERVO_ENABLE, bytes([ENABLE_ON if enable else ENABLE_OFF]))


def _build_light_enable(enable: bool) -> bytes:
    return _build_frame(CMD_LIGHT_ENABLE, bytes([ENABLE_ON if enable else ENABLE_OFF]))


def _build_servo_action(direction_byte: int) -> bytes:
    return _build_frame(CMD_SERVO_ACTION, bytes([direction_byte & 0xFF]))


def _build_light_brightness(us1: int, us2: int) -> bytes:
    # 两路灯光 PWM 高电平时间，各 uint32 小端序，共 8 字节数据
    data = struct.pack("<I", int(us1)) + struct.pack("<I", int(us2))
    return _build_frame(CMD_LIGHT_BRIGHTNESS, data)


def _intensity_to_us(intensity: float) -> int:
    # 归一化强度 0~1 线性映射到 1100~1900us 并钳位
    clamped = max(0.0, min(1.0, float(intensity)))
    us = LIGHT_PWM_MIN_US + round(clamped * (LIGHT_PWM_MAX_US - LIGHT_PWM_MIN_US))
    return int(max(LIGHT_PWM_MIN_US, min(LIGHT_PWM_MAX_US, us)))


def _open_serial(device_path: str, baud_rate: int, serial_timeout_s: float):
    # 打开串口；失败时抛出异常，由调用方处理
    return serial.Serial(
        port=device_path,
        baudrate=int(baud_rate),
        timeout=float(serial_timeout_s),
    )


def _send_frame(serial_conn, frame: bytes, logging_queue: multiprocessing.Queue) -> bool:
    # 写入一帧并刷新；失败时关闭串口并返回 False（交由主循环重连）
    if serial_conn is None:
        return False
    try:
        serial_conn.write(frame)
        serial_conn.flush()
        return True
    except Exception as e:
        add_log(logging_queue, "warning", f"串口写入失败（{e}），将尝试重连")
        try:
            serial_conn.close()
        except Exception:
            pass
        return False


def _drain_input(serial_conn, logging_queue: multiprocessing.Queue) -> None:
    # 本方案不读取串口响应，周期性丢弃接收缓冲，避免 OS tty 缓冲堆积
    if serial_conn is None:
        return
    try:
        serial_conn.reset_input_buffer()
    except Exception:
        pass


def singlechip_process(singlechip_receive_queue: multiprocessing.Queue,
                       ship_status_dictionary: multiprocessing.managers.DictProxy,
                       config_status_dictionary: multiprocessing.managers.DictProxy,
                       mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                       watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                       logging_queue: multiprocessing.Queue,
                       ):
    # 等待单片机配置加载完成
    while "singlechip" not in config_status_dictionary:
        time.sleep(1)
    singlechip_config = config_status_dictionary["singlechip"]

    device_path = singlechip_config.get("device_path", "/dev/ttyUSB1")
    baud_rate = singlechip_config.get("baud_rate", 115200)
    send_ping_interval_s = float(singlechip_config.get("send_ping_interval_s", 0.5))
    serial_timeout_s = float(singlechip_config.get("serial_timeout_s", 1.5))
    retry_interval_s = float(singlechip_config.get("retry_interval_s", 2.0))

    # 初始化状态字典（不含任何凭据）
    ship_status_dictionary["singlechip_status"] = {
        "connected": False,
        "last_update_time": 0,
    }

    def _set_status(**updates) -> None:
        # DictProxy 嵌套字典不可跨进程可见，需重新赋值顶层键以传播
        status = dict(ship_status_dictionary.get("singlechip_status", {}))
        status.update(updates)
        ship_status_dictionary["singlechip_status"] = status

    # 优雅退出：SIGTERM 触发停止标志
    stop_event = threading.Event()

    def _on_sigterm(_signum, _frame):
        stop_event.set()

    try:
        signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError):
        pass

    add_log(logging_queue, "info",
            f"单片机进程启动，串口 {device_path}@{baud_rate}，ping 间隔 {send_ping_interval_s}s")

    # 记忆最近一次灯光亮度（us），默认最低亮度；仅含一路 intensity 的命令也能拼出完整 12 帧
    light1_us = LIGHT_PWM_MIN_US
    light2_us = LIGHT_PWM_MIN_US

    serial_conn = None
    last_ping_time = 0.0

    def _handle_command(message: MQTTMessageContent) -> None:
        # 解析 dispatch 投递的命令并转换为串口帧
        nonlocal light1_us, light2_us

        payload = message.payload
        if not isinstance(payload, dict):
            add_log(logging_queue, "warning", "丢弃异常命令：payload 非 dict")
            return

        command = payload.get("command")
        if not isinstance(command, dict):
            add_log(logging_queue, "warning", "丢弃异常命令：缺少 command 字段")
            return

        command_type = command.get("command_type")
        parameters = command.get("parameters")
        if not isinstance(parameters, dict):
            parameters = {}

        # 机械臂控制：enable 与 action 可在同一条命令中独立出现
        if command_type == "mechanical_arm_control":
            if "mechanical_arm_enable" in parameters:
                val = parameters.get("mechanical_arm_enable")
                if isinstance(val, bool):
                    if _send_frame(serial_conn, _build_servo_enable(val), logging_queue):
                        add_log(logging_queue, "debug", f"已设置舵机启动状态: {val}")
                else:
                    add_log(logging_queue, "warning",
                            f"忽略无效的 mechanical_arm_enable: {val!r}")

            if "mechanical_arm_action" in parameters:
                action = parameters.get("mechanical_arm_action")
                if action == "stretch":
                    direction = ACTION_STRETCH
                elif action == "shrink":
                    direction = ACTION_SHRINK
                else:
                    add_log(logging_queue, "warning",
                            f"忽略未知的 mechanical_arm_action: {action!r}")
                    direction = None
                if direction is not None:
                    if _send_frame(serial_conn, _build_servo_action(direction), logging_queue):
                        add_log(logging_queue, "debug", f"已发送舵机动作: {action}")
            return

        # 灯光控制：enable 与 brightness 可在同一条命令中独立出现
        if command_type == "light_control":
            if "light_enable" in parameters:
                val = parameters.get("light_enable")
                if isinstance(val, bool):
                    if _send_frame(serial_conn, _build_light_enable(val), logging_queue):
                        add_log(logging_queue, "debug", f"已设置灯光启动状态: {val}")
                else:
                    add_log(logging_queue, "warning",
                            f"忽略无效的 light_enable: {val!r}")

            # 任一路亮度存在即更新记忆值并发送完整 12 帧
            has_brightness = False
            if "light1_intensity" in parameters:
                val = parameters.get("light1_intensity")
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    light1_us = _intensity_to_us(val)
                    has_brightness = True
                else:
                    add_log(logging_queue, "warning",
                            f"忽略无效的 light1_intensity: {val!r}")
            if "light2_intensity" in parameters:
                val = parameters.get("light2_intensity")
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    light2_us = _intensity_to_us(val)
                    has_brightness = True
                else:
                    add_log(logging_queue, "warning",
                            f"忽略无效的 light2_intensity: {val!r}")
            if has_brightness:
                if _send_frame(serial_conn, _build_light_brightness(light1_us, light2_us), logging_queue):
                    add_log(logging_queue, "debug",
                            f"已设置灯光亮度: light1={light1_us}us, light2={light2_us}us")
            return

        add_log(logging_queue, "warning", f"忽略未知 command_type: {command_type}")

    try:
        while not stop_event.is_set():
            # 串口未打开则尝试打开，失败按 retry_interval_s 退避后重试
            if serial_conn is None:
                try:
                    serial_conn = _open_serial(device_path, baud_rate, serial_timeout_s)
                    _set_status(connected=True)
                    add_log(logging_queue, "info",
                            f"已打开单片机串口 {device_path}@{baud_rate}")
                except Exception as e:
                    _set_status(connected=False,
                                last_update_time=int(round(time.time() * 1000)))
                    add_log(logging_queue, "warning",
                            f"打开单片机串口失败（{e}），{retry_interval_s}s 后重试")
                    if stop_event.wait(retry_interval_s):
                        break
                    continue

            now = time.time()

            # 看门狗：按间隔发送 ping，不依赖设备是否启用或 MQTT/服务器连接状态
            if (now - last_ping_time) >= send_ping_interval_s:
                _drain_input(serial_conn, logging_queue)
                if _send_frame(serial_conn, _build_ping(os.urandom(1)[0]), logging_queue):
                    last_ping_time = time.time()
                    _set_status(last_update_time=int(round(time.time() * 1000)))

            # 阻塞等待命令直到下一次 ping 到期；收到命令即处理
            remaining = send_ping_interval_s - (time.time() - last_ping_time)
            remaining = max(remaining, MIN_WAIT_S)

            try:
                message: MQTTMessageContent = singlechip_receive_queue.get(timeout=remaining)
            except queue.Empty:
                continue

            try:
                _handle_command(message)
            except Exception as e:
                add_log(logging_queue, "warning", f"处理命令时发生错误：{e}")

    except Exception as e:
        add_log(logging_queue, "error", f"单片机进程异常: {e}")

    finally:
        stop_event.set()
        if serial_conn is not None:
            try:
                serial_conn.close()
            except Exception:
                pass
        _set_status(connected=False)
        add_log(logging_queue, "info", "单片机进程已退出，资源已释放")

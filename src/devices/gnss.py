"""
gnss.py
负责连接 GNSS 串口，读取并解析 $GPGGA 数据，将 GNSS 数据更新到 ship_status_dictionary 中。
"""

import multiprocessing
import multiprocessing.managers
import time

import serial

from src.tools.logger import add_log

# $GNGGA 语句的默认解析结构
DEFAULT_GNSS_DATA = {
    "utc_time": "",
    "latitude": "",
    "latitude_dir": "",
    "longitude": "",
    "longitude_dir": "",
    "gps_status": 0,
    "satellites": 0,
    "hdop": 0.0,
    "altitude": 0.0,
}


def _nmea_coord_to_decimal(raw: str, is_longitude: bool) -> float:
    # 经纬度转为十进制度
    idx = 3 if is_longitude else 2
    degrees = float(raw[:idx])
    minutes = float(raw[idx:])
    return degrees + minutes / 60.0


def _parse_gngga(nmea_sentence: str) -> dict:
    # 解析 $GNGGA 语句，字段不足时返回空字典
    fields = nmea_sentence.split(",")
    if len(fields) < 10:
        return {}
    try:
        return {
            "utc_time": fields[1],
            "latitude": _nmea_coord_to_decimal(fields[2], False),
            "latitude_dir": fields[3],
            "longitude": _nmea_coord_to_decimal(fields[4], True),
            "longitude_dir": fields[5],
            "gps_status": int(fields[6] or 0),
            "satellites": int(fields[7] or 0),
            "hdop": float(fields[8] or 0),
            "altitude": float(fields[9] or 0),
        }
    except (ValueError, TypeError):
        return {}


def gnss_process(ship_status_dictionary: multiprocessing.managers.DictProxy,
                 config_status_dictionary: multiprocessing.managers.DictProxy,
                 mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                 watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                 logging_queue: multiprocessing.Queue,
                 ):
    # 等待 GNSS 配置加载完成
    while "gnss" not in config_status_dictionary:
        time.sleep(1)
    gnss_config = config_status_dictionary["gnss"]

    device_path = gnss_config.get("device_path", "/dev/ttyUSB1")
    baud_rate = gnss_config.get("baud_rate", 115200)
    serial_timeout_s = gnss_config.get("serial_timeout_s", 0.2)
    retry_interval_s = gnss_config.get("retry_interval_s", 2.0)

    # 初始化 ship_status_dictionary 中的 gnss_data
    if "gnss_data" not in ship_status_dictionary:
        ship_status_dictionary["gnss_data"] = dict(DEFAULT_GNSS_DATA)

    add_log(logging_queue, "info",
            f"GNSS 进程启动，设备: {device_path}，波特率: {baud_rate}")

    gnss_serial = None
    last_retry_time = 0.0

    while True:
        try:
            # 尝试连接 GNSS 串口
            if gnss_serial is None:
                now = time.time()
                if now - last_retry_time >= retry_interval_s:
                    last_retry_time = now
                    try:
                        gnss_serial = serial.Serial(
                            device_path,
                            baudrate=baud_rate,
                            timeout=serial_timeout_s,
                        )
                        add_log(logging_queue, "info", f"GNSS 串口已连接: {device_path}")
                    except Exception as e:
                        add_log(logging_queue, "warning", f"GNSS 串口打开失败: {e}")

            # 读取并解析 GNSS 数据
            if gnss_serial is not None and gnss_serial.in_waiting > 0:
                raw_line = gnss_serial.readline()
                gnss_message = raw_line.decode(errors="ignore").strip()
                if gnss_message:
                    if gnss_message.startswith("$GNGGA"):
                        parsed = _parse_gngga(gnss_message)
                        if parsed:
                            gnss_data = dict(ship_status_dictionary.get("gnss_data", DEFAULT_GNSS_DATA))
                            gnss_data.update(parsed)
                            ship_status_dictionary["gnss_data"] = gnss_data
                            ship_status_dictionary["last_update_time"] = int(round(time.time() * 1000))

        except Exception as e:
            add_log(logging_queue, "warning", "GNSS 串口错误: " + str(e))
            # 关闭并置空串口对象，供主循环重新连接
            if gnss_serial is not None:
                try:
                    gnss_serial.close()
                except Exception:
                    pass
                gnss_serial = None

        time.sleep(0.1)

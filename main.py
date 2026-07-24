"""
main.py
无人船客户端主程序，负责启动各个进程并进行进程间通信
"""

import multiprocessing
import time
import sys

from src.tools.logger import logger_process
from src.tools.config import config_process
from src.services.mqtt import mqtt_process
from src.processes.dispatch import dispatch_process
from src.processes.watchdog import watchdog_process
from src.processes.broadcast import broadcast_process
from src.devices.camera import camera_process
from src.devices.model import model_process
from src.devices.singlechip import singlechip_process

if __name__ == "__main__":
    # 进程间通信队列
    logging_queue = multiprocessing.Queue()
    mqtt_publish_queue = multiprocessing.Queue()
    mqtt_receive_queue = multiprocessing.Queue()
    watchdog_receive_queue = multiprocessing.Queue()
    singlechip_receive_queue = multiprocessing.Queue()

    # 设备接收队列映射，供 dispatch 按 command_type 路由
    device_receive_queues = {
        "singlechip": singlechip_receive_queue,
    }

    with multiprocessing.Manager() as manager:
        # 共享状态字典
        ship_status_dictionary = manager.dict()
        config_status_dictionary = manager.dict()
        mqtt_status_dictionary = manager.dict()
        watchdog_status_dictionary = manager.dict()

        processes = []

        p_list = [
            ("Logger", multiprocessing.Process(target=logger_process, args=(logging_queue,), daemon=True)),
            ("Config", multiprocessing.Process(target=config_process,
                args=(logging_queue, config_status_dictionary), daemon=True)),
            ("MQTT", multiprocessing.Process(target=mqtt_process,
                args=(mqtt_publish_queue, mqtt_receive_queue, config_status_dictionary,
                      mqtt_status_dictionary, logging_queue), daemon=True)),
            ("Dispatch", multiprocessing.Process(target=dispatch_process,
                args=(mqtt_receive_queue, watchdog_receive_queue, device_receive_queues,
                      logging_queue), daemon=True)),
            ("Watchdog", multiprocessing.Process(target=watchdog_process,
                args=(mqtt_publish_queue, watchdog_receive_queue, config_status_dictionary,
                      mqtt_status_dictionary, watchdog_status_dictionary, logging_queue), daemon=True)),
            ("Broadcast", multiprocessing.Process(target=broadcast_process,
                args=(mqtt_publish_queue, ship_status_dictionary, config_status_dictionary,
                      mqtt_status_dictionary, watchdog_status_dictionary, logging_queue), daemon=True)),
            ("Camera", multiprocessing.Process(target=camera_process,
                args=(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary,
                      watchdog_status_dictionary, logging_queue), daemon=True)),
            ("Model", multiprocessing.Process(target=model_process,
                args=(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary,
                      watchdog_status_dictionary, logging_queue), daemon=True)),
            ("SingleChip", multiprocessing.Process(target=singlechip_process,
                args=(singlechip_receive_queue, ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary,
                      watchdog_status_dictionary, logging_queue), daemon=True)),
        ]

        for name, p in p_list:
            p.start()
            processes.append((name, p))
            print(f"启动子进程: {name}，PID: {p.pid}")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("KeyboardInterrupt: 正在终止无人船控制程序")
            for name, p in processes:
                p.terminate()
                p.join(timeout=1)
                print(f"已终止进程: {name}，PID: {p.pid}")
        finally:
            print("再见！朋友！")
            sys.exit(0)

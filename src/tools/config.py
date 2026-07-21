"""
config.py
配置读取进程，扫描 config 目录下的所有 *.config.json 文件，
将解析后的内容以文件名前缀（.config.json 之前的部分）为索引，
写入 config_status_dictionary 供其它进程读取
"""

import os
import glob
import json
import multiprocessing
import multiprocessing.managers

from src.tools.logger import add_log

CONFIG_DIR = "config"
CONFIG_SUFFIX = ".config.json"


def _scan_and_load(config_status_dictionary: multiprocessing.managers.DictProxy,
                   logging_queue: multiprocessing.Queue):

    # 扫描所有配置目录下的文件
    pattern = os.path.join(CONFIG_DIR, f"*{CONFIG_SUFFIX}")
    config_files = glob.glob(pattern)

    for file_path in config_files:
        file_name = os.path.basename(file_path)
        prefix = file_name[: -len(CONFIG_SUFFIX)]

        try:
            with open(file_path, "r", encoding="utf-8") as f:
                content = json.load(f)
        except Exception as e:
            add_log(logging_queue, "error", f"加载配置文件失败: {file_path}（{e}）")
            continue

        config_status_dictionary[prefix] = content
        add_log(logging_queue, "debug", f"已加载配置文件 {file_name}")


def config_process(logging_queue: multiprocessing.Queue,
                   config_status_dictionary: multiprocessing.managers.DictProxy
                   ):
    add_log(logging_queue, "info", f"从目录 {CONFIG_DIR} 读取进程配置")
    _scan_and_load(config_status_dictionary, logging_queue)
    add_log(logging_queue, "info", "配置文件加载完成")
    multiprocessing.Event().wait()

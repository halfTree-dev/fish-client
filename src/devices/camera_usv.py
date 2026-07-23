"""
camera_usv.py
使用 ffmpeg-python 读取摄像头 RTSP 流，以 passthrough（-c copy）方式推流到本地 MediaMTX 服务；
将摄像头状态写入 ship_status_dictionary。
进程内自愈：ffmpeg 退出后按配置间隔自动重连，并维护 ready/心跳/重启计数。
"""

import multiprocessing
import multiprocessing.managers
import os
import subprocess
import time
import threading
import signal
import re
import urllib.parse
from collections import deque

import ffmpeg

from src.tools.logger import add_log

# 子进程连续存活超过该时长后才认为推流就绪
READY_GRACE_S = 5.0
# 主监督循环的轮询间隔
SUPERVISION_TICK_S = 0.5
# ffmpeg 二进制缺失时的退避时长，避免日志刷屏
FFMPEG_MISSING_BACKOFF_S = 10.0
# 退出时打印的 stderr 尾部行数
STDERR_TAIL_LINES = 20
# stderr 中匹配到这些关键词时升级为 warning
STDERR_WARNING_RE = re.compile(r"error|refused|invalid|denied|cannot|failed", re.IGNORECASE)
# 用于抹除日志中 RTSP URL 的 userinfo（rtsp://user:pass@ -> rtsp://***@），避免凭据泄露
CREDENTIAL_REDACT_RE = re.compile(r"(://)[^@:/]+:[^@:/]+@")


def _build_rtsp_url(host: str, port: int, user: str, password: str, path: str) -> str:
    user_q = urllib.parse.quote(str(user), safe="")
    pass_q = urllib.parse.quote(str(password), safe="")
    safe_path = path.lstrip("/")
    return f"rtsp://{user_q}:{pass_q}@{host}:{port}/{safe_path}"


def _redact_credentials(line: str) -> str:
    # 抹除日志行中的 rtsp://user:pass@ 片段，防止凭据进入日志
    return CREDENTIAL_REDACT_RE.sub(r"\1***@", line)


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


def _build_pipeline(source_url: str, publish_url: str):
    #   ffmpeg -rtsp_transport tcp -i <source_url>
    #          -c copy -rtsp_transport tcp -f rtsp <publish_url>
    return (
        ffmpeg
        .input(source_url, rtsp_transport="tcp")
        .output(publish_url, c="copy", rtsp_transport="tcp", f="rtsp")
        .overwrite_output()
    )


def _stream_stderr(proc: subprocess.Popen, logging_queue: multiprocessing.Queue,
                   tail_buffer: deque) -> None:
    # 持续读取 ffmpeg 的 stderr：既防止管道阻塞导致子进程挂起，
    # 又便于诊断（每行写日志，并保留尾部若干行供退出时打印）。
    if getattr(proc, "stderr", None) is None:
        return
    try:
        for raw_line in iter(proc.stderr.readline, b""): # type: ignore
            line = _redact_credentials(raw_line.decode(errors="ignore").rstrip())
            if not line:
                continue
            tail_buffer.append(line)
            level = "warning" if STDERR_WARNING_RE.search(line) else "debug"
            add_log(logging_queue, level, f"[ffmpeg] {line}")
    except Exception:
        pass


def _terminate_proc(proc: subprocess.Popen) -> None:
    # 先 SIGTERM，等待退出；超时再 SIGKILL，确保子进程被回收
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.terminate()
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=2)
    except Exception:
        pass


def camera_process(ship_status_dictionary: multiprocessing.managers.DictProxy,
                   config_status_dictionary: multiprocessing.managers.DictProxy,
                   mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                   watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                   logging_queue: multiprocessing.Queue,
                   ):
    # 等待 camera 与 mqtt 配置加载完成（mqtt 配置用于读取 client_id 文件路径）
    while "camera" not in config_status_dictionary or "mqtt" not in config_status_dictionary:
        time.sleep(1)
    camera_config = config_status_dictionary["camera"]
    mqtt_config = config_status_dictionary["mqtt"]

    # 源 RTSP 拆分为 host/port/path/user，密码从环境变量读取（避免凭据落盘）
    rtsp_host = camera_config.get("camera_rtsp_host", "")
    rtsp_port = int(camera_config.get("camera_rtsp_port", 554))
    rtsp_path = camera_config.get("camera_rtsp_path", "")
    rtsp_user = camera_config.get("camera_rtsp_user", "")
    rtsp_pass_env = camera_config.get("camera_rtsp_password_env_name", "CAMERA_RTSP_PASS")
    rtsp_pass = os.getenv(rtsp_pass_env, "")
    if not rtsp_pass:
        add_log(logging_queue, "warning",
                f"未设置环境变量 {rtsp_pass_env}，将以空密码连接摄像头")

    mediamtx_host = camera_config.get("camera_mediamtx_host", "localhost")
    mediamtx_port = int(camera_config.get("camera_mediamtx_port", 29962))
    mediamtx_user = camera_config.get("camera_mediamtx_user", "fish")
    mediamtx_pass_env = camera_config.get("camera_mediamtx_pass_env_name", "CAMERA_MEDIAMTX_PASS")
    mediamtx_pass = os.getenv(mediamtx_pass_env, "")
    if not mediamtx_pass:
        add_log(logging_queue, "warning",
                f"未设置环境变量 {mediamtx_pass_env}，将以空密码连接 MediaMTX")

    # 推流路径模板：将 {client_id} 替换为本船真实 ID，
    # 确保多船共享同一 MediaMTX 时路径互不冲突（与 broadcast/watchdog 的处理一致）
    mediamtx_path_template = camera_config.get("camera_mediamtx_path", "")
    client_id_path = mqtt_config.get("mqtt_client_id_path", "config/client_id.txt")
    client_id = _load_client_id(client_id_path, logging_queue)
    mediamtx_path = mediamtx_path_template.replace("{client_id}", client_id)

    restart_interval_s = float(camera_config.get("camera_restart_interval_s", 2))

    # 必要参数校验：源主机与推流路径缺一不可
    if not rtsp_host or not mediamtx_path:
        add_log(logging_queue, "error",
                f"摄像头配置不完整（rtsp_host 或 mediamtx_path 为空），无法启动推流："
                f"path={mediamtx_path!r}")
        return

    source_url = _build_rtsp_url(rtsp_host, rtsp_port, rtsp_user, rtsp_pass, rtsp_path)
    publish_url = _build_rtsp_url(
        mediamtx_host, mediamtx_port, mediamtx_user, mediamtx_pass, mediamtx_path
    )
    # 管线只构建一次，重连时由 ffmpeg-python 负责重新拉起子进程
    pipeline = _build_pipeline(source_url, publish_url)

    # 初始化状态字典（不含任何凭据）
    ship_status_dictionary["camera_status"] = {
        "ready": False,
        "mediamtx_path": mediamtx_path.lstrip("/"),
        "restart_count": 0,
        "last_update_time": 0,
    }

    add_log(logging_queue, "info",
            f"摄像头进程启动，源 RTSP 已配置，推流路径: {mediamtx_path}，"
            f"目标 {mediamtx_host}:{mediamtx_port}")

    # 优雅退出：SIGTERM 触发停止标志
    stop_event = threading.Event()

    def _on_sigterm(_signum, _frame):
        stop_event.set()

    try:
        signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError):
        pass

    def _set_status(**updates) -> None:
        # DictProxy 嵌套字典不可跨进程可见，需重新赋值顶层键以传播
        status = dict(ship_status_dictionary.get("camera_status", {}))
        status.update(updates)
        ship_status_dictionary["camera_status"] = status

    try:
        while not stop_event.is_set():
            proc = None
            stderr_thread = None
            tail_buffer = deque(maxlen=STDERR_TAIL_LINES)

            try:
                # 由 ffmpeg-python 组装命令并以子进程方式启动；pipe_stderr 用于诊断
                proc = pipeline.run_async(pipe_stderr=True)
            except FileNotFoundError:
                # ffmpeg 二进制缺失：单条错误日志 + 长退避，避免刷屏；进程自愈
                add_log(logging_queue, "error",
                        "未找到 ffmpeg 可执行文件，请确认已安装；将在 "
                        f"{FFMPEG_MISSING_BACKOFF_S}s 后重试")
                if stop_event.wait(FFMPEG_MISSING_BACKOFF_S):
                    break
                continue

            # 后台线程消费 stderr，避免管道阻塞
            stderr_thread = threading.Thread(
                target=_stream_stderr,
                args=(proc, logging_queue, tail_buffer),
                daemon=True,
            )
            stderr_thread.start()

            start_time = time.time()
            declared_ready = False

            # 监督当前子进程：检测退出 / 宽限后置就绪 / 心跳
            while not stop_event.is_set():
                return_code = proc.poll()
                if return_code is not None:
                    tail_text = "\n".join(tail_buffer) or "(无 stderr 输出)"
                    add_log(logging_queue, "warning",
                            f"ffmpeg 子进程退出，返回码 {return_code}，"
                            f"最近 stderr:\n{tail_text}")
                    break

                # 连续存活超过宽限期才认为推流就绪
                if not declared_ready and (time.time() - start_time) >= READY_GRACE_S:
                    declared_ready = True
                    _set_status(ready=True)
                    add_log(logging_queue, "info", "摄像头推流就绪")

                # 心跳：即使无新帧也持续更新时间戳
                _set_status(last_update_time=int(round(time.time() * 1000)))

                if stop_event.wait(SUPERVISION_TICK_S):
                    break

            # 无论正常停止还是异常退出，都先回收当前子进程
            _terminate_proc(proc)
            if stderr_thread is not None:
                stderr_thread.join(timeout=1)

            # 标记未就绪并计入一次重启
            current_restart = int(ship_status_dictionary.get(
                "camera_status", {}).get("restart_count", 0))
            _set_status(ready=False, restart_count=current_restart + 1)

            if stop_event.is_set():
                break

            # 退避后重连
            if stop_event.wait(restart_interval_s):
                break

    except Exception as e:
        add_log(logging_queue, "error", f"摄像头进程异常: {e}")

    finally:
        stop_event.set()
        _set_status(ready=False)
        add_log(logging_queue, "info", "摄像头进程已退出，资源已释放")

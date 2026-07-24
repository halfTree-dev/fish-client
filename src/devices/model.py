"""
model.py
读取 MediaMTX 上的 cam_origin 流（cv2 解码），运行 YOLO 推理，
将带标注帧经 ffmpeg 编码后推流到 MediaMTX 的 cam_recog 路径；
将推理流状态写入 ship_status_dictionary。
进程内自愈：cv2 读取失败或 ffmpeg 退出后按配置间隔自动重连，
并维护 ready/心跳/重启计数。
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

import cv2
import ffmpeg

from src.tools.logger import add_log

# 子进程连续存活超过该时长后才认为推流就绪
READY_GRACE_S = 5.0
# ffmpeg 二进制缺失时的退避时长，避免日志刷屏
FFMPEG_MISSING_BACKOFF_S = 10.0
# 退出时打印的 stderr 尾部行数
STDERR_TAIL_LINES = 20
# stderr 中匹配到这些关键词时升级为 warning
STDERR_WARNING_RE = re.compile(r"error|refused|invalid|denied|cannot|failed", re.IGNORECASE)
# 用于抹除日志中 RTSP URL 的 userinfo（rtsp://user:pass@ -> rtsp://***@），避免凭据泄露
CREDENTIAL_REDACT_RE = re.compile(r"(://)[^@:/]+:[^@:/]+@")
# cv2 连续读取失败达到该次数后重建 capture
CAP_MAX_ERROR = 30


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


def _build_encode_pipeline(publish_url: str, width: int, height: int,
                           fps: int, encoder: str, preset: str):
    #   ffmpeg -f rawvideo -pix_fmt bgr24 -s WxH -r FPS -i pipe:0
    #          -c:v <encoder> -preset <preset> -tune zerolatency
    #          -pix_fmt yuv420p -g <2*fps> -f rtsp -rtsp_transport tcp <publish_url>
    return (
        ffmpeg
        .input("pipe:0", format="rawvideo", pix_fmt="bgr24",
               s=f"{width}x{height}", r=fps)
        .output(publish_url,
                vcodec=encoder, preset=preset, tune="zerolatency",
                pix_fmt="yuv420p", g=int(fps * 2),
                f="rtsp", rtsp_transport="tcp")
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


def model_process(ship_status_dictionary: multiprocessing.managers.DictProxy,
                  config_status_dictionary: multiprocessing.managers.DictProxy,
                  mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                  watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                  logging_queue: multiprocessing.Queue,
                  ):
    # 等待所需配置加载完成：
    #   camera       —— 用于构造 cam_origin 源 URL（单一真源，避免重复配置）
    #   camera.recog —— 推流目标与 YOLO/编码参数
    #   mqtt         —— 用于读取 client_id 文件路径
    while ("camera.recog" not in config_status_dictionary or
           "camera" not in config_status_dictionary or
           "mqtt" not in config_status_dictionary):
        time.sleep(1)

    camera_config = config_status_dictionary["camera"]
    recog_config = config_status_dictionary["camera.recog"]
    mqtt_config = config_status_dictionary["mqtt"]

    # 源 RTSP（cam_origin）：复用 camera 的 mediamtx 发布配置
    source_host = camera_config.get("camera_mediamtx_host", "localhost")
    source_port = int(camera_config.get("camera_mediamtx_port", 29962))
    source_user = camera_config.get("camera_mediamtx_user", "fish")
    source_pass_env = camera_config.get("camera_mediamtx_pass_env_name", "CAMERA_MEDIAMTX_PASS")
    source_pass = os.getenv(source_pass_env, "")
    if not source_pass:
        add_log(logging_queue, "warning",
                f"未设置环境变量 {source_pass_env}，将以空密码读取 cam_origin")

    # 推流目标（cam_recog）
    publish_host = recog_config.get("camera_recog_mediamtx_host", "localhost")
    publish_port = int(recog_config.get("camera_recog_mediamtx_port", 29962))
    publish_user = recog_config.get("camera_recog_mediamtx_user", "fish")
    publish_pass_env = recog_config.get("camera_recog_mediamtx_pass_env_name", "CAMERA_MEDIAMTX_PASS")
    publish_pass = os.getenv(publish_pass_env, "")
    if not publish_pass:
        add_log(logging_queue, "warning",
                f"未设置环境变量 {publish_pass_env}，将以空密码推流 cam_recog")

    # client_id 替换，确保多船路径互不冲突
    client_id_path = mqtt_config.get("mqtt_client_id_path", "config/client_id.txt")
    client_id = _load_client_id(client_id_path, logging_queue)

    source_path = camera_config.get("camera_mediamtx_path", "").replace("{client_id}", client_id)
    publish_path = recog_config.get("camera_recog_mediamtx_path", "").replace("{client_id}", client_id)

    # YOLO 参数
    model_weight = recog_config.get("model_weight", "yolov8s.pt")
    model_device = recog_config.get("model_device", 0)
    model_imgsz = recog_config.get("model_imgsz", 640)
    model_conf = recog_config.get("model_conf", 0.25)

    # 编码参数
    target_fps = int(recog_config.get("camera_recog_target_fps", 15))
    encoder = recog_config.get("camera_recog_encoder", "libx264")
    preset = recog_config.get("camera_recog_preset", "ultrafast")

    restart_interval_s = float(recog_config.get("camera_restart_interval_s", 2))

    # 必要参数校验：源路径与推流路径缺一不可
    if not source_path or not publish_path:
        add_log(logging_queue, "error",
                f"识别流配置不完整（source_path={source_path!r}, "
                f"publish_path={publish_path!r}），无法启动")
        return

    source_url = _build_rtsp_url(source_host, source_port, source_user, source_pass, source_path)
    publish_url = _build_rtsp_url(publish_host, publish_port, publish_user, publish_pass, publish_path)

    # 初始化状态字典（不含任何凭据）
    ship_status_dictionary["camera_recog_status"] = {
        "ready": False,
        "mediamtx_path": publish_path.lstrip("/"),
        "source": source_path.lstrip("/"),
        "restart_count": 0,
        "last_update_time": 0,
    }

    add_log(logging_queue, "info",
            f"识别流进程启动，源: {source_path}，推流路径: {publish_path}，"
            f"目标 {publish_host}:{publish_port}")

    # 加载 YOLO 模型（仅加载一次，重连不重复加载）
    from ultralytics import YOLO
    add_log(logging_queue, "info", f"[Model] 正在加载 YOLO 模型: {model_weight}")
    model = YOLO(model_weight)
    add_log(logging_queue, "info", "[Model] YOLO 模型加载完成")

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
        status = dict(ship_status_dictionary.get("camera_recog_status", {}))
        status.update(updates)
        ship_status_dictionary["camera_recog_status"] = status

    try:
        while not stop_event.is_set():
            # 等待 cam_origin 就绪（camera_status.ready == True），再开始取帧
            while not stop_event.is_set():
                if ship_status_dictionary.get("camera_status", {}).get("ready", False):
                    break
                _set_status(last_update_time=int(round(time.time() * 1000)))
                if stop_event.wait(1):
                    break
            if stop_event.is_set():
                break

            cap = None
            proc = None
            stderr_thread = None
            tail_buffer = deque(maxlen=STDERR_TAIL_LINES)
            backoff = restart_interval_s

            try:
                # 1. 打开源流（cam_origin）
                add_log(logging_queue, "info", f"[Model] 正在连接源流: {source_path}")
                cap = cv2.VideoCapture(source_url, cv2.CAP_FFMPEG)
                cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)

                # 2. 验证连接并获取分辨率
                cap_error_counter = 0
                width = None
                height = None
                while not stop_event.is_set():
                    ret, frame = cap.read()
                    if ret and frame is not None and len(frame.shape) == 3 and frame.shape[2] == 3:
                        height, width = frame.shape[0], frame.shape[1]
                        add_log(logging_queue, "info",
                                f"[Model] 源流连接成功，分辨率: {width}x{height}")
                        break
                    cap_error_counter += 1
                    if cap_error_counter >= CAP_MAX_ERROR:
                        add_log(logging_queue, "warning",
                                "[Model] 读取源流连续失败，将重建后重试")
                        break
                    time.sleep(0.1)

                if width is not None and height is not None and not stop_event.is_set():
                    # 3. 启动 ffmpeg 推流子进程（rawvideo -> libx264 -> rtsp）
                    pipeline = _build_encode_pipeline(
                        publish_url, width, height, target_fps, encoder, preset)
                    proc = pipeline.run_async(pipe_stdin=True, pipe_stderr=True)

                    # 后台线程消费 stderr，避免管道阻塞
                    stderr_thread = threading.Thread(
                        target=_stream_stderr,
                        args=(proc, logging_queue, tail_buffer),
                        daemon=True,
                    )
                    stderr_thread.start()

                    # 4. 推理推流循环
                    start_time = time.time()
                    declared_ready = False
                    cap_error_counter = 0
                    add_log(logging_queue, "info", "[Model] 开始推理推流循环")

                    while not stop_event.is_set():
                        # ffmpeg 已退出则跳出重连
                        if proc.poll() is not None:
                            tail_text = "\n".join(tail_buffer) or "(无 stderr 输出)"
                            add_log(logging_queue, "warning",
                                    f"[Model] ffmpeg 子进程退出，最近 stderr:\n{tail_text}")
                            break

                        ret, frame = cap.read()
                        if not ret or frame is None:
                            cap_error_counter += 1
                            if cap_error_counter >= CAP_MAX_ERROR:
                                add_log(logging_queue, "warning",
                                        "[Model] 读取源流连续失败，触发重连")
                                break
                            continue
                        cap_error_counter = 0

                        # 运行 YOLO 推理
                        results = model(source=frame, device=model_device,
                                        imgsz=model_imgsz, conf=model_conf, verbose=False)
                        annotated_frame = results[0].plot()

                        # 将带标注帧写入 ffmpeg stdin
                        try:
                            proc.stdin.write(annotated_frame.tobytes())
                        except (BrokenPipeError, OSError):
                            add_log(logging_queue, "warning", "[Model] ffmpeg stdin 已关闭")
                            break

                        # 就绪宽限期 + 心跳
                        if not declared_ready and (time.time() - start_time) >= READY_GRACE_S:
                            declared_ready = True
                            _set_status(ready=True)
                            add_log(logging_queue, "info", "[Model] 识别流推流就绪")
                        _set_status(last_update_time=int(round(time.time() * 1000)))

            except FileNotFoundError:
                # ffmpeg 二进制缺失：单条错误日志 + 长退避
                add_log(logging_queue, "error",
                        "未找到 ffmpeg 可执行文件，请确认已安装；将在 "
                        f"{FFMPEG_MISSING_BACKOFF_S}s 后重试")
                backoff = FFMPEG_MISSING_BACKOFF_S
            except Exception as e:
                add_log(logging_queue, "error", f"[Model] 推理/推流异常: {e}")

            finally:
                # 回收当前推流子进程与 capture
                _terminate_proc(proc)
                if stderr_thread is not None:
                    stderr_thread.join(timeout=1)
                if cap is not None:
                    try:
                        cap.release()
                    except Exception:
                        pass
                # 标记未就绪并计入一次重启
                current_restart = int(ship_status_dictionary.get(
                    "camera_recog_status", {}).get("restart_count", 0))
                _set_status(ready=False, restart_count=current_restart + 1)

            if stop_event.is_set():
                break

            # 退避后重连
            if stop_event.wait(backoff):
                break

    except Exception as e:
        add_log(logging_queue, "error", f"[Model] 进程异常: {e}")

    finally:
        stop_event.set()
        _set_status(ready=False)
        add_log(logging_queue, "info", "[Model] 进程已退出，资源已释放")

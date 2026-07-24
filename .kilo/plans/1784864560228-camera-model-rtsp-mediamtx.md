# Plan: 将 camera / model 模块改造为 RTSP→MediaMTX 推流（对齐新客户端）

## 目标与背景

将本工作区 `src/devices/camera.py`、`src/devices/model.py` 从旧版（cv2 + SharedMemory + ZeroMQ + 直读配置文件 + `global_dictionary` 状态）改造为新版客户端风格：

- **推流方式**：ZeroMQ → 通过 ffmpeg 推 RTSP 到本地 MediaMTX，参考 `feat-usv` 分支的 `camera_usv.py`。
- **状态/配置**：对齐新客户端——配置从 `config_status_dictionary` 读取，状态写入 `ship_status_dictionary`，使用 `client_id` 替换 `{client_id}`，密码从环境变量读取，采用 `camera_usv` 的自愈子进程监督模式。

### 已确认的关键决策

1. **架构：镜像 `camera_usv`，移除 SharedMemory。**
   - `camera.py` = `camera_usv` 同款（ffmpeg `passthrough`，Python 不解码帧，无 SharedMemory）。
   - `model.py` 自行从 MediaMTX `cam_origin` 取帧（cv2 解码）→ YOLO → 经 ffmpeg stdin 管道推 `cam_recog`。
   - 理由：忠实"参考 camera_usv"；raw 流零成本 passthrough；设备自包含、互不耦合。
2. **YOLO 参数**：合并进 `config/camera.recog.config.json`（无独立 `model.config.json`）。
3. **main.py 接线**：纳入计划，新增 `Camera`、`Model` 两个进程。
4. **不加 MQTT/看门狗门控**：与 `camera_usv` 一致（不论 MQTT 是否连接都推流）。`model.py` 仅依赖 `cam_origin` 就绪（`camera_status.ready == True`）。**注意**：这与 README 中"设备在 MQTT 不连接或看门狗超时时停止工作"的描述不一致，沿用 `camera_usv` 的既有行为。

### 参考实现
- `feat-usv` 的 `src/devices/camera_usv.py`（已获取全文）。
- 新客户端设备统一签名：`device_process(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary, watchdog_status_dictionary, logging_queue)`。

---

## 数据流

```
摄像头 RTSP
   │  (ffmpeg -c copy passthrough, camera.py)
   ▼
MediaMTX: rtsp://fish@127.0.0.1:29962/fish/{client_id}/cam_origin
   │  (cv2 读取, model.py)
   ▼
YOLO 推理 → annotated frame
   │  (ffmpeg stdin: rawvideo→libx264→rtsp, model.py)
   ▼
MediaMTX: rtsp://fish@127.0.0.1:29962/fish/{client_id}/cam_recog
```

前端通过 `broadcast.config.json` 中声明的两个 function（`camera-rov-original` / `camera-rov-recog`）的 `mediamtx_path` 获知两条流的路径。

### 状态字典写入（`ship_status_dictionary`，会被 `broadcast.py` 快照上报）
- `camera_status = { ready, mediamtx_path, restart_count, last_update_time }`
- `camera_recog_status = { ready, mediamtx_path, source, restart_count, last_update_time }`

---

## 改动清单（按文件）

### 1. `src/devices/camera.py` — 移植 `camera_usv`（完整重写）
将 `camera_usv.py` 的内容整体移植为 `camera.py`，函数名仍为 `camera_process`。要点：
- **签名**：`camera_process(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary, watchdog_status_dictionary, logging_queue)`。
- **等待配置**：`while "camera" not in config_status_dictionary or "mqtt" not in config_status_dictionary`。
- **源 RTSP**：`camera_rtsp_host/port/path/user` + `camera_rtsp_password_env_name`（默认 `CAMERA_RTSP_PASS`）。
- **推流目标**：`camera_mediamtx_host/port/user` + `camera_mediamtx_pass_env_name`（默认 `CAMERA_MEDIAMTX_PASS`）+ `camera_mediamtx_path`（替换 `{client_id}`）。
- **client_id**：从 `mqtt_config["mqtt_client_id_path"]`（默认 `config/client_id.txt`）读取（`_load_client_id` 等待就绪）。
- **管线**：`ffmpeg.input(src, rtsp_transport="tcp").output(dst, c="copy", rtsp_transport="tcp", f="rtsp").overwrite_output()`。
- **自愈监督**：`pipeline.run_async(pipe_stderr=True)` → 后台 stderr 线程 → 存活超 `READY_GRACE_S`(5s) 置 `ready=True` → 每 `SUPERVISION_TICK_S`(0.5s) 更新 `last_update_time` → 子进程退出则 `_terminate_proc` + `restart_count+=1` + 退避 `camera_restart_interval_s` 后重连。
- **辅助函数**（直接复用 `camera_usv` 的实现）：`_build_rtsp_url`、`_redact_credentials`、`_load_client_id`、`_build_pipeline`、`_stream_stderr`、`_terminate_proc`，常量 `READY_GRACE_S / SUPERVISION_TICK_S / FFMPEG_MISSING_BACKOFF_S / STDERR_TAIL_LINES / STDERR_WARNING_RE / CREDENTIAL_REDACT_RE`。
- **优雅退出**：`signal.SIGTERM` → `stop_event`，`finally` 置 `ready=False`。
- **配置校验**：`rtsp_host` 或 `mediamtx_path` 为空时记 error 并 return。
- 注意：不再 import `cv2`、`numpy`、`shared_memory`；不再读写 `global_dictionary`、不再有 `camera_ready`/`camera_frame_*` 字段。

### 2. `src/devices/model.py` — RTSP 取帧 + YOLO + ffmpeg 推流（完整重写）
- **签名**：`model_process(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary, watchdog_status_dictionary, logging_queue)`。
- **等待配置**：`while "camera.recog" not in config_status_dictionary or "camera" not in config_status_dictionary or "mqtt" not in config_status_dictionary`。
  - 从 `config_status_dictionary["camera"]` 取 `camera_mediamtx_*` 构造 **源 URL（cam_origin）**（`{client_id}` 替换）；密码用 `camera_mediamtx_pass_env_name`。
  - 从 `config_status_dictionary["camera.recog"]` 取 `camera_recog_mediamtx_*` 构造 **推流 URL（cam_recog）**（`{client_id}` 替换）；密码用 `camera_recog_mediamtx_pass_env_name`。
- **YOLO 参数**（来自 `camera.recog` 配置，带默认值）：`model_weight`(默认 `yolov8s.pt`)、`model_device`(默认 `0`)、`model_imgsz`(默认 `640`)、`model_conf`(默认 `0.25`)。
- **编码参数**（来自 `camera.recog` 配置，带默认值）：`camera_recog_target_fps`(默认 `15`)、`camera_recog_encoder`(默认 `libx264`)、`camera_recog_preset`(默认 `ultrafast`)。
- **重启间隔**：`camera_restart_interval_s`（来自 `camera.recog`，默认 `2`）。
- **client_id**：同上，从 mqtt 配置读取路径。
- **初始化状态**：`ship_status_dictionary["camera_recog_status"] = { ready:False, mediamtx_path, source: cam_origin_path.lstrip('/'), restart_count:0, last_update_time:0 }`。
- **SIGTERM** → `stop_event`；`_set_status(**updates)` 模式（重新赋值顶层键以跨进程可见，沿用 `camera_usv` 写法）。
- **自愈主循环**（外层重启）：
  1. 等待 `ship_status_dictionary["camera_status"]["ready"] == True`（cam_origin 已就绪），否则 `stop_event.wait(1)` 轮询。
  2. `cap = cv2.VideoCapture(source_url, cv2.CAP_FFMPEG)`；`cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)`；循环到拿到首帧（取得 `H, W`），失败累计达阈值则 `cap.release()` 后重建（沿用旧 camera.py 的重连思路，阈值用配置或默认 30）。
  3. 构造 ffmpeg 推流子进程（ffmpeg-python，stdin 管道）：
     ```
     ffmpeg.input('pipe:0', format='rawvideo', pix_fmt='bgr24',
                  s=f'{W}x{H}', r=target_fps, use_wallclock_as_timestamps=1)
          .output(publish_url, vcodec=encoder, preset=preset, tune='zerolatency',
                  pix_fmt='yuv420p', g=int(target_fps*2),
                  f='rtsp', rtsp_transport='tcp')
          .overwrite_output()
          .run_async(pipe_stdin=True, pipe_stderr=True)
     ```
  4. 启动 stderr 消费线程（`_stream_stderr` + `tail_buffer`）。
  5. 内层推理/推流循环（`stop_event` 控）：
     - `ret, frame = cap.read()`；`ret` 为假 → 记 warning + 跳出内层循环触发重启。
     - `results = model(frame, device=, imgsz=, conf=, verbose=False)`；`annotated = results[0].plot()`。
     - `proc.stdin.write(annotated.tobytes())`；捕获 `BrokenPipeError` → 跳出（ffmpeg 已退出）。
     - `proc.poll() is not None` → 跳出。
     - 存活超 `READY_GRACE_S` → `ready=True`；每轮更新 `last_update_time`。
     - 以 `stop_event.wait(0)`（非阻塞）保留可取消性；推理本身即节流，不额外 sleep。
  6. 内层结束：`_terminate_proc(proc)`、`cap.release()`、join stderr 线程、`_set_status(ready=False)`、`restart_count+=1`；若 `stop_event` 未置位则 `stop_event.wait(restart_interval_s)` 后外层重试。
- **帧率/丢帧说明**：推理若慢于 `target_fps`，ffmpeg 会等待 stdin，输出按实际产帧节奏；`CAP_PROP_BUFFERSIZE=1` 让 cv2 只缓冲最新帧，缓解延迟堆积。该项为"尽力而为"检测流。
- **依赖**：`import ffmpeg`、`import cv2`、`from ultralytics import YOLO`；辅助函数（`_build_rtsp_url` 等）从 `camera_usv` 复制一份，与 `camera.py` 各自独立（与 `camera_usv` 的独立文件风格一致；后续可抽到 `src/tools/rtsp.py` 共享，本期不强制）。
- 删除：`output_queue`、`zmq_queue` 形参；`put_jpeg_to_queue`；JPEG 编码；`camera_ready`/`camera_frame_*`/SharedMemory 全部相关逻辑。

### 3. `src/devices/singlechip.py` — 留空
清空为 0 字节（或仅保留空文件）。本期不实现单片机逻辑。

### 4. `config/camera.recog.config.json` — 合并 YOLO 参数
在现有字段基础上增加（保留已有 `camera_recog_mediamtx_*`、`camera_restart_interval_s`）：
```json
{
    "camera_recog_mediamtx_host": "127.0.0.1",
    "camera_recog_mediamtx_port": 29962,
    "camera_recog_mediamtx_user": "fish",
    "camera_recog_mediamtx_pass_env_name": "CAMERA_MEDIAMTX_PASS",
    "camera_recog_mediamtx_path": "fish/{client_id}/cam_recog",
    "camera_restart_interval_s": 2,

    "model_weight": "yolov8s.pt",
    "model_device": 0,
    "model_imgsz": 640,
    "model_conf": 0.25,

    "camera_recog_target_fps": 15,
    "camera_recog_encoder": "libx264",
    "camera_recog_preset": "ultrafast"
}
```
> `camera.config.json` 无需改动（键已与 `camera_usv` 一致）；`broadcast.config.json` 无需改动（已声明 cam_origin / cam_recog 两个 function）。

### 5. `main.py` — 接线
- import 增加：
  ```python
  from src.devices.camera import camera_process
  from src.devices.model import model_process
  ```
- `p_list` 增加（标准 5 参设备签名，置于其它进程之后、设备区）：
  ```python
  ("Camera", multiprocessing.Process(target=camera_process,
      args=(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary,
            watchdog_status_dictionary, logging_queue), daemon=True)),
  ("Model", multiprocessing.Process(target=model_process,
      args=(ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary,
            watchdog_status_dictionary, logging_queue), daemon=True)),
  ```

### 6. `requirements.txt`
- 增加 `ffmpeg-python`。
- `opencv-python` 由 `ultralytics` 传递依赖提供（保留现状，无需显式添加）。
- **系统前置依赖**：需安装 `ffmpeg` 可执行文件（`camera.py` 的 passthrough 与 `model.py` 的编码推流均依赖）。

---

## 风险与注意点
- **不加 MQTT/看门狗门控**：与 README 描述不一致；若需门控，后续在两进程主循环顶部判断 `mqtt_status_dictionary["connected"]` 与 `watchdog_status_dictionary["server_active"]`（本期按 `camera_usv` 既有行为不门控）。
- **model.py 跨设备读 camera 配置**：为构造 cam_origin 源 URL，`model.py` 只读 `config_status_dictionary["camera"]`。属有意为之的单一真源，避免重复配置。
- **启动依赖**：`model.py` 须等 `camera_status.ready == True` 才取帧；`camera.py` 重启期间 `model.py` 自然进入重试，无需额外协调。
- **推理慢于帧率**：输出为尽力而为流；如需严格帧率可改为"取最新帧"或降低 `model_imgsz`/更换更轻模型。
- **凭据安全**：沿用 `camera_usv` 的 stderr 凭据脱敏；`_build_rtsp_url` 对 userinfo 做 `urllib.parse.quote`。
- **ffmpeg 缺失**：`camera_usv` 已有 `FileNotFoundError` 退避逻辑；`model.py` 同样需要处理（run_async 同样会抛 `FileNotFoundError`）。

## 验证步骤
1. 启动 MediaMTX（端口 29962，用户 `fish`，设置 `CAMERA_MEDIAMTX_PASS`、`CAMERA_RTSP_PASS` 环境变量）。
2. `python main.py` 启动；确认日志：`[Camera] 摄像头推流就绪`、`[Model]` 附加/推理/推流就绪。
3. 用 ffplay/VLC 拉 `rtsp://fish:<pass>@127.0.0.1:29962/fish/<client_id>/cam_origin` 与 `.../cam_recog`，分别确认原始流与带标注流可播。
4. 观察 MQTT 服务器收到 `camera_status` 与 `camera_recog_status`（`ready/restart_count/last_update_time`）。
5. 中断摄像头 RTSP 源，确认 `camera.py` 自动重连、`model.py` 在 cam_origin 不可用后重试并恢复。
6. `Ctrl+C` / SIGTERM 主进程，确认两子进程 ffmpeg 被回收、`ready=False`。

## 开放问题（默认按上文处理，可在实现期再确认）
- 是否需要对 camera/model 增加 MQTT/看门狗门控（默认：否）。
- 编码默认参数（`libx264/ultrafast/15fps`）是否满足前端播放要求（默认：是；有 GPU 可改 `h264_nvenc` 等）。

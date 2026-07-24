# Plan: Complete `src/devices/singlechip.py` — 机械臂与灯光串口控制

## 目标
实现 `src/devices/singlechip.py`：通过串口驱动机械臂（舵机）和灯光，并按看门狗要求持续发送 ping 令单片机存活。

## 上下文（已确认）
- **消息通路**：Server → MQTT `server_command_topic` → `mqtt_receive_queue` → `dispatch.py`
  将 `mechanical_arm_control` / `light_control` 路由到 `singlechip_receive_queue`，
  投递的是完整 `MQTTMessageContent`；其 `.payload` = `{action_type, command:{command_type, parameters}}`。
- **依赖**：`pyserial` 已在 `requirements.txt`。
- **进程签名**：保持不变（`main.py` 已按现状接线）：
  `(singlechip_receive_queue, ship_status_dictionary, config_status_dictionary, mqtt_status_dictionary, watchdog_status_dictionary, logging_queue)`。
- **配置**：`config_status_dictionary["singlechip"]`（来自 `config/singlechip.config.json`）：
  `device_path`、`baud_rate`、`send_ping_interval_s`、`serial_timeout_s`、`retry_interval_s`。

## 已确认设计决策
1. **舵机方向映射**：`mechanical_arm_action == "stretch"` → 命令 `11` 数据字节 `0xFF`（正转/放/伸出）；
   `== "shrink"` → `0x00`（反转/收/回缩）。依据协议笔记 “FF放 00收”。
2. **响应处理 = 最小化**：只发 ping，**不读串口响应**、不校验 ping 回执、不查询/上报 EB 状态。
3. **并发模型**：单线程主循环，**无读串口守护线程**。
4. **不门控**：ping 必须持续发送，不依赖 MQTT/服务器连接状态（满足“无论设备是否开启”）。

## 协议 ↔ 命令映射表
| MQTT command_type + parameter | 串口帧 |
|---|---|
| `mechanical_arm_control` → `mechanical_arm_enable: bool` | `27 CC 01 01 FF/00 AF` |
| `mechanical_arm_control` → `mechanical_arm_action: "stretch"\|"shrink"` | `27 CC 11 01 FF/00 AF` |
| `light_control` → `light_enable: bool` | `27 CC 02 01 FF/00 AF` |
| `light_control` → `light1_intensity`/`light2_intensity` (0–1) | `27 CC 12 08 <us1 le u32><us2 le u32> AF` |
| 看门狗 ping | `27 CC 00 01 <rand byte> AF`，每 `send_ping_interval_s` |

- 亮度换算：`us = clamp(int(round(1100 + clamp(i,0,1) * 800)), 1100, 1900)`，多字节整数小端序（`struct.pack('<I', us)`）。
- 帧头 `0x27 0xCC`、帧尾 `0xAF` 常量化。
- enable：`True→0xFF`，`False→0x00`。

## 实现任务（有序）
1. **导入**：`serial`、`struct`、`os`、`signal`、`threading`，保留现有 `multiprocessing`、`queue`、`time`、`add_log`、`MQTTMessageContent`。
2. **帧构造纯函数**（返回 `bytes`）：
   - `_build_ping(byte)` → `27 CC 00 01 <byte> AF`
   - `_build_servo_enable(enable: bool)`
   - `_build_servo_action(direction_byte: int)`（`0xFF`/`0x00`）
   - `_build_light_enable(enable: bool)`
   - `_build_light_brightness(us1: int, us2: int)`
3. **`_intensity_to_us(intensity)`**：clamp + 换算到 1100–1900us。
4. **串口 I/O**：
   - `_open_serial(config)`：`serial.Serial(port=device_path, baudrate=baud_rate, timeout=serial_timeout_s)`；失败抛异常由调用方处理。
   - `_send_frame(serial_conn, frame)`：`write`+`flush`；写异常 → 关闭、置 `None`（触发重连）；可选 `reset_input_buffer()` 做缓冲卫生（非响应解析）。
5. **主循环**（SIGTERM `stop_event` 保护）：
   - `serial_conn` 为 `None` 时尝试 `_open_serial`，失败 → warning 日志 + `sleep(retry_interval_s)` + 更新状态 + continue。
   - 记录 `last_ping_time`；若 `now - last_ping_time >= send_ping_interval_s` → 发 ping（随机字节用 `os.urandom(1)[0]`），刷新 `last_ping_time`。
   - `remaining = max(0.0, send_ping_interval_s - (now-last_ping_time))`（下限 `0.01` 防忙等），
     `singlechip_receive_queue.get(timeout=remaining)`；`queue.Empty` → continue。
   - `_handle_command(message)`：解析 `payload["command"]["command_type"]` 与 `parameters`，
     按映射表发送对应帧；每个在场的参数独立处理；单个命令可能含多参数（如 enable + action），按 enable→action、enable→brightness 顺序发送。
6. **参数健壮性**：缺失/类型错误/未知 action 值 → warning 日志并跳过该项，**绝不**让进程崩溃。
   - 维护本地 `light1_us`/`light2_us`（默认 1100），使仅含一路 intensity 的命令也能拼出完整 `12` 帧。
7. **状态上报（最小）**：写入 `ship_status_dictionary["singlechip_status"] = {"connected": bool, "last_update_time": ms}`（用整体重赋值以跨进程传播，参考 camera/model 的 `_set_status`）。
8. **优雅退出**：`SIGTERM` 触发 `stop_event`；`finally` 中关闭串口、置 `connected=False`、日志。

## 配置字段用途
- `device_path`、`baud_rate` → 打开串口。
- `send_ping_interval_s` → ping 节拍与队列 get 超时。
- `retry_interval_s` → 串口打开失败后的重连退避。
- `serial_timeout_s` → pyserial 读超时（本方案不读，仅传入，moot）。

## 错误与自愈
- 串口打开失败 → `retry_interval_s` 后重试，循环存活；ping/命令在重连成功后恢复。
- 写失败（设备掉线）→ 关闭并下轮重连。
- 命令参数异常 → 跳过该项，记录 warning。

## 验证
- 静态：`python -c "import ast; ast.parse(open('src/devices/singlechip.py').read())"`。
- 帧逐字节核对：按 `SingleChipProtocol.md` 示例校验各构造函数输出（如 1500us → `DC 05 00 00`，1200us → `B0 04 00 00`）。
- 硬件：启动机械臂→动作；启动灯光→调亮度；观察 ping 每 0.5s；拔插 USB 串口→自动重连。

## 范围外
- 不读/解析串口响应、不校验 ping 回执、不查询 EB、不上报舵机/灯光真实状态。
- 不修改 `main.py`、`dispatch.py`、配置文件或协议文档。

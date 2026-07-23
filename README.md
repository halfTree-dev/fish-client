# 进程间关系
以下是工控机的进程

- 各个 Devices
    各个 Device 按照设备名称命名，每个设备都通过实际的硬件和外设情况，更新 ship_status_dictionary 的信息，并接受来自 [device]_receive_queue 的消息。

    本地的设备将在 MQTT 不连接或看门狗超时时停止工作。

- Broadcast
    broadcast.py 作为发布器，将 ship_status_dictionary 的信息，以一定频率发送到 mqtt_publish_queue。这仅在看门狗正常和 MQTT 连接正常时发生。

    broadcast 本身不负责初始化 ship_status_dictionary，该字典默认为空 `{}`，每个设备子进程都有能力修改并向上添加内容，broadcast 再将这些添加的内容统一发送。

- Dispatch
    dispatch.py 作为分发器，直接获取 mqtt_receive_queue 的信息，并根据消息类型分发到其它模块

    根据消息类型，mqtt_receive_queue 的消息将根据类型被分发到以下队列中：
        - watchdog_receive_queue
        - [device]_receive_queue
    
    该进程将丢弃异常消息。

- Watchdog
    watchdog.py 作为看门狗，工作流程如下：
        - 当 MQTT 正常连接时，向服务器不断广播自身的情况
        - 当 MQTT 正常连接时，监听服务器发回保持连接的消息，维护上一次收到服务器的间隔时间
    看门狗的状况将同步到 watchdog_status_dictionary，其包含以下字段
        - server_active，布尔值，该值将在服务器在过去一段时间内有响应激活。

    通过 mqtt_publish_queue 发送 MQTT 信息；
    通过 watchdog_receive_queue 接受来自 MQTT 信息。

- MQTT
    mqtt.py 作为一个生产者，维持到 MQTT 服务器的连接，断开连接时自然恢复

    连接的情况将同步到 mqtt_status_dictionary，其包含以下字段
        - connected，布尔值

    通过 mqtt_publish_queue 发送 MQTT 信息，队列的元素为 `MQTTMessageContent`；
    将接收到的消息传入 mqtt_receive_queue，队列的元素为 `MQTTMessageContent`；

- Logger
    logger.py 作为一个日志输出者。

    通过一个 logging_queue 接受其他进程需要广播的日志内容，队列的元素为 `LoggerContent`；

- Config
    config.py 作为一个配置读取者。

    读取的配置将同步到 config_status_dictionary，供进程读取。


# 总流程

围绕 MQTT 推流，有

MQTT 接受流：message -> mqtt_receive_queue -> dispatch -> watchdog_receive_queue 或 [device]_receive_queue。

MQTT 状态发送流：devices -> ship_status_dictionary -> broadcast -> mqtt_publish_queue

MQTT 看门狗发送流：watchdog -> mqtt_publish_queue

此外，watchdog_status_dictionary、mqtt_publish_queue、config_status_dictionary 将影响进程行为。

# FFMPEG

应当安装 ffmpeg 适配 ffmpeg-python
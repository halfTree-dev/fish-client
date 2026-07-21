"""
motor.py
负责驱动一对电机（基于 PWM），并将电机状态更新到 ship_status_dictionary 中。
"""

import multiprocessing
import multiprocessing.managers
import queue
import time

from periphery import PWM

from src.services.mqtt import MQTTMessageContent
from src.tools.logger import add_log

# 电机参数
# PWM 频率（Hz）
PWM_FREQ = 400
# 正常极性下 0 转速的占空比（1.5ms 高电平）
INIT_DUTY_NORMAL = 0.6
# 正转最快（2ms 高电平）-> inverse 设置值 0.2
MIN_DUTY_INVERSED = 1 - 0.8
# 反转最快（1ms 高电平）-> inverse 设置值 0.6
MAX_DUTY_INVERSED = 1 - 0.4
# 0 转速 -> inverse 设置值 0.4
MID_DUTY_INVERSED = 1 - INIT_DUTY_NORMAL


def _speed_to_duty(speed: float) -> float:
    # speed 为归一化转速（-1.0 ~ 1.0），直接映射到占空比
    slope = (MIN_DUTY_INVERSED - MAX_DUTY_INVERSED) / 2  # 斜率 = (0.2 - 0.6) / 2 = -0.2
    duty = MID_DUTY_INVERSED + (speed * slope)
    # 边界限制：确保占空比在 0.2 ~ 0.6 之间
    return round(max(MIN_DUTY_INVERSED, min(MAX_DUTY_INVERSED, duty)), 2)


def _init_motor_data() -> dict:
    return {
        "started": False,
        "motor1": {"set_speed": 0.0},
        "motor2": {"set_speed": 0.0},
    }


def _gates_active(mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                  watchdog_status_dictionary: multiprocessing.managers.DictProxy) -> bool:
    return (mqtt_status_dictionary.get("connected", False) and
            watchdog_status_dictionary.get("server_active", False))


def motor_start(motor_data: dict,
                local_pwms: dict,
                chip_motor1: int,
                chip_motor2: int,
                init_delay_ms: int,
                logging_queue: multiprocessing.Queue) -> bool:
    # 打开两路 PWM 通道、配置参数并执行上电校准；成功返回 True
    motor_data["started"] = True
    motor_data["motor1"]["set_speed"] = 0.0
    motor_data["motor2"]["set_speed"] = 0.0
    add_log(logging_queue, "info", "准备启动电机")

    try:
        for name, chip in (("motor1", chip_motor1), ("motor2", chip_motor2)):
            pwm = PWM(chip, 0)
            pwm.frequency = PWM_FREQ
            pwm.polarity = "inversed"
            pwm.duty_cycle = MID_DUTY_INVERSED
            pwm.enable()
            local_pwms[name] = pwm

        time.sleep(init_delay_ms / 1000.0)
        add_log(logging_queue, "info", "电机初始化和校准完成，已启动")
        return True

    except Exception as e:
        add_log(logging_queue, "error", "电机启动失败: " + str(e))
        motor_data["started"] = False
        for pwm in local_pwms.values():
            try:
                pwm.close()
            except Exception:
                pass
        local_pwms.clear()
        time.sleep(init_delay_ms / 1000.0)
        return False


def motor_stop(motor_data: dict,
               local_pwms: dict,
               logging_queue: multiprocessing.Queue):
    # 恢复 0 转速占空比，关闭并释放 PWM 通道
    motor_data["started"] = False
    motor_data["motor1"]["set_speed"] = 0.0
    motor_data["motor2"]["set_speed"] = 0.0

    try:
        for pwm in local_pwms.values():
            pwm.duty_cycle = MID_DUTY_INVERSED
            time.sleep(0.01)
            pwm.close()
        local_pwms.clear()

        add_log(logging_queue, "info", "电机已停止并释放资源")
    except Exception as e:
        add_log(logging_queue, "error", "电机停止失败: " + str(e))


def motor_control(motor_data: dict,
                  command_params: dict,
                  local_pwms: dict,
                  logging_queue: multiprocessing.Queue):
    # 读取转速指令（-1.0 ~ 1.0），直接计算占空比并设置 PWM
    speed1 = command_params.get("motor1_set_speed", 0.0)
    speed2 = command_params.get("motor2_set_speed", 0.0)
    motor_data["motor1"]["set_speed"] = speed1
    motor_data["motor2"]["set_speed"] = speed2

    try:
        duty1 = MID_DUTY_INVERSED
        duty2 = MID_DUTY_INVERSED

        if "motor1" in local_pwms:
            duty1 = _speed_to_duty(speed1)
            local_pwms["motor1"].duty_cycle = duty1

        if "motor2" in local_pwms:
            duty2 = _speed_to_duty(speed2)
            local_pwms["motor2"].duty_cycle = duty2

        add_log(logging_queue, "info",
                f"电机控制指令执行: motor1={speed1}, motor2={speed2}, "
                f"duty1={duty1}, duty2={duty2}")
    except (ValueError, TypeError):
        add_log(logging_queue, "warning",
                "无效的转速参数，必须为数字: motor1_set_speed="
                + str(command_params.get("motor1_set_speed"))
                + ", motor2_set_speed="
                + str(command_params.get("motor2_set_speed")))
    except Exception as e:
        add_log(logging_queue, "error", "电机控制失败: " + str(e))


def motor_process(motor_receive_queue: multiprocessing.Queue,
                  ship_status_dictionary: multiprocessing.managers.DictProxy,
                  config_status_dictionary: multiprocessing.managers.DictProxy,
                  mqtt_status_dictionary: multiprocessing.managers.DictProxy,
                  watchdog_status_dictionary: multiprocessing.managers.DictProxy,
                  logging_queue: multiprocessing.Queue,
                  ):
    # 等待电机配置加载完成
    while "motor" not in config_status_dictionary:
        time.sleep(1)
    motor_config = config_status_dictionary["motor"]

    chip_motor1 = motor_config.get("pwm_chip_motor1", 1)
    chip_motor2 = motor_config.get("pwm_chip_motor2", 2)
    init_delay_ms = motor_config.get("init_delay_ms", 5000)

    # 初始化 ship_status_dictionary 中的 motor_data（若尚未存在）
    if "motor_data" not in ship_status_dictionary:
        # DictProxy 嵌套字典不可跨进程可见，需重新赋值顶层键以传播
        ship_status_dictionary["motor_data"] = dict(_init_motor_data())

    add_log(logging_queue, "info",
            f"电机进程启动，PWM 芯片: motor1={chip_motor1}, motor2={chip_motor2}, "
            f"校准延时: {init_delay_ms}ms")

    local_pwms = {}
    motor_data = dict(ship_status_dictionary.get("motor_data", _init_motor_data()))

    while True:
        try:
            # 闸门状态：仅在 MQTT 连接正常且服务器看门狗活跃时允许电机运转
            gates_active = _gates_active(mqtt_status_dictionary, watchdog_status_dictionary)
            motors_started = motor_data.get("started", False)

            # 闸门翻转时启停电机
            if gates_active and not motors_started:
                if motor_start(motor_data, local_pwms, chip_motor1, chip_motor2,
                               init_delay_ms, logging_queue):
                    ship_status_dictionary["motor_data"] = dict(motor_data)
            elif not gates_active and motors_started:
                motor_stop(motor_data, local_pwms, logging_queue)
                ship_status_dictionary["motor_data"] = dict(motor_data)

            # 消费电机控制命令（仅电机已启动时执行）
            try:
                message: MQTTMessageContent = motor_receive_queue.get(timeout=0.1)
            except queue.Empty:
                continue

            if message is not None:
                if not motor_data.get("started", False):
                    add_log(logging_queue, "debug", "电机未启动，丢弃电机控制命令")
                else:
                    payload = message.payload if isinstance(message.payload, dict) else {}
                    command = payload.get("command") if isinstance(payload.get("command"), dict) else {}
                    if command is not None:
                        parameters = command.get("parameters") if isinstance(command.get("parameters"), dict) else {}
                        if parameters is not None:
                            motor_control(motor_data, parameters, local_pwms, logging_queue)
                        else:
                            add_log(logging_queue, "warn", "不完整的电机命令")                            
                    else:
                        add_log(logging_queue, "warn", "不完整的电机命令")
                    ship_status_dictionary["motor_data"] = dict(motor_data)

        except Exception as e:
            add_log(logging_queue, "warning", "电机进程中发生错误：" + str(e))
            time.sleep(0.1)

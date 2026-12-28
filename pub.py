import argparse
import json
import logging
import signal
import subprocess
import sys
import time
from concurrent.futures import TimeoutError as FutureTimeout
from threading import Event

from awscrt import io, mqtt5
from awscrt.exceptions import AwsCrtError
from awsiot import mqtt5_client_builder
from bme280 import BME280


def clock_synchronized():
    try:
        result = subprocess.run(
            ["timedatectl", "show", "--property=NTPSynchronized", "--value"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=2, check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return result.stdout.strip() == b"yes"


def measurement_times():
    last = None
    while True:
        if not clock_synchronized():
            logging.warning("時刻同期を確認できないため測定を保留します")
            yield None
            time.sleep(10)
            continue

        # 再起動した分は既に送信した可能性があるため、次の分から測定する。
        minute = int(time.time() // 60) * 60
        if last is None:
            last = minute
        elif minute > last:
            last = minute
            yield minute
        else:
            yield None

        now = time.time()
        if now < last + 60:
            time.sleep(60 - now % 60)


def measure():
    with BME280() as sensor:
        sensor.open(0, 0)
        sensor.setup()
        return sensor.measure()


class Publisher:
    def __init__(self, args):
        self.args = args
        self.client = None
        self.connected = Event()
        self.stopped = Event()
        self.stopping = False

    def _connect(self):
        ready = Event()

        def connected(_):
            self.connected.set()
            ready.set()

        def disconnected(_):
            self.connected.clear()
            ready.set()

        self.stopped.clear()
        # SDKの自動再接続より先に、送信元で未確認の1件を破棄または再送する。
        client = mqtt5_client_builder.mtls_from_path(
            endpoint=self.args.endpoint,
            port=self.args.port,
            cert_filepath=self.args.cert,
            pri_key_filepath=self.args.key,
            ca_filepath=self.args.ca_file,
            client_id=self.args.client_id,
            session_behavior=mqtt5.ClientSessionBehaviorType.CLEAN,
            offline_queue_behavior=mqtt5.ClientOperationQueueBehaviorType.FAIL_ALL_ON_DISCONNECT,
            retry_jitter_mode=io.ExponentialBackoffJitterMode.NONE,
            min_reconnect_delay_ms=120000,
            max_reconnect_delay_ms=120000,
            keep_alive_interval_sec=60,
            ping_timeout_ms=5000,
            connack_timeout_ms=5000,
            ack_timeout_sec=5,
            on_lifecycle_connection_success=connected,
            on_lifecycle_connection_failure=disconnected,
            on_lifecycle_disconnection=disconnected,
            on_lifecycle_stopped=lambda _: self.stopped.set(),
        )
        client.start()
        self.client = client
        if not ready.wait(6) or not self.connected.is_set():
            raise ConnectionError("MQTTに接続できません")

    def close(self):
        if self.client is None:
            return True
        if not self.stopping:
            self.client.stop()
            self.stopping = True
        # TLSの応答待ち中は停止通知が遅れる。完了するまでは次の接続を作らない。
        if not self.stopped.wait(5):
            logging.warning("MQTTの停止処理が続いているため送信を見送ります")
            return False
        self.client = None
        self.stopping = False
        self.connected.clear()
        return True

    def send(self, timestamp, values):
        temperature, pressure, humidity = values
        packet = mqtt5.PublishPacket(
            topic=self.args.topic,
            qos=mqtt5.QoS.AT_LEAST_ONCE,
            payload=json.dumps({
                "timestamp": timestamp,
                "temperature": temperature,
                "pressure": pressure,
                "humidity": humidity,
            }, allow_nan=False).encode("utf-8"),
        )
        for delay in (0, 2, 5):
            if delay:
                if time.time() + delay >= timestamp + 60:
                    break
                time.sleep(delay)
                if not clock_synchronized():
                    break
            if not timestamp <= time.time() < timestamp + 60:
                break
            if self.stopping or not self.connected.is_set():
                if not self.close():
                    return False
            try:
                if self.client is None:
                    self._connect()
                remaining = timestamp + 60 - time.time()
                if not 0 < remaining <= 60:
                    break
                future = self.client.publish(packet)
                ack = future.result(timeout=min(6, remaining)).puback
                if ack and ack.reason_code in (
                    mqtt5.PubackReasonCode.SUCCESS, mqtt5.PubackReasonCode.NO_MATCHING_SUBSCRIBERS,
                ):
                    return True
                logging.warning("MQTTの送信が拒否されました")
                if ack and ack.reason_code in (
                    mqtt5.PubackReasonCode.NOT_AUTHORIZED,
                    mqtt5.PubackReasonCode.TOPIC_NAME_INVALID,
                    mqtt5.PubackReasonCode.PAYLOAD_FORMAT_INVALID,
                ):
                    self.close()
                    return False
            except (OSError, FutureTimeout, AwsCrtError):
                logging.warning("MQTTの接続または送信を確認できません")
            # QoS 1の応答待ちは切断後もSDK内に残り得るため、停止完了を待ってから再試行する。
            if not self.close():
                return False
        return False


def run(args):
    publisher = Publisher(args)
    try:
        for timestamp in measurement_times():
            # 測定できない間もSDKが自動再接続を続けないようにする。
            if timestamp is None:
                publisher.close()
                continue
            try:
                values = measure()
            except OSError:
                logging.warning("BME280を読み取れないため今回の測定をスキップします")
                publisher.close()
                continue
            if not publisher.send(timestamp, values):
                logging.error("今回の測定を送信できませんでした")
    finally:
        publisher.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--port", default=8883, type=int)
    parser.add_argument("--cert", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--ca_file", required=True)
    parser.add_argument("--client_id", required=True)
    parser.add_argument("--topic", required=True)
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        run(args)
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError, RuntimeError, AwsCrtError):
        logging.error("測定サービスを継続できません。接続設定と証明書を確認してください")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

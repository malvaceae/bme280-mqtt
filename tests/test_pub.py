import json
import subprocess
import unittest
from argparse import Namespace
from concurrent.futures import Future, TimeoutError as FutureTimeout
from unittest.mock import Mock, call, patch

from awscrt import mqtt5

import pub


MINUTE = 1800000000
VALUES = (23.45, 1012.34, 56.78)
ARGS = Namespace(
    endpoint="broker.example.invalid", port=8883, cert="sensor.crt", key="sensor.key",
    ca_file="root.pem", client_id="test-sensor", topic="$aws/rules/test_rule/room",
)


class Clock:
    def __init__(self):
        self.now = MINUTE + 15
        self.waits = []

    def time(self):
        return self.now

    def sleep(self, seconds):
        if seconds <= 0 or len(self.waits) > 20:
            raise AssertionError("待機時間または回数が不正です")
        self.waits.append(seconds)
        self.now += seconds


class ScheduleTest(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        timer = patch.object(pub, "time", self.clock)
        timer.start()
        self.addCleanup(timer.stop)

    @patch("pub.subprocess.run")
    def test_time_sync_requires_positive_response(self, check):
        check.side_effect = [
            subprocess.CompletedProcess([], 0, b"yes\n"),
            subprocess.CompletedProcess([], 0, b"no\n"),
            FileNotFoundError(),
            subprocess.TimeoutExpired("timedatectl", 2),
        ]
        self.assertTrue(pub.clock_synchronized())
        for _ in range(3):
            self.assertFalse(pub.clock_synchronized())
        self.assertLessEqual(check.call_args.kwargs["timeout"], 2)

    @patch("pub.clock_synchronized", return_value=True)
    def test_no_backfill_or_duplicate_after_clock_jump_and_restart(self, sync):
        ticks = pub.measurement_times()
        self.assertEqual(next(ticks), MINUTE + 60)
        self.clock.now += 184.2
        self.assertEqual(next(ticks), MINUTE + 240)
        self.clock.now -= 90
        self.assertIsNone(next(ticks))
        self.assertIsNone(next(ticks))
        self.assertEqual(next(ticks), MINUTE + 300)
        self.assertEqual(next(pub.measurement_times()), MINUTE + 360)

    @patch("pub.clock_synchronized")
    def test_unsynchronized_clock_does_not_set_a_future_watermark(self, sync):
        self.clock.now += 86400

        def check():
            if self.clock.now > MINUTE + 86400:
                self.clock.now = MINUTE + 10
                return False
            return True

        sync.side_effect = check
        with self.assertLogs(level="WARNING"):
            ticks = pub.measurement_times()
            self.assertIsNone(next(ticks))
            self.assertEqual(next(ticks), MINUTE + 60)

    @patch("pub.clock_synchronized", side_effect=[True, False, False, True])
    def test_sync_loss_suspends_measurement(self, sync):
        with self.assertLogs(level="WARNING"):
            ticks = pub.measurement_times()
            self.assertIsNone(next(ticks))
            self.assertIsNone(next(ticks))
            self.assertEqual(next(ticks), MINUTE + 60)
        self.assertEqual(self.clock.waits, [45, 10, 10])

    @patch("pub.Publisher")
    @patch("pub.BME280")
    @patch("pub.measurement_times", return_value=[MINUTE, MINUTE + 60])
    def test_spi_failure_skips_one_minute_and_reopens(self, times, device, publisher):
        sensor = device.return_value.__enter__.return_value
        sensor.setup.side_effect = [OSError("private value"), None]
        sensor.measure.return_value = VALUES
        with self.assertLogs(level="WARNING") as logs:
            pub.run(ARGS)
        self.assertNotIn("private value", str(logs.output))
        self.assertEqual(sensor.open.call_args_list, [call(0, 0), call(0, 0)])
        self.assertEqual(device.return_value.__exit__.call_count, 2)
        publisher.return_value.send.assert_called_once_with(MINUTE + 60, VALUES)
        self.assertEqual(publisher.return_value.method_calls, [
            call.close(), call.send(MINUTE + 60, VALUES), call.close(),
        ])


def completed(reason=mqtt5.PubackReasonCode.SUCCESS):
    future = Future()
    ack = mqtt5.PubackPacket(reason_code=reason)
    future.set_result(mqtt5.PublishCompletionData(puback=ack))
    return future


class PublisherTest(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.clock.now = MINUTE
        self.clients = []
        self.outcomes = []
        self.events = []
        self.connections = []
        for mock in (
            patch.object(pub, "time", self.clock),
            patch("pub.clock_synchronized", return_value=True),
            patch("pub.mqtt5_client_builder.mtls_from_path", side_effect=self.create),
        ):
            mock.start()
            self.addCleanup(mock.stop)
        self.publisher = pub.Publisher(ARGS)
        self.addCleanup(self.publisher.close)

    def create(self, **options):
        client = Mock(spec=mqtt5.Client)
        client.options = options
        self.clients.append(client)

        def start():
            self.events.append("start")
            event = self.connections.pop(0) if self.connections else "success"
            options["on_lifecycle_connection_" + event](None)

        def stop():
            self.events.append("stop")
            options["on_lifecycle_stopped"](None)

        def publish(packet):
            self.events.append("publish")
            return self.outcomes.pop(0) if self.outcomes else completed()

        client.start.side_effect = start
        client.stop.side_effect = stop
        client.publish.side_effect = publish
        return client

    def test_wire_format_qos_and_connection_reuse(self):
        self.assertTrue(self.publisher.send(MINUTE, VALUES))
        self.clock.now += 60
        self.assertTrue(self.publisher.send(MINUTE + 60, VALUES))
        self.assertEqual(len(self.clients), 1)
        client = self.clients[0]
        self.assertEqual(client.options["offline_queue_behavior"],
                         mqtt5.ClientOperationQueueBehaviorType.FAIL_ALL_ON_DISCONNECT)
        self.assertEqual(client.options["session_behavior"], mqtt5.ClientSessionBehaviorType.CLEAN)
        self.assertEqual(client.options["client_id"], ARGS.client_id)
        packet = client.publish.call_args.args[0]
        self.assertEqual(packet.topic, ARGS.topic)
        self.assertEqual(packet.qos, mqtt5.QoS.AT_LEAST_ONCE)
        self.assertEqual(json.loads(packet.payload), {
            "timestamp": MINUTE + 60,
            "temperature": 23.45,
            "pressure": 1012.34,
            "humidity": 56.78,
        })

    def test_ack_timeout_stops_old_client_before_same_sample_is_retried(self):
        missing_ack = Mock(spec=Future)
        missing_ack.result.side_effect = FutureTimeout("private response")
        self.outcomes = [missing_ack, completed(mqtt5.PubackReasonCode.NO_MATCHING_SUBSCRIBERS)]
        with self.assertLogs(level="WARNING") as logs:
            self.assertTrue(self.publisher.send(MINUTE, VALUES))
        missing_ack.result.assert_called_once_with(timeout=6)
        self.assertEqual(self.events, ["start", "publish", "stop", "start", "publish"])
        sent = [c.publish.call_args.args[0].payload for c in self.clients]
        self.assertEqual(sent[0], sent[1])
        for value in ("private response", ARGS.topic, ARGS.key, str(VALUES[0]), str(MINUTE)):
            self.assertNotIn(value, str(logs.output))

    def test_bounded_connect_failures_and_recovery_with_new_measurement(self):
        self.connections = ["failure"] * 3
        with self.assertLogs(level="WARNING"):
            self.assertFalse(self.publisher.send(MINUTE, VALUES))
        self.assertEqual(self.events, ["start", "stop"] * 3)
        self.assertEqual(self.clock.waits, [2, 5])
        self.clock.now += 60
        self.assertTrue(self.publisher.send(MINUTE + 60, VALUES))
        packet = self.clients[-1].publish.call_args.args[0]
        self.assertEqual(json.loads(packet.payload)["timestamp"], MINUTE + 60)

    def test_late_stop_never_overlaps_clients_or_terminates_sampling(self):
        self.assertTrue(self.publisher.send(MINUTE, VALUES))
        old = self.clients[0]
        old.stop.side_effect = None
        old.options["on_lifecycle_disconnection"](None)
        with patch.object(self.publisher.stopped, "wait", return_value=False) as wait:
            with self.assertLogs(level="WARNING"):
                for _ in range(2):
                    self.clock.now += 60
                    self.assertFalse(self.publisher.send(self.clock.now, VALUES))
            self.assertTrue(wait.called)
            self.assertLessEqual(wait.call_args.args[0], 5)
        old.stop.assert_called_once_with()
        self.assertEqual(len(self.clients), 1)
        old.options["on_lifecycle_stopped"](None)
        self.clock.now += 60
        self.assertTrue(self.publisher.send(self.clock.now, VALUES))
        self.assertEqual(len(self.clients), 2)
        self.assertEqual(self.clients[1].publish.call_count, 1)

    def test_idle_disconnect_and_negative_ack(self):
        self.assertTrue(self.publisher.send(MINUTE, VALUES))
        self.clients[0].options["on_lifecycle_disconnection"](None)
        self.clock.now += 60
        self.outcomes = [completed(mqtt5.PubackReasonCode.QUOTA_EXCEEDED)] * 3
        with self.assertLogs(level="WARNING"):
            self.assertFalse(self.publisher.send(MINUTE + 60, VALUES))
        self.assertEqual(self.events, ["start", "publish", "stop"] * 4)

    def test_access_denied_is_not_retried(self):
        self.outcomes = [completed(mqtt5.PubackReasonCode.NOT_AUTHORIZED)]
        with self.assertLogs(level="WARNING"):
            self.assertFalse(self.publisher.send(MINUTE, VALUES))
        self.assertEqual(self.events, ["start", "publish", "stop"])

    def test_missing_ack_near_minute_boundary_is_not_retried(self):
        self.clock.now += 59
        future = Mock(spec=Future)
        future.result.side_effect = ConnectionError()
        self.outcomes = [future]
        with self.assertLogs(level="WARNING"):
            self.assertFalse(self.publisher.send(MINUTE, VALUES))
        future.result.assert_called_once_with(timeout=1)
        self.assertEqual(self.events, ["start", "publish", "stop"])
        self.assertEqual(self.clock.waits, [])

    def test_future_or_expired_measurements_cannot_be_published(self):
        self.assertFalse(self.publisher.send(MINUTE + 60, VALUES))
        self.assertFalse(self.publisher.send(MINUTE - 60, VALUES))
        self.assertEqual(self.events, [])

    def test_no_retry_after_sync_loss(self):
        self.connections = ["failure"]
        with patch("pub.clock_synchronized", return_value=False), self.assertLogs(level="WARNING"):
            self.assertFalse(self.publisher.send(MINUTE, VALUES))
        self.assertEqual(self.events, ["start", "stop"])

    @patch("pub.measure", return_value=VALUES)
    def test_idle_disconnect_is_stopped_before_waiting_for_sync_or_spi(self, read):
        for problem in ("clock", "spi"):
            with self.subTest(problem=problem):
                self.events.clear()

                def ticks():
                    yield MINUTE
                    self.clients[-1].options["on_lifecycle_disconnection"](None)
                    self.clock.now += 60
                    if problem == "clock":
                        yield None
                    else:
                        read.side_effect = OSError()
                        yield MINUTE + 60
                    self.assertEqual(self.events, ["start", "publish", "stop"])
                    self.clock.now += 60
                    read.side_effect = None
                    yield MINUTE + 120

                self.clock.now = MINUTE
                with patch("pub.measurement_times", ticks), patch("pub.logging.warning") as warning:
                    pub.run(ARGS)
                self.assertEqual(warning.call_count, int(problem == "spi"))
                self.assertEqual(self.events, ["start", "publish", "stop"] * 2)

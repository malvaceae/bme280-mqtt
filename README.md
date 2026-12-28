# BME280 MQTT

LinuxでBME280を毎分1回測定し、AWS IoT Device SDK for Python v2を使ってMQTT 5のQoS 1で送信します。通信には相互TLSを使います。

## 準備

Python 3.8以上と `timedatectl` が使える環境で、SPIバス0、チップセレクト0を有効にします。実行ユーザーには `/dev/spidev0.0` と証明書・鍵の読み取りに必要な権限を付与します。

このリポジトリと同じ親ディレクトリに `bme280-spi` の0.2.0を配置します。Raspberry Pi OSやUbuntuでこのリポジトリのルートから実行します。

```sh
sudo apt-get install --no-install-recommends build-essential python3-dev python3-venv
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

## 送信

秘密鍵と証明書はリポジトリの外に置き、秘密鍵は実行ユーザーだけが読めるようにします。送信先で端末証明書を有効にし、指定したクライアントIDでの接続とトピックへの発行を許可します。

次は架空の接続例です。接続先のホスト名、証明書のパス、クライアントID、トピックを置き換えてください。ポートの既定値は8883です。Basic Ingestのトピックはシェルで `$aws` が展開されないようにシングルクォートで囲みます。

```sh
python pub.py \
  --endpoint broker.example.invalid \
  --cert /etc/sensor/device.crt \
  --key /etc/sensor/device.key \
  --ca_file /etc/sensor/root.pem \
  --client_id sample-sensor \
  --topic '$aws/rules/sample_rule/environment'
```

送信するJSONは次の4項目です。

| 項目 | 値 |
| --- | --- |
| `timestamp` | 測定した分の先頭のUnix秒 (UTC) |
| `temperature` | 気温 (℃) |
| `pressure` | 現地気圧 (hPa) |
| `humidity` | 相対湿度 (%) |

## Raspberry Pi OSで常駐させる

同梱の [systemdユニット](bme280-mqtt.service) はSPIバス0のチップセレクト0を使います。時刻同期の確認にシステムバスを使うため、ログインできない専用のシステムユーザーで実行します。手動の送信プロセスは先に停止してください。

### 初回の配置

「準備」で作成した仮想環境を有効にし、リポジトリのルートで実行します。サービス用のプログラムとライブラリは管理者所有にし、ホームディレクトリから独立させます。

```sh
sudo useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin bme280-mqtt
sudo install -d -m 0755 /opt/bme280-mqtt
sudo install -m 0644 pub.py /opt/bme280-mqtt/pub.py
wheels=$(mktemp -d)
python -m pip wheel --wheel-dir "$wheels" -r requirements.txt
sudo sh -eu -c '
    umask 022
    python3 -m venv /opt/bme280-mqtt/venv
    /opt/bme280-mqtt/venv/bin/python -m pip --isolated install --no-index "$@"
' sh "$wheels"/*.whl
sudo -u bme280-mqtt /opt/bme280-mqtt/venv/bin/python -IB /opt/bme280-mqtt/pub.py --help
sudo install -d -m 0700 /etc/bme280-mqtt
```

秘密鍵は端末内で作り、証明書署名要求 (CSR) だけを発行先に渡します。`/etc/bme280-mqtt/` に秘密鍵を `device.key`、対応する端末証明書を `device.crt`、接続設定を `connection.env` として置きます。いずれもroot所有のモード600にします。systemdが起動時に証明書と鍵をサービス専用の領域へ渡します。サーバー証明書の検証にはOSのCA証明書を使います。

`connection.env` の例です。Basic Ingestのトピックは先頭の `$` を含めて記入します。

```ini
MQTT_ENDPOINT='broker.example.invalid'
MQTT_CLIENT_ID='sample-sensor'
MQTT_TOPIC='$aws/rules/sample_rule/environment'
```

### 起動と確認

```sh
sudo install -m 0644 bme280-mqtt.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now bme280-mqtt.service
systemctl is-enabled bme280-mqtt.service
systemctl is-active bme280-mqtt.service
timedatectl show --property=NTPSynchronized --value
```

時刻同期が `yes` になった後、次の分から保存先で測定時刻が毎分進むことを確認します。測定値はログに出しません。送信に失敗するときは `sudo journalctl -u bme280-mqtt.service -n 30` で時刻同期、読み取り、通信の警告を確認します。

異常終了時は15秒後に再起動します。設定や証明書の更新後は `sudo systemctl restart bme280-mqtt.service`、自動起動を解除して停止するときは `sudo systemctl disable --now bme280-mqtt.service` を実行します。

## 欠測と再送

- `timedatectl` で時刻同期を確認し、起動後は次の分から測定します。時刻が戻った場合は処理済みの分を飛ばし、遅れて起動しても過去の値を作りません。
- 読み取りに失敗した分は欠測とし、次の分に再びセンサーを初期化します。
- 送信待ちはメモリ上の最新1件だけです。確認応答を期限付きで待ち、通信エラー時は同じ分の間だけ2秒後、さらに5秒後の最大2回再試行します。再起動後の再送は行いません。
- QoS 1では重複が起こり得ます。受信側では端末と `timestamp` で重複を判定してください。[Basic Ingest](https://docs.aws.amazon.com/iot/latest/developerguide/iot-basic-ingest.html) の確認応答はルールエンジンへの到達を示します。保存先での書き込み結果は別途確認してください。

## テスト

WSL2などのLinux環境で時刻、SPIとMQTTの応答を模擬します。実機、証明書、AWSへの接続は不要です。

```sh
python -m unittest discover -s tests -v
```

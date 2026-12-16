# dcsctp-py

[![PyPI](https://img.shields.io/pypi/v/dcsctp)](https://pypi.org/project/dcsctp/)
[![image](https://img.shields.io/pypi/pyversions/dcsctp.svg)](https://pypi.python.org/pypi/dcsctp)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Actions status](https://github.com/shiguredo/dcsctp-py/workflows/test/badge.svg)](https://github.com/shiguredo/dcsctp-py/actions)
[![Discord](https://img.shields.io/badge/Discord-%235865F2.svg?logo=discord&logoColor=white)](https://discord.gg/shiguredo)

## About Shiguredo's open source software

We will not respond to PRs or issues that have not been discussed on Discord. Also, Discord is only available in Japanese.

Please read <https://github.com/shiguredo/oss/blob/master/README.en.md> before use.

## 時雨堂のオープンソースソフトウェアについて

利用前に <https://github.com/shiguredo/oss> をお読みください。

## dcsctp-py について

[dcsctp](https://github.com/webrtc/dcsctp) の Python バインディングです。dcsctp は [SCTP](https://datatracker.ietf.org/doc/html/rfc9260) を [WebRTC Data Channels](https://datatracker.ietf.org/doc/html/rfc8831) 向けに実装したライブラリです。

dcsctp-py は asyncio API と、SCTP パケットをバイト列で入出力する Sans I/O API、パケットやチャンクを低レイヤーで解析するテスト用 API を提供します。テスト用途に合わせて、`Socket` の全機能、ハンドオーバー状態の参照と変更、生パケットの送受信も Python から直接扱えます。

## 特徴

- [dcsctp](https://github.com/webrtc/dcsctp) の Python バインディング
  - [PyO3](https://github.com/PyO3/pyo3) を利用しています
  - [maturin](https://github.com/PyO3/maturin) を利用してビルドしています
- 二層 API 設計
  - Sans I/O API: 仮想時刻の進行とパケットの入出力を利用者が制御する低レベル API
  - asyncio API: UDP 上ですぐに使えるクライアント / サーバー実装
- テスト用途の低レベル API
  - 任意の SCTP パケットを注入できる `Socket.handle_input()` と `poll_event()`
  - メッセージごとの失敗理由を受け取れる `send_many()` (`BatchSendError` / `SendErrorKind`)
  - ハンドオーバー状態の参照、変更、復元を提供する `HandoverState` と `HandoverReadiness`
  - asyncio API から内部の `Socket` へ到達でき、生パケットの観測と送信が可能
  - SCTP パケット、チャンク、パラメータ、エラー原因を組み立てて解析できる `Packet` などのコーデック
- dcsctp の `Metrics` と `Options` の全項目を公開
- 部分信頼性 (RFC 3758)、ストリームリセット (RFC 6525)、メッセージインターリービング (RFC 8260)、zero checksum (RFC 9653) に対応
- Python [Free-Threading](https://docs.python.org/3/howto/free-threading-python.html) 対応
  - [PEP 703 – Making the Global Interpreter Lock Optional in CPython \| peps\.python\.org](https://peps.python.org/pep-0703/)
  - [Python Free\-Threading Guide](https://py-free-threading.github.io/)
  - `Socket` はスレッド間で共有できないため、作成したスレッドから利用する

## インストール

```bash
uv add dcsctp
```

## 使い方

### asyncio

`dcsctp.Client` と `dcsctp.Server` を使うと、UDP 上で SCTP アソシエーションを確立できます。

#### クライアント

```python
import asyncio

import dcsctp


async def main() -> None:
    async with dcsctp.Client("127.0.0.1", 5000) as client:
        await client.send(stream_id=1, ppid=53, payload=b"hello")
        message = await client.recv(timeout=5.0)
        print(f"受信: {message.payload}")


asyncio.run(main())
```

#### サーバー

```python
import asyncio

import dcsctp


async def main() -> None:
    server = dcsctp.Server("127.0.0.1", 5000)
    connections: asyncio.Queue[dcsctp.Connection] = asyncio.Queue()
    server.on_connection(connections.put_nowait)

    async with server:
        connection = await connections.get()
        message = await connection.recv(timeout=5.0)
        print(f"受信: {message.payload}")
        await connection.send(stream_id=1, ppid=53, payload=b"world")


asyncio.run(main())
```

### Sans I/O

`dcsctp.Socket` は I/O を持たない低レベル API です。パケットの送受信と仮想時刻の進行は利用者が行います。`dcsctp.Packet` でパケットやチャンクを解析・組み立てできます。

```python
import dcsctp

client = dcsctp.Socket("client")
server = dcsctp.Socket("server")

# ハンドシェイク
client.connect()
for _ in range(10):
    for sock, peer in ((client, server), (server, client)):
        while (event := sock.poll_event()) is not None:
            if event.kind == "send_packet" and event.data is not None:
                peer.handle_input(event.data)

# メッセージ送信
client.send(dcsctp.Message(stream_id=1, ppid=53, payload=b"hello"))
```

## 低レベル API

テスト用途に合わせて、dcsctp の低レベル API と内部状態を Python から直接扱えるようにしています。

### Sans I/O ソケット

`dcsctp.Socket` は dcsctp の `DcSctpSocket` が提供する操作をすべて公開します。仮想時刻の進行 (`advance_time` / `poll_timeout`)、任意の SCTP パケットの入力 (`handle_input`)、送信パケットの取得 (`poll_event`)、メトリクス (`get_metrics`)、オプション (`options`) を利用できます。

`send_many` は複数メッセージをまとめて送信します。失敗したメッセージがある場合は、添字、`SendErrorKind`、エラーメッセージを持つ `BatchSendError` の一覧を返します。失敗があっても成功したメッセージは送信キューへ積まれます。

### ハンドオーバー状態

`get_handover_state_and_close()` が返す `HandoverState` は、dcsctp の内部状態を入れ子の型で公開します。`capabilities`、`tx`、`rx` を通じて、交渉済みケイパビリティ、送信ストリーム、送信待ちメッセージ (`tx.queued_messages`)、再送待ちチャンク (`tx.outstanding_data`)、受信ストリームの状態を参照できます。

入れ子のオブジェクトはそのまま変更でき、変更した `HandoverState` を `restore_from_state()` へ渡せます。たとえば `state.tx.cwnd` を書き換えると、復元後のソケットの輻輳ウィンドウを変更できます。

`get_handover_readiness()` が返す `HandoverReadiness` は、`READY` や `RETRANSMISSION_QUEUE_OUTSTANDING_DATA` などの定数と `contains()` を提供します。

### asyncio API からの低レベル操作

asyncio API からも内部の Sans I/O ソケットへ到達できます。

- `Client.connection` で接続に使っている `Connection` を取得する
- `Connection.socket` で内部の `dcsctp.Socket` を取得する
- `Server.connections` でサーバーが保持している `Connection` の一覧を取得する
- `Connection.drive()` で、低レベル操作で生成されたイベントやタイマーを処理する

```python
connection = client.connection
assert connection is not None
connection.socket.send(dcsctp.Message(stream_id=1, ppid=53, payload=b"hello"))
connection.drive()
```

送受信する SCTP パケットの生バイト列は `Connection.on_packet_sent()` と `Connection.on_packet_received()` で観測できます。`Connection.send_raw_packet()` は SCTP ソケットの状態を変えずに任意のバイト列をピアへ送ります。`Client` にもパケットコールバックと `send_raw_packet()` があります。`Server.on_packet_received()` と `Server.on_packet_sent()` は送信元 / 送信先のアドレスも受け取ります。

### パケットコーデック

`dcsctp.Packet`、`Chunk`、`Parameter`、`ErrorCause` を使うと、SCTP パケットをバイトレベルで組み立てて解析できます。`Socket.handle_input()` へ注入すれば、dcsctp のパーサーや状態機械へ任意のパケットを入力できます。

## Python

- 3.15
- 3.15t
- 3.14
- 3.14t

## プラットフォーム

- Ubuntu 26.04 LTS x86_64
- Ubuntu 26.04 LTS arm64

## リリースビルド

```bash
uv build
```

## 開発ビルド

```bash
uv sync
uv run maturin develop
```

git フック (ruff / ty / cargo fmt / cargo clippy / pytest) を導入する場合は、`prek install --prepare-hooks` を実行します。

## テスト

```bash
uv run pytest
```

## 第三者ライセンス

本プロジェクトは [dcsctp](https://github.com/webrtc/dcsctp) を静的リンクしています。ライセンス全文は [THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md) を参照してください。

## ライセンス

Apache License 2.0

```text
Copyright 2026 Shiguredo Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

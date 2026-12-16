# dcsctp-py

[dcsctp](https://github.com/webrtc/dcsctp) の Python バインディングです。

dcsctp は WebRTC Data Channel 向けの SCTP 実装です。dcsctp-py は asyncio API と、SCTP パケットをバイト列で入出力する Sans I/O API、パケットやチャンクを低レイヤーで解析するテスト用 API を提供します。

## インストール

```bash
uv add dcsctp
```

## 使い方

### asyncio

```python
import asyncio

import dcsctp


async def main() -> None:
    server = dcsctp.Server("127.0.0.1", 0)

    connections: asyncio.Queue[dcsctp.Connection] = asyncio.Queue()
    server.on_connection(connections.put_nowait)

    async with server:
        async with dcsctp.Client("127.0.0.1", server.port) as client:
            await client.send(stream_id=1, ppid=53, payload=b"hello")

            connection = await connections.get()
            message = await connection.recv()
            print(f"受信: {message.payload}")

            await connection.send(stream_id=1, ppid=53, payload=b"world")
            reply = await client.recv()
            print(f"受信: {reply.payload}")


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

## 開発

```bash
uv sync
uv run maturin develop
uv run pytest

# git フック (ruff / ty / cargo fmt / cargo clippy / pytest) を導入する
prek install --prepare-hooks
```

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

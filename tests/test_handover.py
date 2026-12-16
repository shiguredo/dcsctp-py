"""ハンドオーバー状態と準備状態の低レベル API を確認するテスト。"""

import dcsctp


def test_handover_readiness_flags() -> None:
    """HandoverReadiness をビットマスクから組み立て、含まれる理由を判定できること。"""
    # 2 つの理由をビット OR で合成する
    readiness = dcsctp.HandoverReadiness(
        dcsctp.HandoverReadiness.SEND_QUEUE_NOT_EMPTY.bits
        | dcsctp.HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA.bits
    )

    # READY ではないため is_ready() は偽になる
    assert not readiness.is_ready()
    assert readiness.contains(dcsctp.HandoverReadiness.SEND_QUEUE_NOT_EMPTY)
    assert readiness.contains(dcsctp.HandoverReadiness.RETRANSMISSION_QUEUE_OUTSTANDING_DATA)
    # 含まれない理由は偽になる
    assert not readiness.contains(dcsctp.HandoverReadiness.READY)
    assert not readiness.contains(dcsctp.HandoverReadiness.WRONG_CONNECTION_STATE)
    # reasons() は dcsctp の表示順で理由名を返す
    assert readiness.reasons() == [
        "send_queue_not_empty",
        "retransmission_queue_outstanding_data",
    ]
    # READY はどの理由も含まない
    assert dcsctp.HandoverReadiness.READY.is_ready()


def test_handover_state_components() -> None:
    """HandoverState と各入れ子クラスを構築し、値を読み書きできること。"""
    capabilities = dcsctp.HandoverCapabilities(
        partial_reliability=True,
        message_interleaving=True,
        reconfig=True,
        zero_checksum=True,
        negotiated_maximum_incoming_streams=7,
        negotiated_maximum_outgoing_streams=9,
    )
    stream = dcsctp.HandoverOutgoingStream(
        id=1,
        next_ssn=2,
        next_unordered_mid=3,
        next_ordered_mid=4,
        priority=5,
    )
    queued_message = dcsctp.HandoverStreamMessage(
        stream_id=1,
        ppid=53,
        payload=b"queued",
        expires_in_ms=100,
        max_retransmissions=2,
        unordered=True,
        lifecycle_id=10,
        message_id=11,
        remaining_offset=6,
        mid=12,
        ssn=13,
        fsn=14,
    )
    outstanding = dcsctp.HandoverOutstandingData(
        mid=20,
        stream_id=1,
        ssn=21,
        fsn=22,
        ppid=53,
        payload=b"outstanding",
        expires_in_ms=None,
        max_retransmissions=3,
        is_beginning=True,
        is_end=False,
        is_unordered=False,
        lifecycle_id=30,
        time_since_sent_ms=40,
        retransmission_count=1,
        acked=False,
        is_abandoned=False,
        is_nacked=True,
        is_to_be_retransmitted=True,
        message_id=31,
    )
    transmission = dcsctp.HandoverTransmission(
        next_tsn=100,
        next_outgoing_message_id=101,
        next_reset_req_sn=102,
        cwnd=103,
        rwnd=104,
        ssthresh=105,
        partial_bytes_acked=106,
        streams=[stream],
        queued_messages=[queued_message],
        outstanding_data=[outstanding],
        last_cumulative_tsn_ack=107,
    )
    receive = dcsctp.HandoverReceive(
        seen_packet=True,
        last_cumulative_acked_tsn=200,
        last_assembled_tsn=201,
        last_completed_deferred_reset_req_sn=202,
        last_completed_reset_req_sn=203,
        ordered_streams=[dcsctp.HandoverOrderedStream(id=1, next_ssn=8)],
        unordered_streams=[dcsctp.HandoverUnorderedStream(id=2)],
    )
    state = dcsctp.HandoverState(
        socket_state=dcsctp.HandoverSocketState.Connected,
        my_verification_tag=1,
        peer_verification_tag=2,
        my_initial_tsn=3,
        peer_initial_tsn=4,
        tie_tag=5,
        capabilities=capabilities,
        tx=transmission,
        rx=receive,
    )

    # トップレベルの値と入れ子オブジェクトが保持される
    assert state.is_connected
    assert state.socket_state == dcsctp.HandoverSocketState.Connected
    assert state.my_verification_tag == 1
    assert state.peer_verification_tag == 2
    assert state.my_initial_tsn == 3
    assert state.peer_initial_tsn == 4
    assert state.tie_tag == 5
    assert state.capabilities is capabilities
    assert state.tx is transmission
    assert state.rx is receive

    # tx の各フィールドを参照できる
    assert state.tx.next_tsn == 100
    assert state.tx.next_outgoing_message_id == 101
    assert state.tx.next_reset_req_sn == 102
    assert state.tx.cwnd == 103
    assert state.tx.rwnd == 104
    assert state.tx.ssthresh == 105
    assert state.tx.partial_bytes_acked == 106
    assert state.tx.last_cumulative_tsn_ack == 107
    assert [item.id for item in state.tx.streams] == [1]
    assert state.tx.streams[0].next_ssn == 2
    assert state.tx.streams[0].next_unordered_mid == 3
    assert state.tx.streams[0].next_ordered_mid == 4
    assert state.tx.streams[0].priority == 5
    assert [item.payload for item in state.tx.queued_messages] == [b"queued"]
    assert state.tx.queued_messages[0].expires_in_ms == 100
    assert state.tx.queued_messages[0].max_retransmissions == 2
    assert state.tx.queued_messages[0].unordered is True
    assert state.tx.queued_messages[0].remaining_offset == 6
    assert state.tx.queued_messages[0].mid == 12
    assert state.tx.queued_messages[0].ssn == 13
    assert state.tx.queued_messages[0].fsn == 14
    assert state.tx.outstanding_data[0].payload == b"outstanding"
    assert state.tx.outstanding_data[0].is_nacked is True
    assert state.tx.outstanding_data[0].is_to_be_retransmitted is True
    assert state.tx.outstanding_data[0].message_id == 31

    # rx の各フィールドを参照できる
    assert state.rx.seen_packet is True
    assert state.rx.last_cumulative_acked_tsn == 200
    assert state.rx.last_assembled_tsn == 201
    assert state.rx.last_completed_deferred_reset_req_sn == 202
    assert state.rx.last_completed_reset_req_sn == 203
    assert [(ordered.id, ordered.next_ssn) for ordered in state.rx.ordered_streams] == [(1, 8)]
    assert [unordered.id for unordered in state.rx.unordered_streams] == [2]

    # 入れ子オブジェクトを変更すると HandoverState の参照にも反映される
    state.tx.cwnd = 999
    state.capabilities.zero_checksum = False
    assert state.cwnd == 999
    assert state.uses_zero_checksum is False
    # 入れ子の一覧も置き換えられる
    state.tx.streams = [dcsctp.HandoverOutgoingStream(id=2)]
    assert [stream.id for stream in state.tx.streams] == [2]

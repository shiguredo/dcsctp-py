//! ハンドオーバー状態と準備状態の Python バインディング。
//!
//! dcsctp のハンドオーバー用スナップショットを入れ子の型まで読み書き可能な形で公開し、
//! テストから送信キューや再送キュー、受信状態を直接確認・変更できるようにする。

use dcsctp::api::handover::{
    HandoverCapabilities, HandoverOrderedStream, HandoverOutgoingStream, HandoverOutstandingData,
    HandoverReadiness, HandoverReceive, HandoverSocketState, HandoverStreamMessage,
    HandoverTransmission, HandoverUnorderedStream, SocketHandoverState,
};
use pyo3::prelude::*;

/// ハンドオーバー状態のソケット状態を表す。
#[pyclass(name = "HandoverSocketState", eq, eq_int, from_py_object)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PyHandoverSocketState {
    Closed,
    Connected,
}

impl From<&HandoverSocketState> for PyHandoverSocketState {
    fn from(state: &HandoverSocketState) -> Self {
        match state {
            HandoverSocketState::Closed => PyHandoverSocketState::Closed,
            HandoverSocketState::Connected => PyHandoverSocketState::Connected,
        }
    }
}

impl From<PyHandoverSocketState> for HandoverSocketState {
    fn from(state: PyHandoverSocketState) -> Self {
        match state {
            PyHandoverSocketState::Closed => HandoverSocketState::Closed,
            PyHandoverSocketState::Connected => HandoverSocketState::Connected,
        }
    }
}

/// ハンドオーバー時点で交渉済みのケイパビリティ。
#[pyclass(name = "HandoverCapabilities")]
#[derive(Clone, Default)]
pub(crate) struct PyHandoverCapabilities {
    #[pyo3(get, set)]
    partial_reliability: bool,
    #[pyo3(get, set)]
    message_interleaving: bool,
    #[pyo3(get, set)]
    reconfig: bool,
    #[pyo3(get, set)]
    zero_checksum: bool,
    #[pyo3(get, set)]
    negotiated_maximum_incoming_streams: u16,
    #[pyo3(get, set)]
    negotiated_maximum_outgoing_streams: u16,
}

#[pymethods]
impl PyHandoverCapabilities {
    #[new]
    #[pyo3(signature = (*, partial_reliability=false, message_interleaving=false, reconfig=false, zero_checksum=false, negotiated_maximum_incoming_streams=0, negotiated_maximum_outgoing_streams=0))]
    fn new(
        partial_reliability: bool,
        message_interleaving: bool,
        reconfig: bool,
        zero_checksum: bool,
        negotiated_maximum_incoming_streams: u16,
        negotiated_maximum_outgoing_streams: u16,
    ) -> Self {
        Self {
            partial_reliability,
            message_interleaving,
            reconfig,
            zero_checksum,
            negotiated_maximum_incoming_streams,
            negotiated_maximum_outgoing_streams,
        }
    }
}

impl From<&HandoverCapabilities> for PyHandoverCapabilities {
    fn from(value: &HandoverCapabilities) -> Self {
        Self {
            partial_reliability: value.partial_reliability,
            message_interleaving: value.message_interleaving,
            reconfig: value.reconfig,
            zero_checksum: value.zero_checksum,
            negotiated_maximum_incoming_streams: value.negotiated_maximum_incoming_streams,
            negotiated_maximum_outgoing_streams: value.negotiated_maximum_outgoing_streams,
        }
    }
}

impl From<&PyHandoverCapabilities> for HandoverCapabilities {
    fn from(value: &PyHandoverCapabilities) -> Self {
        Self {
            partial_reliability: value.partial_reliability,
            message_interleaving: value.message_interleaving,
            reconfig: value.reconfig,
            zero_checksum: value.zero_checksum,
            negotiated_maximum_incoming_streams: value.negotiated_maximum_incoming_streams,
            negotiated_maximum_outgoing_streams: value.negotiated_maximum_outgoing_streams,
        }
    }
}

/// ハンドオーバー状態に含まれる送信ストリームの状態。
#[pyclass(name = "HandoverOutgoingStream")]
#[derive(Clone, Default)]
pub(crate) struct PyHandoverOutgoingStream {
    #[pyo3(get, set)]
    id: u16,
    #[pyo3(get, set)]
    next_ssn: u16,
    #[pyo3(get, set)]
    next_unordered_mid: u32,
    #[pyo3(get, set)]
    next_ordered_mid: u32,
    #[pyo3(get, set)]
    priority: u16,
}

#[pymethods]
impl PyHandoverOutgoingStream {
    #[new]
    #[pyo3(signature = (*, id=0, next_ssn=0, next_unordered_mid=0, next_ordered_mid=0, priority=0))]
    fn new(
        id: u16,
        next_ssn: u16,
        next_unordered_mid: u32,
        next_ordered_mid: u32,
        priority: u16,
    ) -> Self {
        Self {
            id,
            next_ssn,
            next_unordered_mid,
            next_ordered_mid,
            priority,
        }
    }
}

impl From<&HandoverOutgoingStream> for PyHandoverOutgoingStream {
    fn from(value: &HandoverOutgoingStream) -> Self {
        Self {
            id: value.id,
            next_ssn: value.next_ssn,
            next_unordered_mid: value.next_unordered_mid,
            next_ordered_mid: value.next_ordered_mid,
            priority: value.priority,
        }
    }
}

impl From<&PyHandoverOutgoingStream> for HandoverOutgoingStream {
    fn from(value: &PyHandoverOutgoingStream) -> Self {
        Self {
            id: value.id,
            next_ssn: value.next_ssn,
            next_unordered_mid: value.next_unordered_mid,
            next_ordered_mid: value.next_ordered_mid,
            priority: value.priority,
        }
    }
}

/// ハンドオーバー状態に含まれる送信待ちメッセージ。
#[pyclass(name = "HandoverStreamMessage")]
#[derive(Clone, Default)]
pub(crate) struct PyHandoverStreamMessage {
    #[pyo3(get, set)]
    stream_id: u16,
    #[pyo3(get, set)]
    ppid: u32,
    #[pyo3(get, set)]
    payload: Vec<u8>,
    #[pyo3(get, set)]
    expires_in_ms: Option<i32>,
    #[pyo3(get, set)]
    max_retransmissions: u16,
    #[pyo3(get, set)]
    unordered: bool,
    #[pyo3(get, set)]
    lifecycle_id: u64,
    #[pyo3(get, set)]
    message_id: u64,
    #[pyo3(get, set)]
    remaining_offset: usize,
    #[pyo3(get, set)]
    mid: Option<u32>,
    #[pyo3(get, set)]
    ssn: Option<u16>,
    #[pyo3(get, set)]
    fsn: u32,
}

#[expect(
    clippy::too_many_arguments,
    reason = "HandoverStreamMessage の全フィールドを一括で初期化するため"
)]
#[pymethods]
impl PyHandoverStreamMessage {
    #[new]
    #[pyo3(signature = (*, stream_id=0, ppid=0, payload=None, expires_in_ms=None, max_retransmissions=0, unordered=false, lifecycle_id=0, message_id=0, remaining_offset=0, mid=None, ssn=None, fsn=0))]
    fn new(
        stream_id: u16,
        ppid: u32,
        payload: Option<Vec<u8>>,
        expires_in_ms: Option<i32>,
        max_retransmissions: u16,
        unordered: bool,
        lifecycle_id: u64,
        message_id: u64,
        remaining_offset: usize,
        mid: Option<u32>,
        ssn: Option<u16>,
        fsn: u32,
    ) -> Self {
        Self {
            stream_id,
            ppid,
            payload: payload.unwrap_or_default(),
            expires_in_ms,
            max_retransmissions,
            unordered,
            lifecycle_id,
            message_id,
            remaining_offset,
            mid,
            ssn,
            fsn,
        }
    }
}

impl From<&HandoverStreamMessage> for PyHandoverStreamMessage {
    fn from(value: &HandoverStreamMessage) -> Self {
        Self {
            stream_id: value.stream_id,
            ppid: value.ppid,
            payload: value.payload.clone(),
            expires_in_ms: value.expires_in_ms,
            max_retransmissions: value.max_retransmissions,
            unordered: value.unordered,
            lifecycle_id: value.lifecycle_id,
            message_id: value.message_id,
            remaining_offset: value.remaining_offset,
            mid: value.mid,
            ssn: value.ssn,
            fsn: value.fsn,
        }
    }
}

impl From<&PyHandoverStreamMessage> for HandoverStreamMessage {
    fn from(value: &PyHandoverStreamMessage) -> Self {
        Self {
            stream_id: value.stream_id,
            ppid: value.ppid,
            payload: value.payload.clone(),
            expires_in_ms: value.expires_in_ms,
            max_retransmissions: value.max_retransmissions,
            unordered: value.unordered,
            lifecycle_id: value.lifecycle_id,
            message_id: value.message_id,
            remaining_offset: value.remaining_offset,
            mid: value.mid,
            ssn: value.ssn,
            fsn: value.fsn,
        }
    }
}

/// ハンドオーバー状態に含まれる未確認データのチャンク。
#[pyclass(name = "HandoverOutstandingData")]
#[derive(Clone, Default)]
pub(crate) struct PyHandoverOutstandingData {
    #[pyo3(get, set)]
    mid: u32,
    #[pyo3(get, set)]
    stream_id: u16,
    #[pyo3(get, set)]
    ssn: u16,
    #[pyo3(get, set)]
    fsn: u32,
    #[pyo3(get, set)]
    ppid: u32,
    #[pyo3(get, set)]
    payload: Vec<u8>,
    #[pyo3(get, set)]
    expires_in_ms: Option<i32>,
    #[pyo3(get, set)]
    max_retransmissions: u16,
    #[pyo3(get, set)]
    is_beginning: bool,
    #[pyo3(get, set)]
    is_end: bool,
    #[pyo3(get, set)]
    is_unordered: bool,
    #[pyo3(get, set)]
    lifecycle_id: u64,
    #[pyo3(get, set)]
    time_since_sent_ms: i32,
    #[pyo3(get, set)]
    retransmission_count: u16,
    #[pyo3(get, set)]
    acked: bool,
    #[pyo3(get, set)]
    is_abandoned: bool,
    #[pyo3(get, set)]
    is_nacked: bool,
    #[pyo3(get, set)]
    is_to_be_retransmitted: bool,
    #[pyo3(get, set)]
    message_id: u64,
}

#[expect(
    clippy::too_many_arguments,
    reason = "HandoverOutstandingData の全フィールドを一括で初期化するため"
)]
#[pymethods]
impl PyHandoverOutstandingData {
    #[new]
    #[pyo3(signature = (*, mid=0, stream_id=0, ssn=0, fsn=0, ppid=0, payload=None, expires_in_ms=None, max_retransmissions=0, is_beginning=false, is_end=false, is_unordered=false, lifecycle_id=0, time_since_sent_ms=0, retransmission_count=0, acked=false, is_abandoned=false, is_nacked=false, is_to_be_retransmitted=false, message_id=0))]
    fn new(
        mid: u32,
        stream_id: u16,
        ssn: u16,
        fsn: u32,
        ppid: u32,
        payload: Option<Vec<u8>>,
        expires_in_ms: Option<i32>,
        max_retransmissions: u16,
        is_beginning: bool,
        is_end: bool,
        is_unordered: bool,
        lifecycle_id: u64,
        time_since_sent_ms: i32,
        retransmission_count: u16,
        acked: bool,
        is_abandoned: bool,
        is_nacked: bool,
        is_to_be_retransmitted: bool,
        message_id: u64,
    ) -> Self {
        Self {
            mid,
            stream_id,
            ssn,
            fsn,
            ppid,
            payload: payload.unwrap_or_default(),
            expires_in_ms,
            max_retransmissions,
            is_beginning,
            is_end,
            is_unordered,
            lifecycle_id,
            time_since_sent_ms,
            retransmission_count,
            acked,
            is_abandoned,
            is_nacked,
            is_to_be_retransmitted,
            message_id,
        }
    }
}

impl From<&HandoverOutstandingData> for PyHandoverOutstandingData {
    fn from(value: &HandoverOutstandingData) -> Self {
        Self {
            mid: value.mid,
            stream_id: value.stream_id,
            ssn: value.ssn,
            fsn: value.fsn,
            ppid: value.ppid,
            payload: value.payload.clone(),
            expires_in_ms: value.expires_in_ms,
            max_retransmissions: value.max_retransmissions,
            is_beginning: value.is_beginning,
            is_end: value.is_end,
            is_unordered: value.is_unordered,
            lifecycle_id: value.lifecycle_id,
            time_since_sent_ms: value.time_since_sent_ms,
            retransmission_count: value.retransmission_count,
            acked: value.acked,
            is_abandoned: value.is_abandoned,
            is_nacked: value.is_nacked,
            is_to_be_retransmitted: value.is_to_be_retransmitted,
            message_id: value.message_id,
        }
    }
}

impl From<&PyHandoverOutstandingData> for HandoverOutstandingData {
    fn from(value: &PyHandoverOutstandingData) -> Self {
        Self {
            mid: value.mid,
            stream_id: value.stream_id,
            ssn: value.ssn,
            fsn: value.fsn,
            ppid: value.ppid,
            payload: value.payload.clone(),
            expires_in_ms: value.expires_in_ms,
            max_retransmissions: value.max_retransmissions,
            is_beginning: value.is_beginning,
            is_end: value.is_end,
            is_unordered: value.is_unordered,
            lifecycle_id: value.lifecycle_id,
            time_since_sent_ms: value.time_since_sent_ms,
            retransmission_count: value.retransmission_count,
            acked: value.acked,
            is_abandoned: value.is_abandoned,
            is_nacked: value.is_nacked,
            is_to_be_retransmitted: value.is_to_be_retransmitted,
            message_id: value.message_id,
        }
    }
}

/// ハンドオーバー状態に含まれる送信側の状態。
#[pyclass(name = "HandoverTransmission")]
pub(crate) struct PyHandoverTransmission {
    #[pyo3(get, set)]
    next_tsn: u32,
    #[pyo3(get, set)]
    next_outgoing_message_id: u64,
    #[pyo3(get, set)]
    next_reset_req_sn: u32,
    #[pyo3(get, set)]
    cwnd: u32,
    #[pyo3(get, set)]
    rwnd: u32,
    #[pyo3(get, set)]
    ssthresh: u32,
    #[pyo3(get, set)]
    partial_bytes_acked: u32,
    #[pyo3(get, set)]
    streams: Vec<Py<PyHandoverOutgoingStream>>,
    #[pyo3(get, set)]
    queued_messages: Vec<Py<PyHandoverStreamMessage>>,
    #[pyo3(get, set)]
    outstanding_data: Vec<Py<PyHandoverOutstandingData>>,
    #[pyo3(get, set)]
    last_cumulative_tsn_ack: u32,
}

#[expect(
    clippy::too_many_arguments,
    reason = "HandoverTransmission の全フィールドを一括で初期化するため"
)]
#[pymethods]
impl PyHandoverTransmission {
    #[new]
    #[pyo3(signature = (*, next_tsn=0, next_outgoing_message_id=0, next_reset_req_sn=0, cwnd=0, rwnd=0, ssthresh=0, partial_bytes_acked=0, streams=None, queued_messages=None, outstanding_data=None, last_cumulative_tsn_ack=0))]
    fn new(
        next_tsn: u32,
        next_outgoing_message_id: u64,
        next_reset_req_sn: u32,
        cwnd: u32,
        rwnd: u32,
        ssthresh: u32,
        partial_bytes_acked: u32,
        streams: Option<Vec<Py<PyHandoverOutgoingStream>>>,
        queued_messages: Option<Vec<Py<PyHandoverStreamMessage>>>,
        outstanding_data: Option<Vec<Py<PyHandoverOutstandingData>>>,
        last_cumulative_tsn_ack: u32,
    ) -> Self {
        Self {
            next_tsn,
            next_outgoing_message_id,
            next_reset_req_sn,
            cwnd,
            rwnd,
            ssthresh,
            partial_bytes_acked,
            streams: streams.unwrap_or_default(),
            queued_messages: queued_messages.unwrap_or_default(),
            outstanding_data: outstanding_data.unwrap_or_default(),
            last_cumulative_tsn_ack,
        }
    }
}

impl PyHandoverTransmission {
    fn from_rust(py: Python<'_>, value: &HandoverTransmission) -> PyResult<Self> {
        let streams = value
            .streams
            .iter()
            .map(|stream| Py::new(py, PyHandoverOutgoingStream::from(stream)))
            .collect::<PyResult<Vec<_>>>()?;
        let queued_messages = value
            .queued_messages
            .iter()
            .map(|message| Py::new(py, PyHandoverStreamMessage::from(message)))
            .collect::<PyResult<Vec<_>>>()?;
        let outstanding_data = value
            .outstanding_data
            .iter()
            .map(|data| Py::new(py, PyHandoverOutstandingData::from(data)))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(Self {
            next_tsn: value.next_tsn,
            next_outgoing_message_id: value.next_outgoing_message_id,
            next_reset_req_sn: value.next_reset_req_sn,
            cwnd: value.cwnd,
            rwnd: value.rwnd,
            ssthresh: value.ssthresh,
            partial_bytes_acked: value.partial_bytes_acked,
            streams,
            queued_messages,
            outstanding_data,
            last_cumulative_tsn_ack: value.last_cumulative_tsn_ack,
        })
    }

    fn to_rust(&self, py: Python<'_>) -> PyResult<HandoverTransmission> {
        let streams = self
            .streams
            .iter()
            .map(|stream| Ok(HandoverOutgoingStream::from(&*stream.borrow(py))))
            .collect::<PyResult<Vec<_>>>()?;
        let queued_messages = self
            .queued_messages
            .iter()
            .map(|message| Ok(HandoverStreamMessage::from(&*message.borrow(py))))
            .collect::<PyResult<Vec<_>>>()?;
        let outstanding_data = self
            .outstanding_data
            .iter()
            .map(|data| Ok(HandoverOutstandingData::from(&*data.borrow(py))))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(HandoverTransmission {
            next_tsn: self.next_tsn,
            next_outgoing_message_id: self.next_outgoing_message_id,
            next_reset_req_sn: self.next_reset_req_sn,
            cwnd: self.cwnd,
            rwnd: self.rwnd,
            ssthresh: self.ssthresh,
            partial_bytes_acked: self.partial_bytes_acked,
            streams,
            queued_messages,
            outstanding_data,
            last_cumulative_tsn_ack: self.last_cumulative_tsn_ack,
        })
    }
}

/// ハンドオーバー状態に含まれる受信済みの順序付きストリーム。
#[pyclass(name = "HandoverOrderedStream")]
#[derive(Clone, Default)]
pub(crate) struct PyHandoverOrderedStream {
    #[pyo3(get, set)]
    id: u16,
    #[pyo3(get, set)]
    next_ssn: u32,
}

#[pymethods]
impl PyHandoverOrderedStream {
    #[new]
    #[pyo3(signature = (*, id=0, next_ssn=0))]
    fn new(id: u16, next_ssn: u32) -> Self {
        Self { id, next_ssn }
    }
}

impl From<&HandoverOrderedStream> for PyHandoverOrderedStream {
    fn from(value: &HandoverOrderedStream) -> Self {
        Self {
            id: value.id,
            next_ssn: value.next_ssn,
        }
    }
}

impl From<&PyHandoverOrderedStream> for HandoverOrderedStream {
    fn from(value: &PyHandoverOrderedStream) -> Self {
        Self {
            id: value.id,
            next_ssn: value.next_ssn,
        }
    }
}

/// ハンドオーバー状態に含まれる受信済みの非順序ストリーム。
#[pyclass(name = "HandoverUnorderedStream")]
#[derive(Clone, Default)]
pub(crate) struct PyHandoverUnorderedStream {
    #[pyo3(get, set)]
    id: u16,
}

#[pymethods]
impl PyHandoverUnorderedStream {
    #[new]
    #[pyo3(signature = (*, id=0))]
    fn new(id: u16) -> Self {
        Self { id }
    }
}

impl From<&HandoverUnorderedStream> for PyHandoverUnorderedStream {
    fn from(value: &HandoverUnorderedStream) -> Self {
        Self { id: value.id }
    }
}

impl From<&PyHandoverUnorderedStream> for HandoverUnorderedStream {
    fn from(value: &PyHandoverUnorderedStream) -> Self {
        Self { id: value.id }
    }
}

/// ハンドオーバー状態に含まれる受信側の状態。
#[pyclass(name = "HandoverReceive")]
pub(crate) struct PyHandoverReceive {
    #[pyo3(get, set)]
    seen_packet: bool,
    #[pyo3(get, set)]
    last_cumulative_acked_tsn: u32,
    #[pyo3(get, set)]
    last_assembled_tsn: u32,
    #[pyo3(get, set)]
    last_completed_deferred_reset_req_sn: u32,
    #[pyo3(get, set)]
    last_completed_reset_req_sn: u32,
    #[pyo3(get, set)]
    ordered_streams: Vec<Py<PyHandoverOrderedStream>>,
    #[pyo3(get, set)]
    unordered_streams: Vec<Py<PyHandoverUnorderedStream>>,
}

#[pymethods]
impl PyHandoverReceive {
    #[new]
    #[pyo3(signature = (*, seen_packet=false, last_cumulative_acked_tsn=0, last_assembled_tsn=0, last_completed_deferred_reset_req_sn=0, last_completed_reset_req_sn=0, ordered_streams=None, unordered_streams=None))]
    fn new(
        seen_packet: bool,
        last_cumulative_acked_tsn: u32,
        last_assembled_tsn: u32,
        last_completed_deferred_reset_req_sn: u32,
        last_completed_reset_req_sn: u32,
        ordered_streams: Option<Vec<Py<PyHandoverOrderedStream>>>,
        unordered_streams: Option<Vec<Py<PyHandoverUnorderedStream>>>,
    ) -> Self {
        Self {
            seen_packet,
            last_cumulative_acked_tsn,
            last_assembled_tsn,
            last_completed_deferred_reset_req_sn,
            last_completed_reset_req_sn,
            ordered_streams: ordered_streams.unwrap_or_default(),
            unordered_streams: unordered_streams.unwrap_or_default(),
        }
    }
}

impl PyHandoverReceive {
    fn from_rust(py: Python<'_>, value: &HandoverReceive) -> PyResult<Self> {
        let ordered_streams = value
            .ordered_streams
            .iter()
            .map(|stream| Py::new(py, PyHandoverOrderedStream::from(stream)))
            .collect::<PyResult<Vec<_>>>()?;
        let unordered_streams = value
            .unordered_streams
            .iter()
            .map(|stream| Py::new(py, PyHandoverUnorderedStream::from(stream)))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(Self {
            seen_packet: value.seen_packet,
            last_cumulative_acked_tsn: value.last_cumulative_acked_tsn,
            last_assembled_tsn: value.last_assembled_tsn,
            last_completed_deferred_reset_req_sn: value.last_completed_deferred_reset_req_sn,
            last_completed_reset_req_sn: value.last_completed_reset_req_sn,
            ordered_streams,
            unordered_streams,
        })
    }

    fn to_rust(&self, py: Python<'_>) -> PyResult<HandoverReceive> {
        let ordered_streams = self
            .ordered_streams
            .iter()
            .map(|stream| Ok(HandoverOrderedStream::from(&*stream.borrow(py))))
            .collect::<PyResult<Vec<_>>>()?;
        let unordered_streams = self
            .unordered_streams
            .iter()
            .map(|stream| Ok(HandoverUnorderedStream::from(&*stream.borrow(py))))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(HandoverReceive {
            seen_packet: self.seen_packet,
            last_cumulative_acked_tsn: self.last_cumulative_acked_tsn,
            last_assembled_tsn: self.last_assembled_tsn,
            last_completed_deferred_reset_req_sn: self.last_completed_deferred_reset_req_sn,
            last_completed_reset_req_sn: self.last_completed_reset_req_sn,
            ordered_streams,
            unordered_streams,
        })
    }
}

/// ハンドオーバー用のソケット状態スナップショット。
///
/// 入れ子のオブジェクトは参照を共有するため、入れ子の属性を変更すると
/// `HandoverState` 全体へ反映される。
#[pyclass(name = "HandoverState")]
pub(crate) struct PyHandoverState {
    #[pyo3(get, set)]
    socket_state: PyHandoverSocketState,
    #[pyo3(get, set)]
    my_verification_tag: u32,
    #[pyo3(get, set)]
    peer_verification_tag: u32,
    #[pyo3(get, set)]
    my_initial_tsn: u32,
    #[pyo3(get, set)]
    peer_initial_tsn: u32,
    #[pyo3(get, set)]
    tie_tag: u64,
    #[pyo3(get, set)]
    capabilities: Py<PyHandoverCapabilities>,
    #[pyo3(get, set)]
    tx: Py<PyHandoverTransmission>,
    #[pyo3(get, set)]
    rx: Py<PyHandoverReceive>,
}

#[expect(
    clippy::too_many_arguments,
    reason = "HandoverState の全フィールドを一括で初期化するため"
)]
#[pymethods]
impl PyHandoverState {
    #[new]
    #[pyo3(signature = (*, socket_state=None, my_verification_tag=0, peer_verification_tag=0, my_initial_tsn=0, peer_initial_tsn=0, tie_tag=0, capabilities=None, tx=None, rx=None))]
    fn new(
        py: Python<'_>,
        socket_state: Option<PyHandoverSocketState>,
        my_verification_tag: u32,
        peer_verification_tag: u32,
        my_initial_tsn: u32,
        peer_initial_tsn: u32,
        tie_tag: u64,
        capabilities: Option<Py<PyHandoverCapabilities>>,
        tx: Option<Py<PyHandoverTransmission>>,
        rx: Option<Py<PyHandoverReceive>>,
    ) -> PyResult<Self> {
        let capabilities = match capabilities {
            Some(value) => value,
            None => Py::new(py, PyHandoverCapabilities::default())?,
        };
        let tx = match tx {
            Some(value) => value,
            None => Py::new(
                py,
                PyHandoverTransmission {
                    next_tsn: 0,
                    next_outgoing_message_id: 0,
                    next_reset_req_sn: 0,
                    cwnd: 0,
                    rwnd: 0,
                    ssthresh: 0,
                    partial_bytes_acked: 0,
                    streams: Vec::new(),
                    queued_messages: Vec::new(),
                    outstanding_data: Vec::new(),
                    last_cumulative_tsn_ack: 0,
                },
            )?,
        };
        let rx = match rx {
            Some(value) => value,
            None => Py::new(
                py,
                PyHandoverReceive {
                    seen_packet: false,
                    last_cumulative_acked_tsn: 0,
                    last_assembled_tsn: 0,
                    last_completed_deferred_reset_req_sn: 0,
                    last_completed_reset_req_sn: 0,
                    ordered_streams: Vec::new(),
                    unordered_streams: Vec::new(),
                },
            )?,
        };
        Ok(Self {
            socket_state: socket_state.unwrap_or(PyHandoverSocketState::Closed),
            my_verification_tag,
            peer_verification_tag,
            my_initial_tsn,
            peer_initial_tsn,
            tie_tag,
            capabilities,
            tx,
            rx,
        })
    }

    /// 接続済みの状態を復元するスナップショットかどうかを返す。
    #[getter]
    fn is_connected(&self) -> bool {
        self.socket_state == PyHandoverSocketState::Connected
    }

    #[getter]
    fn next_tsn(&self, py: Python<'_>) -> u32 {
        self.tx.borrow(py).next_tsn
    }

    #[getter]
    fn cwnd(&self, py: Python<'_>) -> u32 {
        self.tx.borrow(py).cwnd
    }

    #[getter]
    fn rwnd(&self, py: Python<'_>) -> u32 {
        self.tx.borrow(py).rwnd
    }

    #[getter]
    fn ssthresh(&self, py: Python<'_>) -> u32 {
        self.tx.borrow(py).ssthresh
    }

    #[getter]
    fn uses_partial_reliability(&self, py: Python<'_>) -> bool {
        self.capabilities.borrow(py).partial_reliability
    }

    #[getter]
    fn uses_message_interleaving(&self, py: Python<'_>) -> bool {
        self.capabilities.borrow(py).message_interleaving
    }

    #[getter]
    fn supports_reconfig(&self, py: Python<'_>) -> bool {
        self.capabilities.borrow(py).reconfig
    }

    #[getter]
    fn uses_zero_checksum(&self, py: Python<'_>) -> bool {
        self.capabilities.borrow(py).zero_checksum
    }

    #[getter]
    fn negotiated_maximum_incoming_streams(&self, py: Python<'_>) -> u16 {
        self.capabilities
            .borrow(py)
            .negotiated_maximum_incoming_streams
    }

    #[getter]
    fn negotiated_maximum_outgoing_streams(&self, py: Python<'_>) -> u16 {
        self.capabilities
            .borrow(py)
            .negotiated_maximum_outgoing_streams
    }

    fn __repr__(&self) -> String {
        format!(
            "HandoverState(is_connected={}, my_verification_tag=0x{:08x}, peer_verification_tag=0x{:08x})",
            self.is_connected(),
            self.my_verification_tag,
            self.peer_verification_tag,
        )
    }
}

impl PyHandoverState {
    pub(crate) fn from_rust(py: Python<'_>, state: &SocketHandoverState) -> PyResult<Self> {
        let capabilities = Py::new(py, PyHandoverCapabilities::from(&state.capabilities))?;
        let tx = Py::new(py, PyHandoverTransmission::from_rust(py, &state.tx)?)?;
        let rx = Py::new(py, PyHandoverReceive::from_rust(py, &state.rx)?)?;
        Ok(Self {
            socket_state: PyHandoverSocketState::from(&state.socket_state),
            my_verification_tag: state.my_verification_tag,
            peer_verification_tag: state.peer_verification_tag,
            my_initial_tsn: state.my_initial_tsn,
            peer_initial_tsn: state.peer_initial_tsn,
            tie_tag: state.tie_tag,
            capabilities,
            tx,
            rx,
        })
    }

    pub(crate) fn to_rust(&self, py: Python<'_>) -> PyResult<SocketHandoverState> {
        Ok(SocketHandoverState {
            socket_state: self.socket_state.into(),
            my_verification_tag: self.my_verification_tag,
            peer_verification_tag: self.peer_verification_tag,
            my_initial_tsn: self.my_initial_tsn,
            peer_initial_tsn: self.peer_initial_tsn,
            tie_tag: self.tie_tag,
            capabilities: HandoverCapabilities::from(&*self.capabilities.borrow(py)),
            tx: self.tx.borrow(py).to_rust(py)?,
            rx: self.rx.borrow(py).to_rust(py)?,
        })
    }
}

/// ハンドオーバーの可否と、その理由をビットマスクで保持する。
#[pyclass(name = "HandoverReadiness", eq)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct PyHandoverReadiness {
    #[pyo3(get)]
    bits: u32,
}

#[pymethods]
impl PyHandoverReadiness {
    #[new]
    #[pyo3(signature = (bits=0))]
    fn new(bits: u32) -> Self {
        Self { bits }
    }

    /// 即時にハンドオーバーできるかどうかを返す。
    fn is_ready(&self) -> bool {
        HandoverReadiness(self.bits).is_ready()
    }

    /// 指定した理由がビットマスクに含まれるかを返す。
    fn contains(&self, reason: &PyHandoverReadiness) -> bool {
        HandoverReadiness(self.bits).contains(HandoverReadiness(reason.bits))
    }

    /// ハンドオーバーできない理由を文字列の一覧で返す。
    fn reasons(&self) -> Vec<String> {
        HandoverReadiness(self.bits)
            .to_string()
            .split(',')
            .filter(|reason| !reason.is_empty())
            .map(String::from)
            .collect()
    }

    /// どの理由でもない状態を表す。
    #[classattr]
    const READY: Self = Self {
        bits: HandoverReadiness::READY.0,
    };

    /// ソケットがハンドオーバーを受け付けられる状態でないことを表す。
    #[classattr]
    const WRONG_CONNECTION_STATE: Self = Self {
        bits: HandoverReadiness::WRONG_CONNECTION_STATE.0,
    };

    /// 送信キューにデータが残っていることを表す。
    #[classattr]
    const SEND_QUEUE_NOT_EMPTY: Self = Self {
        bits: HandoverReadiness::SEND_QUEUE_NOT_EMPTY.0,
    };

    /// 送信待ちのストリームリセット要求があることを表す。
    #[classattr]
    const PENDING_STREAM_RESET_REQUEST: Self = Self {
        bits: HandoverReadiness::PENDING_STREAM_RESET_REQUEST.0,
    };

    /// データトラッカーに未確定の TSN ブロックが残っていることを表す。
    #[classattr]
    const DATA_TRACKER_TSN_BLOCKS_PENDING: Self = Self {
        bits: HandoverReadiness::DATA_TRACKER_TSN_BLOCKS_PENDING.0,
    };

    /// ストリームリセットの完了待ちがあることを表す。
    #[classattr]
    const PENDING_STREAM_RESET: Self = Self {
        bits: HandoverReadiness::PENDING_STREAM_RESET.0,
    };

    /// ストリームリセットが遅延していることを表す。
    #[classattr]
    const STREAM_RESET_DEFERRED: Self = Self {
        bits: HandoverReadiness::STREAM_RESET_DEFERRED.0,
    };

    /// 未再構成のチャンクが残っていることを表す。
    #[classattr]
    const STREAM_HAS_UNASSEMBLED_CHUNKS: Self = Self {
        bits: HandoverReadiness::STREAM_HAS_UNASSEMBLED_CHUNKS.0,
    };

    /// 再送キューに未確認データが残っていることを表す。
    #[classattr]
    const RETRANSMISSION_QUEUE_OUTSTANDING_DATA: Self = Self {
        bits: HandoverReadiness::RETRANSMISSION_QUEUE_OUTSTANDING_DATA.0,
    };

    /// 再送キューがファストリカバリ中であることを表す。
    #[classattr]
    const RETRANSMISSION_QUEUE_FAST_RECOVERY: Self = Self {
        bits: HandoverReadiness::RETRANSMISSION_QUEUE_FAST_RECOVERY.0,
    };

    /// 再送キューが空でないことを表す。
    #[classattr]
    const RETRANSMISSION_QUEUE_NOT_EMPTY: Self = Self {
        bits: HandoverReadiness::RETRANSMISSION_QUEUE_NOT_EMPTY.0,
    };

    fn __repr__(&self) -> String {
        format!(
            "HandoverReadiness(bits=0x{:x}, reasons={:?})",
            self.bits,
            self.reasons()
        )
    }
}

impl PyHandoverReadiness {
    pub(crate) fn from_rust(readiness: HandoverReadiness) -> Self {
        Self { bits: readiness.0 }
    }
}

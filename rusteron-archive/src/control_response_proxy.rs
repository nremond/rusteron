//! What the archive sends a control session, as Java's `ControlResponseProxy`
//! writes it: control responses, recording signals, pings and recording
//! descriptors for listings.

#![forbid(unsafe_code)]
// The crate allows these lints for its generated bindings; this module is checked.
#![warn(
    clippy::all,
    non_camel_case_types,
    non_snake_case,
    non_upper_case_globals,
    unsafe_op_in_unsafe_fn,
    unused_unsafe,
    unused_variables
)]

use crate::codecs::archive::{
    WriteBuf, control_response_code::ControlResponseCode, control_response_codec,
    control_response_codec::ControlResponseEncoder, ping_codec, ping_codec::PingEncoder, recording_descriptor_codec,
    recording_signal::RecordingSignal, recording_signal_event_codec,
    recording_signal_event_codec::RecordingSignalEventEncoder,
};
use crate::control_session_adapter::{HEADER_LENGTH, PROTOCOL_SEMANTIC_VERSION, SCHEMA_ID, SCHEMA_VERSION};

/// A control response (`ControlResponseProxy.sendResponse`).
pub fn control_response(
    control_session_id: i64,
    correlation_id: i64,
    relevant_id: i64,
    code: ControlResponseCode,
    error_message: &str,
) -> Vec<u8> {
    let mut buf = vec![0; HEADER_LENGTH + control_response_codec::SBE_BLOCK_LENGTH as usize + 4 + error_message.len()];
    let mut e = ControlResponseEncoder::default()
        .wrap(WriteBuf::new(&mut buf), HEADER_LENGTH)
        .header(0)
        .parent()
        .expect("encoder");
    e.control_session_id(control_session_id)
        .correlation_id(correlation_id)
        .relevant_id(relevant_id)
        .code(code)
        .version(PROTOCOL_SEMANTIC_VERSION)
        .error_message(error_message.as_bytes());
    buf
}

/// A recording signal (`ControlResponseProxy.sendSignal`).
pub fn recording_signal(
    control_session_id: i64,
    correlation_id: i64,
    recording_id: i64,
    subscription_id: i64,
    position: i64,
    signal: RecordingSignal,
) -> Vec<u8> {
    let mut buf = vec![0; HEADER_LENGTH + recording_signal_event_codec::SBE_BLOCK_LENGTH as usize];
    let mut e = RecordingSignalEventEncoder::default()
        .wrap(WriteBuf::new(&mut buf), HEADER_LENGTH)
        .header(0)
        .parent()
        .expect("encoder");
    e.control_session_id(control_session_id)
        .correlation_id(correlation_id)
        .recording_id(recording_id)
        .subscription_id(subscription_id)
        .position(position)
        .signal(signal);
    buf
}

/// A ping, that the response path is alive.
pub fn ping(control_session_id: i64) -> Vec<u8> {
    let mut buf = vec![0; HEADER_LENGTH + ping_codec::SBE_BLOCK_LENGTH as usize];
    let mut e = PingEncoder::default()
        .wrap(WriteBuf::new(&mut buf), HEADER_LENGTH)
        .header(0)
        .parent()
        .expect("encoder");
    e.control_session_id(control_session_id);
    buf
}

/// A recording's descriptor for a listing (`ControlResponseProxy.sendDescriptor`):
/// the catalog's own bytes after a message header, the request's session
/// and correlation ids in place of the catalog's, the catalog's padding sent
/// as it is.
pub fn recording_descriptor(control_session_id: i64, correlation_id: i64, catalog_descriptor: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HEADER_LENGTH + catalog_descriptor.len());
    buf.extend_from_slice(&(recording_descriptor_codec::SBE_BLOCK_LENGTH).to_le_bytes());
    buf.extend_from_slice(&recording_descriptor_codec::SBE_TEMPLATE_ID.to_le_bytes());
    buf.extend_from_slice(&SCHEMA_ID.to_le_bytes());
    buf.extend_from_slice(&SCHEMA_VERSION.to_le_bytes());
    buf.extend_from_slice(&control_session_id.to_le_bytes());
    buf.extend_from_slice(&correlation_id.to_le_bytes());
    buf.extend_from_slice(&catalog_descriptor[16..]);
    buf
}

//! DATA submessage for transmitting user data samples.
//!
//! This module implements the DATA submessage which carries serialized user data
//! samples from DataWriters to DataReaders. DATA submessages include sequence numbers,
//! optional inline QoS, and the serialized payload.

use bytes::Bytes;
use speedy::{Context, Error, Readable, Writable, Writer};
use std::io;

use crate::rtps::common::{
    parameters::ParameterList, rtps_error_code::RtpsResult, sequence::SequenceNumber,
    types::SubmessagePayload,
};
use crate::rtps::{
    common::{
        entity_id::EntityId,
        rtps_error_code::{RtpsError, RtpsErrorCode},
    },
    messages::submessage_header::SubmessageHeader,
};
use crate::serialize::pl_cdr::{InlineQosParameters, InlineQosParser};

/// Zero bytes for the 0..=3 bytes of alignment padding after the serialized payload.
const ZERO_PAD: [u8; 3] = [0; 3];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Data<'a> {
    extra_flags: u16,
    pub reader_id: EntityId,
    pub writer_id: EntityId,
    pub writer_sn: SequenceNumber,
    inline_qos: Option<ParameterList>,
    serialized_data: SubmessagePayload<'a>,
    octets_to_inline_qos: u16,
}

impl<'a> Data<'a> {
    fn alignment_padding(payload_len: usize) -> u16 {
        let rem = payload_len % 4;
        if rem == 0 {
            0
        } else {
            (4 - rem) as u16
        }
    }

    pub(crate) fn new(reader_id: EntityId, writer_id: EntityId, writer_sn: SequenceNumber) -> Self {
        Self {
            extra_flags: 0,
            reader_id,
            writer_id,
            writer_sn,
            inline_qos: None,
            serialized_data: SubmessagePayload::default(),
            octets_to_inline_qos: 16,
        }
    }

    pub(crate) fn inline_qos(&self) -> Option<ParameterList> {
        self.inline_qos.clone()
    }

    pub(crate) fn serialized_data(&self) -> Bytes {
        // Returns a refcount-bumped `Bytes` so receivers can retain the payload
        // beyond the lifetime of this submessage without copying the data.
        match &self.serialized_data {
            SubmessagePayload::Owned(data) => data.clone(),
            SubmessagePayload::Borrowed(data) => Bytes::copy_from_slice(data),
        }
    }

    pub(crate) fn octets_to_next_header(&self) -> u16 {
        let payload_len = 2  /* extra_flags */
         + 2  /* octets_to_inline_qos */
         + 4  /* reader_id */
         + 4  /* writer_id */
         + 8  /* writer_sn */
         + match &self.inline_qos {
            Some(param_list) => {
                param_list.length() as u16
            },
            None => 0,
         }  /* inline_qos */
         + self.serialized_data.len() as u16;

        payload_len + Self::alignment_padding(payload_len as usize)
    }

    /// Set inline QoS parameter list for DATA submessage and calculate size
    pub(crate) fn set_inline_qos_list(&mut self, param_list: ParameterList) {
        self.inline_qos = Some(param_list);
    }

    pub(crate) fn add_serialized_data(&mut self, serialized_data: SubmessagePayload<'a>) {
        self.serialized_data = serialized_data;
    }

    pub(crate) fn deserialize(
        buffer: &Bytes,
        submessage_header: &SubmessageHeader,
    ) -> RtpsResult<Self> {
        let mut cursor = io::Cursor::new(&buffer);
        let map_speedy_err = |p: Error| RtpsError::new(RtpsErrorCode::Io, p.to_string());

        // Extract flags from the submessage header
        let endianness = submessage_header
            .endianness_flag()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None))?;
        let inline_qos_flag = submessage_header
            .inline_qos_flag()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None))?;
        let data_flag = submessage_header
            .data_flag()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None))?;
        let key_flag = submessage_header
            .key_flag()
            .ok_or_else(|| RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None))?;

        // 9.4.5.3.1 - This is an invalid combination in this version of the protocol.
        if data_flag && key_flag {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidSubmessageHeader,
                "DataFlag and KeyFlag cannot be set together",
            ));
        }

        let extra_flags = u16::read_from_stream_unbuffered_with_ctx(endianness, &mut cursor)
            .map_err(map_speedy_err)?;
        let octets_to_inline_qos =
            u16::read_from_stream_unbuffered_with_ctx(endianness, &mut cursor)
                .map_err(map_speedy_err)?;
        let reader_id = EntityId::read_from_stream_unbuffered_with_ctx(endianness, &mut cursor)
            .map_err(map_speedy_err)?;
        let writer_id = EntityId::read_from_stream_unbuffered_with_ctx(endianness, &mut cursor)
            .map_err(map_speedy_err)?;
        let writer_sn =
            SequenceNumber::read_from_stream_unbuffered_with_ctx(endianness, &mut cursor)
                .map_err(map_speedy_err)?;

        // 8.3.7.2.3 - writerSN value should be strictly positive or not SEQUENCENUMBER_UNKNOWN
        if writer_sn <= 0 || writer_sn == SequenceNumber::UNKNOWN {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidSubmessageBody,
                "writerSN value should be strictly positive or not SEQUENCENUMBER_UNKNOWN",
            ));
        }

        let inline_qos = if inline_qos_flag {
            // Current cursor position is already at the inline QoS start
            let inline_qos_start = cursor.position() as usize;

            if inline_qos_start < buffer.len() {
                // Read all remaining data as potential inline QoS
                let inline_qos_data = &buffer[inline_qos_start..];

                // Use the specialized inline QoS parser
                let big_endian = match endianness {
                    speedy::Endianness::BigEndian => true,
                    speedy::Endianness::LittleEndian => false,
                };
                let inline_parser = InlineQosParser::new(big_endian);

                match inline_parser.parse_inline_qos(inline_qos_data) {
                    Ok((param_list, consumed_bytes)) => {
                        // debug!(
                        //     "Successfully parsed {} inline QoS parameters",
                        //     param_list.parameters().len()
                        // );
                        cursor.set_position(inline_qos_start as u64 + consumed_bytes as u64);
                        Some(param_list)
                    }
                    Err(_) => {
                        // debug!("Failed to parse inline QoS: {}", e);
                        cursor.set_position(buffer.len() as u64);
                        None
                    }
                }
            } else {
                // debug!("Invalid inline QoS start position: {}", inline_qos_start);
                None
            }
        } else {
            cursor.set_position(20); // extraFlags(2) + octetsToInlineQos(2) + reader_id(4) + writer_id(4) + writer_sn(8)
            None
        };

        let serialized_data: SubmessagePayload<'static> = if data_flag || key_flag {
            let start_pos = cursor.position() as usize;
            // Zero-copy slice of the original Bytes buffer (refcount bump only).
            SubmessagePayload::Owned(buffer.slice(start_pos..))
        } else {
            SubmessagePayload::Owned(Bytes::new())
        };

        // Validate flag combinations
        let status_info = inline_qos.as_ref().and_then(|pl| pl.get_status_info());
        let has_lifecycle = status_info
            .map(|status_info| status_info.disposed() || status_info.unregistered())
            .unwrap_or(false);
        let can_have_key = status_info
            .map(|si| si.disposed() || si.unregistered() || si.filtered())
            .unwrap_or(false);
        if data_flag && has_lifecycle {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidSubmessageHeader,
                "DataFlag set with dispose/unregister StatusInfo",
            ));
        }
        if key_flag && !can_have_key {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidSubmessageHeader,
                "KeyFlag set without dispose/unregister/filtered StatusInfo",
            ));
        }

        Ok(Self {
            reader_id,
            writer_id,
            writer_sn,
            inline_qos,
            serialized_data,
            extra_flags,
            octets_to_inline_qos,
        })
    }
}

impl<C: Context> Writable<C> for Data<'_> {
    fn write_to<T: ?Sized + Writer<C>>(&self, writer: &mut T) -> Result<(), C::Error> {
        writer.write_u16(self.extra_flags)?;
        writer.write_u16(self.octets_to_inline_qos)?;
        writer.write_value(&self.reader_id)?;
        writer.write_value(&self.writer_id)?;
        writer.write_value(&self.writer_sn)?;
        if let Some(ref inline_qos_list) = self.inline_qos {
            writer.write_value(inline_qos_list)?;
        }
        writer.write_bytes(self.serialized_data.as_slice())?;
        let padding = Self::alignment_padding(
            2 + 2
                + 4
                + 4
                + 8
                + self.inline_qos.as_ref().map(|q| q.length() as usize).unwrap_or(0)
                + self.serialized_data.len(),
        );
        if padding > 0 {
            // Padding is 0..=3 bytes; write it from a static buffer instead of allocating.
            debug_assert!(padding <= 3);
            writer.write_bytes(&ZERO_PAD[..padding as usize])?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtps::common::entity_kind::EntityKind;
    use crate::rtps::messages::submessage_header_flag::{SubmessageFlagType, SubmessageHeaderFlag};
    use crate::rtps::messages::submessage_id::SubmessageId;
    use speedy::Endianness;

    #[test]
    fn inline_qos_coherent_set_survives_data_roundtrip() {
        let reader_id = EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY);
        let writer_id = EntityId::new([0x02, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY);
        let coherent = SequenceNumber::new(1, 3);

        let mut data = Data::new(reader_id, writer_id, SequenceNumber::new(0, 7));
        let mut param_list = ParameterList::default();
        param_list.set_coherent_set(coherent);
        data.set_inline_qos_list(param_list);

        let buffer = data.write_to_vec_with_ctx(Endianness::LittleEndian).unwrap();

        let mut flag = SubmessageHeaderFlag::new();
        flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::DATA);
        flag.add_flag(SubmessageFlagType::InlineQosFlag, SubmessageId::DATA);
        let header = SubmessageHeader::new(SubmessageId::DATA, flag.flag, buffer.len() as u16);

        let parsed = Data::deserialize(&Bytes::from(buffer), &header).unwrap();
        let inline = parsed.inline_qos().unwrap();
        assert_eq!(inline.get_coherent_set(), Some(coherent));
    }

    // Every payload length 1..=8, with and without inline QoS: the body is padded to a multiple
    // of four with zero bytes, the declared length matches what is written, and the payload
    // survives a round trip.
    #[test]
    fn data_padding_bytes_are_zero_and_declared_length_matches() {
        let reader_id = EntityId::new([0x01, 0x00, 0x00], EntityKind::USER_DEFINED_READER_NO_KEY);
        let writer_id = EntityId::new([0x02, 0x00, 0x00], EntityKind::USER_DEFINED_WRITER_NO_KEY);
        for with_qos in [false, true] {
            for len in 1..=8usize {
                let payload: Vec<u8> = (1..=len as u8).collect();
                let mut data = Data::new(reader_id, writer_id, SequenceNumber::new(0, 7));
                if with_qos {
                    let mut param_list = ParameterList::default();
                    param_list.set_coherent_set(SequenceNumber::new(1, 3));
                    data.set_inline_qos_list(param_list);
                }
                data.add_serialized_data(SubmessagePayload::Owned(Bytes::from(payload.clone())));

                let written = data.write_to_vec_with_ctx(Endianness::LittleEndian).unwrap();
                let label = format!("len {len}, inline QoS {with_qos}");
                assert_eq!(written.len() % 4, 0, "{label}: not 4-byte aligned");
                assert_eq!(written.len(), data.octets_to_next_header() as usize, "{label}");
                let pad = (4 - len % 4) % 4;
                assert!(
                    written[written.len() - pad..].iter().all(|b| *b == 0),
                    "{label}: pad not zero"
                );
                assert_eq!(
                    &written[written.len() - pad - len..written.len() - pad],
                    payload.as_slice(),
                    "{label}: payload not right before the padding"
                );

                let mut flag = SubmessageHeaderFlag::new();
                flag.add_flag(SubmessageFlagType::EndiannessFlag, SubmessageId::DATA);
                flag.add_flag(SubmessageFlagType::DataFlag, SubmessageId::DATA);
                if with_qos {
                    flag.add_flag(SubmessageFlagType::InlineQosFlag, SubmessageId::DATA);
                }
                let header =
                    SubmessageHeader::new(SubmessageId::DATA, flag.flag, written.len() as u16);
                let parsed = Data::deserialize(&Bytes::from(written), &header).unwrap();
                assert_eq!(
                    &parsed.serialized_data()[..len],
                    payload.as_slice(),
                    "{label}: round trip"
                );
            }
        }
    }
}

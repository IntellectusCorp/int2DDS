//! RTPS submessage header structure.
//!
//! This module defines the `SubmessageHeader` that precedes each submessage in
//! an RTPS message, containing the submessage ID, flags, and length.

use speedy::{Context, Readable, Reader, Writable, Writer};

use crate::rtps::messages::submessage_id::SubmessageId;

const ENDIANNESS_FLAG: u8 = 0x01;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SubmessageHeader {
    submessage_id: SubmessageId,
    flags: u8,
    submessage_length: u16,
}
impl std::fmt::Display for SubmessageHeader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "id={},flags=0x{:02x},len={}",
            self.submessage_id, self.flags, self.submessage_length
        )
    }
}

#[allow(dead_code)]
impl SubmessageHeader {
    pub(crate) fn new(submessage_id: SubmessageId, flags: u8, submessage_length: u16) -> Self {
        Self { submessage_id, flags, submessage_length }
    }

    pub(crate) fn submessage_id(&self) -> SubmessageId {
        self.submessage_id
    }

    pub(crate) fn flags(&self) -> u8 {
        self.flags
    }

    pub(crate) fn submessage_length(&self) -> u16 {
        self.submessage_length
    }

    pub(crate) fn submessage_flag(&self) -> u8 {
        self.flags
    }

    // E=0 means big-endian, E=1 means little-endian.
    pub(crate) fn endianness_flag(&self) -> Option<speedy::Endianness> {
        if self.submessage_id == SubmessageId::ACKNACK
            || self.submessage_id == SubmessageId::DATA
            || self.submessage_id == SubmessageId::DATA_FRAG
            || self.submessage_id == SubmessageId::GAP
            || self.submessage_id == SubmessageId::HEARTBEAT
            || self.submessage_id == SubmessageId::HEARTBEAT_FRAG
            || self.submessage_id == SubmessageId::INFO_DST
            || self.submessage_id == SubmessageId::INFO_REPLY
            || self.submessage_id == SubmessageId::INFO_SRC
            || self.submessage_id == SubmessageId::INFO_TS
            || self.submessage_id == SubmessageId::PAD
            || self.submessage_id == SubmessageId::NACK_FRAG
            || self.submessage_id == SubmessageId::INFO_REPLY_IP4
        {
            if (self.flags & 0x01) != 0 {
                Some(speedy::Endianness::LittleEndian)
            } else {
                Some(speedy::Endianness::BigEndian)
            }
        } else {
            None
        }
    }

    // 9.4.5.6 HeartBeat Submessage
    //ACK / 1: reader does not require a response from the writer.
    //ACK / 0: writer must respond to the AckNack message
    //HEARTBEAT / 1: Writer does not require a response from the Reader..
    //HEARTBEAT / 0: Reader must respond to the HeartBeat message.
    pub(crate) fn final_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::ACKNACK
            || self.submessage_id == SubmessageId::HEARTBEAT
        {
            Some(self.flags & 0x02 != 0)
        } else {
            None
        }
    }

    // Set on HeartBeat and Gap when the group sequence number elements are present.
    pub(crate) fn group_info_flag(&self) -> Option<bool> {
        match self.submessage_id {
            SubmessageId::HEARTBEAT => Some(self.flags & 0x08 != 0),
            SubmessageId::GAP => Some(self.flags & 0x02 != 0),
            _ => None,
        }
    }

    // 9.4.5.6 Gap Submessage
    pub(crate) fn filtered_count_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::GAP {
            Some(self.flags & 0x04 != 0)
        } else {
            None
        }
    }

    // 9.4.5.3 Data Submessage
    pub(crate) fn inline_qos_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::DATA || self.submessage_id == SubmessageId::DATA_FRAG
        {
            Some(self.flags & 0x02 != 0)
        } else {
            None
        }
    }

    // 9.4.5.3 Data Submessage
    pub(crate) fn data_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::DATA {
            Some(self.flags & 0x04 != 0)
        } else {
            None
        }
    }

    // 9.4.5.3 Data Submessage
    //9.4.5.4 DataFrag Submessage
    pub(crate) fn key_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::DATA {
            Some(self.flags & 0x08 != 0)
        } else if self.submessage_id == SubmessageId::DATA_FRAG {
            Some(self.flags & 0x04 != 0)
        } else {
            None
        }
    }

    // 9.4.5.6 HeartBeat Submessage
    //L=1 means the DDS DataReader associated with the RTPS Reader should refresh the ‘manual’ liveliness of the DDS DataWriter associated with the RTPS Writer of the message
    pub(crate) fn liveliness_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::HEARTBEAT {
            Some(self.flags & 0x04 != 0)
        } else {
            None
        }
    }

    //9.4.5.9 InfoReply Submessage
    //M=1 means the InfoReply also includes a multicastLocatorList.
    pub(crate) fn multicast_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::INFO_REPLY
            || self.submessage_id == SubmessageId::INFO_REPLY_IP4
        {
            Some(self.flags & 0x02 != 0)
        } else {
            None
        }
    }

    //9.4.5.11 InfoTimestamp Submessage
    // I=0 means the InfoTimestamp also includes a timestamp.
    //I=1 means subsequent Submessages should not be considered to have a valid timestamp.
    pub(crate) fn invalidate_flag(&self) -> Option<bool> {
        if self.submessage_id == SubmessageId::INFO_TS {
            Some(self.flags & 0x02 != 0)
        } else {
            None
        }
    }
}

impl<'a, C: Context> Readable<'a, C> for SubmessageHeader {
    fn read_from<R: Reader<'a, C>>(reader: &mut R) -> Result<Self, C::Error> {
        let submessage_id = SubmessageId::new(reader.read_u8()?);
        let flags = reader.read_u8()?;
        let length_bytes = [reader.read_u8()?, reader.read_u8()?];
        let submessage_length = if flags & ENDIANNESS_FLAG != 0 {
            u16::from_le_bytes(length_bytes)
        } else {
            u16::from_be_bytes(length_bytes)
        };
        Ok(Self { submessage_id, flags, submessage_length })
    }
}

impl<C: Context> Writable<C> for SubmessageHeader {
    #[inline]
    fn write_to<T: ?Sized + Writer<C>>(&self, writer: &mut T) -> Result<(), C::Error> {
        writer.write_value(&self.submessage_id)?;
        writer.write_value(&self.flags)?;
        let length_bytes = if self.flags & ENDIANNESS_FLAG != 0 {
            self.submessage_length.to_le_bytes()
        } else {
            self.submessage_length.to_be_bytes()
        };
        writer.write_bytes(&length_bytes)?;

        Ok(())
    }
}

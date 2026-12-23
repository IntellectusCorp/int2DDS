use bytes::Bytes;
use speedy::{Context, Error, Readable, Writable, Writer};

use crate::rtps::{
    common::{
        rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult},
        time::RtpsTime,
    },
    messages::{
        message_receiver::MessageReceiver,
        submessage_body::SubmessageBody,
        submessage_header::SubmessageHeader,
        submessage_id::SubmessageId,
        submessages::{
            ack_nack::AckNack,
            data::Data,
            data_frag::DataFrag,
            gap::Gap,
            heartbeat::Heartbeat,
            heartbeat_frag::HeartbeatFrag,
            info::{InfoDestination, InfoReply, InfoReplyIp4, InfoSource, InfoTimestamp},
            nack_frag::NackFrag,
            pad::Pad,
        },
    },
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Submessage<'a> {
    pub(crate) header: SubmessageHeader,
    pub(crate) body: SubmessageBody<'a>,
    // Captured while parsing, because later submessages in the message change the receiver state.
    pub(crate) source_timestamp: Option<RtpsTime>,
}

impl Submessage<'static> {
    pub(crate) fn read_from_buffer(
        message_receiver: &mut MessageReceiver,
        all_submessages_bytes: &mut Bytes,
    ) -> RtpsResult<Option<Self>> {
        let map_speedy_err = |p: Error| RtpsError::new(RtpsErrorCode::Io, p.to_string());

        let submessage_header =
            SubmessageHeader::read_from_buffer(all_submessages_bytes).map_err(map_speedy_err)?;
        // log::debug!(
        //     "submessage_header: {:?} size: {}",
        //     submessage_header,
        //     submessage_header.submessage_length()
        // );

        // Length of current submessage
        // let curr_submessage_len = 4 + submessage_header.submessage_length() as usize;

        // Split the current submessage slice, move the pointer of all_submessages_bytes to the start of the next submessage
        // let mut curr_submessage_bytes = all_submessages_bytes.split_to(curr_submessage_len);

        // RTPS 9.4.5.1.3: a zero length means the submessage runs to the end of the message,
        // except for PAD and INFO_TS, which then have no body and the next header follows at once.
        let submessage_len = submessage_header.submessage_length() as usize;
        let submessage_id = submessage_header.submessage_id();
        let has_no_body_when_zero =
            submessage_id == SubmessageId::PAD || submessage_id == SubmessageId::INFO_TS;

        let actual_body = match submessage_len {
            0 if has_no_body_when_zero => 0,
            0 => all_submessages_bytes.len().saturating_sub(4),
            len => len,
        };

        // Bounds check to prevent panic
        let required_len = 4 + actual_body;
        if all_submessages_bytes.len() < required_len {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidSubmessageBody,
                format!(
                    "Submessage length {} exceeds available bytes {}",
                    required_len,
                    all_submessages_bytes.len()
                ),
            ));
        }

        let mut curr_submessage_bytes = all_submessages_bytes.split_to(required_len);

        // Separate header and body from current submessage
        let submessage_body_bytes = curr_submessage_bytes.split_off(4);

        let submessage_body = match submessage_header.submessage_id() {
            SubmessageId::ACKNACK => {
                let submessage_body =
                    AckNack::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::AckNack(submessage_body))
            }
            SubmessageId::DATA => {
                let submessage_body =
                    Data::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::Data(submessage_body))
            }
            SubmessageId::DATA_FRAG => {
                let submessage_body =
                    DataFrag::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::DataFrag(submessage_body))
            }
            SubmessageId::GAP => {
                let submessage_body = Gap::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::Gap(submessage_body))
            }
            SubmessageId::HEARTBEAT => {
                let submessage_body =
                    Heartbeat::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::Heartbeat(submessage_body))
            }
            SubmessageId::HEARTBEAT_FRAG => {
                let submessage_body =
                    HeartbeatFrag::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::HeartbeatFrag(submessage_body))
            }
            SubmessageId::INFO_DST => {
                let submessage_body = InfoDestination::read_from_buffer_with_ctx(
                    submessage_header.endianness_flag().ok_or_else(|| {
                        RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None)
                    })?,
                    &submessage_body_bytes,
                )
                .map_err(map_speedy_err)?;
                // Change in state of Receiver
                message_receiver.from_destination(&submessage_body);
                Some(SubmessageBody::InfoDestination(submessage_body))
            }
            SubmessageId::INFO_REPLY => {
                let submessage_body =
                    InfoReply::deserialize(&submessage_body_bytes, &submessage_header)?;
                // Change in state of Receiver
                message_receiver.from_reply(&submessage_header, &submessage_body);
                Some(SubmessageBody::InfoReply(submessage_body))
            }
            SubmessageId::INFO_REPLY_IP4 => {
                let submessage_body =
                    InfoReplyIp4::deserialize(&submessage_body_bytes, &submessage_header)?;
                // Change in state of Receiver
                message_receiver.from_reply_ip4(&submessage_header, &submessage_body);
                Some(SubmessageBody::InfoReplyIp4(submessage_body))
            }
            SubmessageId::INFO_SRC => {
                let submessage_body = InfoSource::read_from_buffer_with_ctx(
                    submessage_header.endianness_flag().ok_or_else(|| {
                        RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None)
                    })?,
                    &submessage_body_bytes,
                )
                .map_err(map_speedy_err)?;
                // Change in state of Receiver
                message_receiver.from_source(&submessage_body);
                Some(SubmessageBody::InfoSource(submessage_body))
            }
            SubmessageId::INFO_TS => {
                if submessage_header.invalidate_flag() == Some(true) {
                    message_receiver.invalidate_timestamp();
                    None
                } else {
                    let submessage_body = InfoTimestamp::read_from_buffer_with_ctx(
                        submessage_header.endianness_flag().ok_or_else(|| {
                            RtpsError::new(RtpsErrorCode::UnsupportedSubmessageType, None)
                        })?,
                        &submessage_body_bytes,
                    )
                    .map_err(map_speedy_err)?;
                    // Change in state of Receiver
                    message_receiver.from_timestamp(&submessage_header, &submessage_body);
                    Some(SubmessageBody::InfoTimestamp(submessage_body))
                }
            }
            SubmessageId::NACK_FRAG => {
                let submessage_body =
                    NackFrag::deserialize(&submessage_body_bytes, &submessage_header)?;
                Some(SubmessageBody::NackFrag(submessage_body))
            }
            SubmessageId::PAD => {
                let submessage_body =
                    Pad::read_from_buffer(&submessage_body_bytes).map_err(map_speedy_err)?; // Reads nothing
                Some(SubmessageBody::Pad(submessage_body))
            }
            _ => {
                // println!("Unknown submessage ID : {:?}", submessage_header.submessage_id());
                None
            }
        };

        if let Some(body) = submessage_body {
            let source_timestamp = message_receiver.get_source_timestamp();
            Ok(Some(Submessage { header: submessage_header, body, source_timestamp }))
        } else {
            Ok(None)
        }
    }
}

impl<C: Context> Writable<C> for Submessage<'_> {
    fn write_to<T: ?Sized + Writer<C>>(&self, writer: &mut T) -> Result<(), C::Error> {
        let Submessage { header, body, .. } = self;
        writer.write_value(header)?;
        writer.write_value(body)?;

        Ok(())
    }
}

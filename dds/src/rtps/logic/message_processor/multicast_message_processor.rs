use log::trace;

use crate::rtps::{
    common::{
        rtps_error_code::{RtpsError, RtpsErrorCode, RtpsResult},
        time::RtpsTime,
    },
    entities::entity::Entity as _,
    logic::common::ParticipantAccessor,
    messages::{
        header::Header,
        message_receiver::{MessageReceiver, TypedSubmessage},
        submessage_header::SubmessageHeader,
        submessages::{
            data::Data, data_frag::DataFrag, gap::Gap, heartbeat::Heartbeat,
            heartbeat_frag::HeartbeatFrag,
        },
    },
};

/// Receive path for datagrams read from a user data multicast socket.
///
/// A group datagram names no destination: it carries no INFO_DST and an unknown
/// readerId, so the matched readers cannot be narrowed from its contents. The
/// group it arrived on is what narrows them, and it is known only because the
/// socket it was read from is joined to that one group.
pub(crate) trait MulticastMessageProcessor: ParticipantAccessor {
    fn handle_multicast_rtps_message(
        &mut self,
        message_receiver: MessageReceiver,
    ) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        // Other vendors may still address a group datagram to one participant.
        if message_receiver.has_dst_submessage()
            && !message_receiver.is_dst_me(participant.guid().prefix())
        {
            return Err(RtpsError::new(
                RtpsErrorCode::InvalidDestinationGuid,
                "INFO_DST is not me",
            ));
        }

        let rtps_header = *message_receiver.rtps_message_header().unwrap();
        let submessages = message_receiver.parse_submessages();

        for submessage in submessages {
            match submessage {
                TypedSubmessage::Data(_header, data, source_timestamp) => {
                    self.handle_multicast_data_message(
                        &rtps_header,
                        data,
                        source_timestamp,
                        &message_receiver,
                    )?;
                }
                TypedSubmessage::DataFrag(_header, data_frag, source_timestamp) => {
                    self.handle_multicast_datafrag_message(
                        &rtps_header,
                        data_frag,
                        source_timestamp,
                        &message_receiver,
                    )?;
                }
                TypedSubmessage::Heartbeat(header, heartbeat) => {
                    self.handle_multicast_heartbeat_message(
                        &rtps_header,
                        header,
                        heartbeat,
                        &message_receiver,
                    )?;
                }
                TypedSubmessage::Gap(_header, gap) => {
                    self.handle_multicast_gap_message(&rtps_header, gap, &message_receiver)?;
                }
                TypedSubmessage::HeartbeatFrag(_header, heartbeat_frag) => {
                    self.handle_multicast_heartbeat_frag_message(
                        &rtps_header,
                        heartbeat_frag,
                        &message_receiver,
                    )?;
                }
                // A group carries what a writer sends its readers. ACKNACK and NACK_FRAG
                // go from one reader to one writer, so on a group socket they are
                // misaddressed and would let a datagram meant for nobody drive that state.
                _ => trace!(
                    "[UserMulticast] Ignoring a reader-to-writer submessage on a group socket"
                ),
            }
        }

        Ok(())
    }

    fn handle_multicast_data_message(
        &mut self,
        rtps_header: &Header,
        data: &Data,
        source_timestamp: Option<RtpsTime>,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()>;

    fn handle_multicast_datafrag_message(
        &mut self,
        rtps_header: &Header,
        data_frag: &DataFrag,
        source_timestamp: Option<RtpsTime>,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()>;

    fn handle_multicast_heartbeat_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        heartbeat: &Heartbeat,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()>;

    fn handle_multicast_gap_message(
        &mut self,
        rtps_header: &Header,
        gap: &Gap,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()>;

    fn handle_multicast_heartbeat_frag_message(
        &mut self,
        rtps_header: &Header,
        heartbeat_frag: &HeartbeatFrag,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()>;
}

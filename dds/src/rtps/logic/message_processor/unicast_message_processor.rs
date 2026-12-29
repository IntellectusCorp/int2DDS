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
            ack_nack::AckNack, data::Data, data_frag::DataFrag, gap::Gap, heartbeat::Heartbeat,
            heartbeat_frag::HeartbeatFrag, nack_frag::NackFrag,
        },
    },
};

pub(crate) trait UnicastMessageProcessor: ParticipantAccessor {
    fn handle_rtps_message(&mut self, message_receiver: MessageReceiver) -> RtpsResult<()> {
        let participant = self.get_upgraded_participant()?;

        if message_receiver.has_dst_submessage() {
            let local_guid_prefix = participant.guid().prefix();
            if !message_receiver.is_dst_me(local_guid_prefix) {
                return Err(RtpsError::new(
                    RtpsErrorCode::InvalidDestinationGuid,
                    "INFO_DST is not me",
                ));
            }
        }

        let rtps_header = *message_receiver.rtps_message_header().unwrap();
        let submessages = message_receiver.parse_submessages();

        for submessage in submessages {
            match submessage {
                TypedSubmessage::Data(header, data, source_timestamp) => {
                    self.handle_data_message(
                        &rtps_header,
                        header,
                        data,
                        source_timestamp,
                        &message_receiver,
                    )?;
                }
                TypedSubmessage::Heartbeat(header, heartbeat) => {
                    self.handle_heartbeat_message(&rtps_header, header, heartbeat)?;
                }
                TypedSubmessage::AckNack(header, acknack) => {
                    self.handle_acknack_message(&rtps_header, header, acknack)?;
                }
                TypedSubmessage::DataFrag(_header, data_frag, source_timestamp) => {
                    self.handle_datafrag_message(
                        &rtps_header,
                        data_frag,
                        source_timestamp,
                        &message_receiver,
                    )?;
                }
                TypedSubmessage::NackFrag(_header, nack_frag) => {
                    self.handle_nackfrag_message(&rtps_header, nack_frag)?;
                }
                TypedSubmessage::HeartbeatFrag(_header, heartbeat_frag) => {
                    self.handle_heartbeatfrag_message(&rtps_header, heartbeat_frag)?;
                }
                TypedSubmessage::Gap(_header, gap) => {
                    self.handle_gap_message(&rtps_header, gap)?;
                }
            }
        }

        Ok(())
    }

    fn handle_data_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        data: &Data,
        source_timestamp: Option<RtpsTime>,
        message_receiver: &MessageReceiver,
    ) -> RtpsResult<()>;

    fn handle_heartbeat_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        heartbeat: &Heartbeat,
    ) -> RtpsResult<()>;

    fn handle_acknack_message(
        &mut self,
        rtps_header: &Header,
        submessage_header: &SubmessageHeader,
        acknack: &AckNack,
    ) -> RtpsResult<()>;

    fn handle_preemptive_acknack_message(
        &mut self,
        _rtps_header: &Header,
        _acknack: &AckNack,
    ) -> RtpsResult<()> {
        trace!("Preemptive AckNack is not to be handled here.");
        Ok(())
    }

    fn handle_datafrag_message(
        &mut self,
        _rtps_header: &Header,
        _data_frag: &DataFrag,
        _source_timestamp: Option<RtpsTime>,
        _message_receiver: &MessageReceiver,
    ) -> RtpsResult<()> {
        trace!("Unsupported message type: DataFrag");
        Ok(())
    }

    fn handle_nackfrag_message(
        &mut self,
        _rtps_header: &Header,
        _nack_frag: &NackFrag,
    ) -> RtpsResult<()> {
        trace!("Unsupported message type: NackFrag");
        Ok(())
    }

    fn handle_heartbeatfrag_message(
        &mut self,
        _rtps_header: &Header,
        _heartbeat_frag: &HeartbeatFrag,
    ) -> RtpsResult<()> {
        trace!("Unsupported message type: HeartbeatFrag");
        Ok(())
    }

    fn handle_gap_message(&mut self, _rtps_header: &Header, _gap: &Gap) -> RtpsResult<()> {
        trace!("Unsupported message type: Gap");
        Ok(())
    }
}

//! Generated protobuf definitions from `proto/TransportMessages.proto`.
//!
//! Checked into [`generated`] so building and installing `celeborn-worker-rs`
//! does not require an external `protoc` binary. Regenerate with `prost-build`
//! (`config.bytes(["."])`) whenever `proto/TransportMessages.proto` changes.

#[allow(clippy::all)]
#[path = "generated.rs"]
pub mod generated;

pub use generated::*;

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use prost::Message;

    #[test]
    fn message_type_wire_discriminants_match_celeborn_0_7_0() {
        assert_eq!(MessageType::UnknownMessage as i32, 0);
        assert_eq!(MessageType::RegisterWorker as i32, 1);
        assert_eq!(MessageType::HeartbeatFromWorker as i32, 2);
        assert_eq!(MessageType::HeartbeatFromWorkerResponse as i32, 3);
        assert_eq!(MessageType::ReserveSlots as i32, 28);
        assert_eq!(MessageType::ReserveSlotsResponse as i32, 29);
        assert_eq!(MessageType::CommitFiles as i32, 30);
        assert_eq!(MessageType::CommitFilesResponse as i32, 31);
        assert_eq!(MessageType::Destroy as i32, 32);
        assert_eq!(MessageType::DestroyResponse as i32, 33);
        assert_eq!(MessageType::OpenStream as i32, 51);
        assert_eq!(MessageType::StreamHandler as i32, 52);
        assert_eq!(MessageType::PushDataHandShake as i32, 56);
        assert_eq!(MessageType::RegionStart as i32, 57);
        assert_eq!(MessageType::RegionFinish as i32, 58);
        assert_eq!(MessageType::BacklogAnnouncement as i32, 59);
        assert_eq!(MessageType::BufferStreamEnd as i32, 60);
        assert_eq!(MessageType::ReadAddCredit as i32, 61);
        assert_eq!(MessageType::StreamChunkSlice as i32, 62);
        assert_eq!(MessageType::ChunkFetchRequest as i32, 63);
        assert_eq!(MessageType::TransportableError as i32, 64);
        assert_eq!(MessageType::SaslRequest as i32, 71);
        assert_eq!(MessageType::AuthenticationInitiationRequest as i32, 72);
        assert_eq!(MessageType::AuthenticationInitiationResponse as i32, 73);
        assert_eq!(MessageType::ApplicationMeta as i32, 78);
        assert_eq!(MessageType::ApplicationMetaRequest as i32, 79);
        assert_eq!(MessageType::BatchOpenStream as i32, 80);
        assert_eq!(MessageType::BatchOpenStreamResponse as i32, 81);
        assert_eq!(MessageType::SegmentStart as i32, 85);
        assert_eq!(MessageType::NotifyRequiredSegment as i32, 86);
        assert_eq!(MessageType::PushMergedDataSplitPartitionInfo as i32, 91);
        assert_eq!(MessageType::RegisterApplicationInfo as i32, 96);

        // Removed/reserved gaps must not resolve to valid MessageType variants.
        for gap in [-1, 21, 22, 27, 34, 35, 36, 37, 38, 97] {
            assert!(
                MessageType::try_from(gap).is_err(),
                "gap {gap} must be invalid"
            );
        }
    }

    #[test]
    fn protobuf_round_trip_with_bytes_fields() {
        let loc = PbPartitionLocation {
            mode: pb_partition_location::Mode::Primary as i32,
            id: 7,
            epoch: 2,
            host: "127.0.0.1".to_string(),
            rpc_port: 9091,
            push_port: 9092,
            fetch_port: 9093,
            replicate_port: 9094,
            peer: None,
            storage_info: Some(PbStorageInfo {
                r#type: 2,
                mount_point: "/mnt/disk1".to_string(),
                final_result: true,
                file_path: "/mnt/disk1/app-1/0/7-2-0".to_string(),
                available_storage_types: 3,
                file_size: 4096,
                chunk_offsets: vec![0, 2048, 4096],
            }),
            map_id_bitmap: Bytes::from_static(&[1, 2, 3, 4]),
        };

        let encoded = loc.encode_to_vec();
        let decoded = PbPartitionLocation::decode(encoded.as_slice()).expect("decode must succeed");
        assert_eq!(decoded, loc);
    }
}

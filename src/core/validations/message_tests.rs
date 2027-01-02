mod tests {
    use crate::core::util::{calculate_message_hash, FarcasterTime};
    use crate::core::validations::error::ValidationError;
    use crate::core::validations::message::{validate_body_matches_type, validate_message};
    use crate::proto::{self, UserNameType};
    use crate::proto::{CastId, FarcasterNetwork};
    use crate::storage::util::blake3_20;
    use crate::utils::factory::frame_action_factory::create_frame_action;
    use crate::utils::factory::messages_factory::links::create_link_compact_state;
    use crate::utils::factory::messages_factory::storage_lend::create_storage_lend;
    use crate::utils::factory::messages_factory::user_data::create_user_data_add;
    use crate::utils::factory::signers::generate_signer;
    use crate::utils::factory::{messages_factory, time};
    use crate::version::version::EngineVersion;
    use ed25519_dalek::Signer;
    use itertools::Itertools;
    use prost::Message;

    fn assert_validation_error(msg: &proto::Message, expected_error: ValidationError) {
        let result = validate_message(
            msg,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::latest(),
        );
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), expected_error);
    }

    fn assert_valid(msg: &proto::Message) {
        let result = validate_message(
            msg,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::latest(),
        );
        assert!(result.is_ok());
    }

    fn validate_with_version(
        msg: &proto::Message,
        version: EngineVersion,
    ) -> Result<(), ValidationError> {
        validate_message(
            msg,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            version,
        )
    }

    fn assert_mutated_valid(msg: &mut proto::Message) {
        // Recalculate hash and signature based on the new data
        msg.hash = calculate_message_hash(&msg.data.as_ref().unwrap().encode_to_vec());
        let signer = generate_signer();
        msg.signer = signer.verifying_key().to_bytes().to_vec();
        msg.signature = signer.sign(&msg.hash).to_bytes().to_vec();
        let result = validate_message(
            msg,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::latest(),
        );
        assert!(result.is_ok());
    }

    fn assert_mutated_invalid(msg: &mut proto::Message, expected_error: ValidationError) {
        // Recalculate hash and signature based on the new data
        msg.hash = calculate_message_hash(&msg.data.as_ref().unwrap().encode_to_vec());
        let signer = generate_signer();
        msg.signer = signer.verifying_key().to_bytes().to_vec();
        msg.signature = signer.sign(&msg.hash).to_bytes().to_vec();
        let result = validate_message(
            msg,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::latest(),
        );
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), expected_error);
    }

    #[test]
    fn test_validates_data_bytes() {
        let mut msg = messages_factory::casts::create_cast_add(1234, "test", None, None);
        assert_valid(&msg);

        // Set data and data_bytes to None
        msg.data = None;
        msg.data_bytes = None;

        assert_validation_error(&msg, ValidationError::MissingData);

        msg.data_bytes = Some(vec![]);
        assert_validation_error(&msg, ValidationError::MissingData);

        // when data is too large
        let long_bio = "A".repeat(3000);
        let mut msg = create_user_data_add(1234, proto::UserDataType::Bio, &long_bio, None, None);
        msg.data_bytes = None;
        assert_validation_error(&msg, ValidationError::DataBytesTooLong(2048));

        let target_fids = (200000..500000).into_iter().collect_vec();
        let mut msg = create_link_compact_state(1234, "follow", target_fids, None, None);
        msg.data_bytes = None;
        assert_validation_error(&msg, ValidationError::DataBytesTooLong(65536));

        // When valid
        let mut msg = messages_factory::casts::create_cast_add(1234, "test", None, None);
        // Valid data, but empty data_bytes
        msg.data_bytes = None;
        assert_valid(&msg);

        // Valid data_bytes, but empty data
        msg.data_bytes = Some(msg.data.as_ref().unwrap().encode_to_vec());
        msg.data = None;
        assert_valid(&msg);
    }

    fn valid_message() -> proto::Message {
        messages_factory::casts::create_cast_add(1234, "test", None, None)
    }

    #[test]
    fn test_body_must_match_message_type() {
        use proto::message_data::Body;
        use proto::MessageType as T;

        let pairs: Vec<(Body, Vec<T>)> = vec![
            (Body::CastAddBody(Default::default()), vec![T::CastAdd]),
            (
                Body::CastRemoveBody(Default::default()),
                vec![T::CastRemove],
            ),
            (
                Body::ReactionBody(Default::default()),
                vec![T::ReactionAdd, T::ReactionRemove],
            ),
            (
                Body::LinkBody(Default::default()),
                vec![T::LinkAdd, T::LinkRemove],
            ),
            (
                Body::LinkCompactStateBody(Default::default()),
                vec![T::LinkCompactState],
            ),
            (
                Body::VerificationAddAddressBody(Default::default()),
                vec![T::VerificationAddEthAddress],
            ),
            (
                Body::VerificationRemoveBody(Default::default()),
                vec![T::VerificationRemove],
            ),
            (Body::UserDataBody(Default::default()), vec![T::UserDataAdd]),
            (
                Body::UsernameProofBody(Default::default()),
                vec![T::UsernameProof],
            ),
            (
                Body::FrameActionBody(Default::default()),
                vec![T::FrameAction],
            ),
            (
                Body::LendStorageBody(Default::default()),
                vec![T::LendStorage],
            ),
            (Body::KeyAddBody(Default::default()), vec![T::KeyAdd]),
            (Body::KeyRemoveBody(Default::default()), vec![T::KeyRemove]),
            (
                Body::ChannelUpdateBody(Default::default()),
                vec![T::ChannelUpdate],
            ),
            (
                Body::ChannelMemberBody(Default::default()),
                vec![T::ChannelMember],
            ),
            (
                Body::ChannelPinBody(Default::default()),
                vec![T::ChannelPin],
            ),
            (
                Body::ChannelModerateBody(Default::default()),
                vec![T::ChannelModerate],
            ),
        ];

        // Past the last known type, so unassigned and retired numbers are covered too.
        for message_type in 0..=(T::ChannelModerate as i32 + 1) {
            let check = |body: Option<Body>| {
                validate_body_matches_type(&proto::MessageData {
                    r#type: message_type,
                    body,
                    ..Default::default()
                })
            };
            assert_eq!(check(None), Err(ValidationError::InvalidMessageType));
            for (body, types) in &pairs {
                let expected = if types.iter().any(|t| *t as i32 == message_type) {
                    Ok(())
                } else {
                    Err(ValidationError::InvalidMessageType)
                };
                assert_eq!(check(Some(body.clone())), expected, "type {message_type}");
            }
        }
    }

    #[test]
    fn test_body_type_match_is_enforced_from_v25() {
        let mismatched = messages_factory::create_message_with_data(
            1234,
            proto::MessageType::CastAdd,
            proto::message_data::Body::CastRemoveBody(proto::CastRemoveBody {
                target_hash: vec![1; 20],
            }),
            None,
            None,
        );
        // Blocks from before the activation must keep replaying
        assert_eq!(
            validate_with_version(&mismatched, EngineVersion::V24),
            Ok(())
        );
        assert_eq!(
            validate_with_version(&mismatched, EngineVersion::V25),
            Err(ValidationError::InvalidMessageType)
        );

        // `data` that disagrees with the signed `data_bytes`
        let mut msg = valid_message();
        msg.data_bytes = Some(msg.data.as_ref().unwrap().encode_to_vec());
        assert_eq!(validate_with_version(&msg, EngineVersion::V25), Ok(()));
        msg.data = mismatched.data;
        assert_eq!(
            validate_with_version(&msg, EngineVersion::V25),
            Err(ValidationError::InvalidMessageType)
        );
    }

    #[test]
    fn test_validates_hash_scheme() {
        let mut msg = valid_message();
        assert_valid(&msg);

        msg.hash_scheme = 0;
        assert_validation_error(&msg, ValidationError::InvalidHashScheme);

        msg.hash_scheme = 2;
        assert_validation_error(&msg, ValidationError::InvalidHashScheme);
    }

    #[test]
    fn test_validates_network() {
        let mut msg = valid_message();
        assert_valid(&msg);

        msg.data.as_mut().unwrap().network = FarcasterNetwork::None as i32;
        assert_eq!(
            validate_message(
                &msg,
                FarcasterNetwork::Testnet,
                false,
                &FarcasterTime::current(),
                EngineVersion::latest()
            )
            .unwrap_err(),
            ValidationError::InvalidNetwork
        );

        // When network is mainnet, other networks are not allowed
        msg.data.as_mut().unwrap().network = FarcasterNetwork::Testnet as i32;
        assert_eq!(
            validate_message(
                &msg,
                FarcasterNetwork::Mainnet,
                false,
                &FarcasterTime::current(),
                EngineVersion::latest()
            )
            .unwrap_err(),
            ValidationError::InvalidNetwork
        );

        msg.data.as_mut().unwrap().network = FarcasterNetwork::Devnet as i32;
        assert_eq!(
            validate_message(
                &msg,
                FarcasterNetwork::Mainnet,
                false,
                &FarcasterTime::current(),
                EngineVersion::latest()
            )
            .unwrap_err(),
            ValidationError::InvalidNetwork
        );

        msg.data.as_mut().unwrap().network = FarcasterNetwork::None as i32;
        assert_eq!(
            validate_message(
                &msg,
                FarcasterNetwork::Mainnet,
                false,
                &FarcasterTime::current(),
                EngineVersion::latest()
            )
            .unwrap_err(),
            ValidationError::InvalidNetwork
        );

        // mainnet is valid
        msg.data.as_mut().unwrap().network = FarcasterNetwork::Mainnet as i32;
        assert_mutated_valid(&mut msg);

        // other networks on testnet/devnet are valid
        msg.data.as_mut().unwrap().network = FarcasterNetwork::Testnet as i32;
        assert_mutated_valid(&mut msg);
        msg.data.as_mut().unwrap().network = FarcasterNetwork::Devnet as i32;
        assert_mutated_valid(&mut msg);
        msg.data.as_mut().unwrap().network = FarcasterNetwork::Mainnet as i32;
        assert_mutated_valid(&mut msg);
    }

    #[test]
    fn test_validates_hash() {
        let timestamp = time::farcaster_time();
        let mut msg = valid_message();
        assert_valid(&msg);

        msg.data.as_mut().unwrap().timestamp = timestamp + 10;
        assert_validation_error(&msg, ValidationError::InvalidHash);

        msg.hash = vec![];
        assert_validation_error(&msg, ValidationError::InvalidHash);

        msg.hash = vec![0; 20];
        assert_validation_error(&msg, ValidationError::InvalidHash);
    }

    #[test]
    fn validates_signature_scheme() {
        let mut msg = valid_message();
        assert_valid(&msg);

        msg.signature_scheme = 0;
        assert_validation_error(&msg, ValidationError::InvalidSignatureScheme);

        msg.signature_scheme = 2;
        assert_validation_error(&msg, ValidationError::InvalidSignatureScheme);
    }

    #[test]
    fn validates_signature() {
        let timestamp = time::farcaster_time();
        let mut msg = valid_message();
        assert_valid(&msg);

        // Change the data so the signature becomes invalid
        msg.data.as_mut().unwrap().timestamp = timestamp + 10;
        msg.hash = calculate_message_hash(&msg.data.as_ref().unwrap().encode_to_vec()); // Ensure hash is valid
        assert_validation_error(&msg, ValidationError::InvalidSignature);

        msg.signature = vec![];
        assert_validation_error(&msg, ValidationError::MissingSignature);

        msg.signature = vec![0; 64];
        assert_validation_error(&msg, ValidationError::InvalidSignature);

        msg = valid_message();
        msg.signer = vec![];

        assert_validation_error(&msg, ValidationError::MissingOrInvalidSigner);

        msg.signer = generate_signer().verifying_key().to_bytes().to_vec();
        assert_validation_error(&msg, ValidationError::InvalidSignature);
    }
    #[test]
    fn validates_timestamp() {
        let block_timestamp = &FarcasterTime::current();
        let msg = messages_factory::casts::create_cast_add(
            1234,
            "test",
            Some(block_timestamp.decr_by(60 * 10).to_u64() as u32),
            None,
        );
        assert_valid(&msg);

        let msg = messages_factory::casts::create_cast_add(
            1234,
            "test",
            Some(block_timestamp.incr_by(60 * 10).to_u64() as u32),
            None,
        );
        assert_valid(&msg);

        let msg = messages_factory::casts::create_cast_add(
            1234,
            "test",
            Some(block_timestamp.incr_by(60 * 11).to_u64() as u32),
            None,
        );

        assert_eq!(
            validate_message(
                &msg,
                FarcasterNetwork::Devnet,
                false,
                block_timestamp,
                EngineVersion::V5,
            ),
            Ok(())
        );

        assert_eq!(
            validate_message(
                &msg,
                FarcasterNetwork::Devnet,
                false,
                block_timestamp,
                EngineVersion::latest(),
            ),
            Err(ValidationError::TimestampTooFarInFuture)
        );
    }

    #[test]
    fn validates_username_userdata() {
        let valid_names = vec![
            "valid-name",
            "valid-name.eth",
            "valid-basename.base.eth",
            "valid-user123",
            "validusername123",
        ];

        let invalid_names = vec![
            (
                "too_long_for_a_ens_name.eth",
                ValidationError::EnsNameExceedsLength("too_long_for_a_ens_name.eth".to_string()),
            ), // Contains space
            (
                "too_long_for_a_base_name.base.eth",
                ValidationError::EnsNameExceedsLength(
                    "too_long_for_a_base_name.base.eth".to_string(),
                ),
            ), // Contains special character
            (
                "invalid_username!",
                ValidationError::FnameExceedsLength("invalid_username!".to_string()),
            ), // Contains special character
        ];
        for name in valid_names {
            let msg = create_user_data_add(
                1,
                proto::UserDataType::Username,
                &name.to_string(),
                None,
                None,
            );
            let result = validate_message(
                &msg,
                FarcasterNetwork::Testnet,
                false,
                &FarcasterTime::current(),
                EngineVersion::latest(),
            );
            assert!(result.is_ok(), "Failed for valid name: {}", name);
        }
        for (name, error) in invalid_names {
            let msg = create_user_data_add(
                1,
                proto::UserDataType::Username,
                &name.to_string(),
                None,
                None,
            );
            let result = validate_message(
                &msg,
                FarcasterNetwork::Testnet,
                false,
                &FarcasterTime::current(),
                EngineVersion::latest(),
            );
            assert!(result.is_err(), "Failed for invalid name: {}", name);
            assert_eq!(result.err().unwrap(), error);
        }
    }

    #[test]
    fn test_username_proof_basenames() {
        let proof_message = messages_factory::username_proof::create_username_proof(
            123,
            UserNameType::UsernameTypeBasename,
            "user.base.eth".to_string(),
            hex::decode("849151d7D0bF1F34b70d5caD5149D28CC2308bf1").unwrap(),
            "signature".to_string(),
            messages_factory::farcaster_time() as u64,
            None,
        );

        // Basenames are supported on the latest version
        let result = validate_message(
            &proof_message,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::latest(),
        );
        assert!(result.is_ok());

        // Message is invalid for versions before basename support was enabled
        let result = validate_message(
            &proof_message,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::V4,
        );
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), ValidationError::UnsupportedFeature);
    }

    #[test]
    fn test_username_proof_ensname_validation() {
        let proof_message = messages_factory::username_proof::create_username_proof(
            123,
            UserNameType::UsernameTypeEnsL1,
            "very_long_invalid_proof.ens".to_string(),
            hex::decode("849151d7D0bF1F34b70d5caD5149D28CC2308bf1").unwrap(),
            "signature".to_string(),
            messages_factory::farcaster_time() as u64,
            None,
        );

        // Message is valid for versions before ens validation was fixed (v4 and below had no validation)
        let result = validate_message(
            &proof_message,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::V4,
        );
        assert!(result.is_ok());

        // Validation fails for versions after ens validation was fixed
        let result = validate_message(
            &proof_message,
            FarcasterNetwork::Testnet,
            false,
            &FarcasterTime::current(),
            EngineVersion::latest(),
        );
        assert!(result.is_err());
        assert_eq!(
            result.err().unwrap(),
            ValidationError::EnsNameDoesntEndWith(
                "very_long_invalid_proof.ens".to_string(),
                ".eth".to_string()
            )
        );
    }

    #[test]
    fn validates_frame_action_body() {
        let url = "example.com".to_string();
        let button_index = 1;
        let msg = create_frame_action(1, url.clone(), button_index, None, None, None, None, None);
        assert_valid(&msg);

        let msg = create_frame_action(1, url.clone(), 6, None, None, None, None, None);
        assert_validation_error(&msg, ValidationError::InvalidButtonIndex);

        let msg = create_frame_action(
            1,
            "".to_string(),
            button_index,
            None,
            None,
            None,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::MissingString);

        let msg = create_frame_action(
            1,
            "a".repeat(1025),
            button_index,
            None,
            None,
            None,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::StringTooLong);

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            None,
            Some("a".repeat(257)),
            None,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::StringTooLong);

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            None,
            None,
            Some("a".repeat(4097)),
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::DataBytesTooLong(2048));

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            None,
            None,
            None,
            Some("a".repeat(257)),
            None,
        );
        assert_validation_error(&msg, ValidationError::StringTooLong);

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            None,
            None,
            None,
            None,
            Some("a".repeat(65)),
        );
        assert_validation_error(&msg, ValidationError::StringTooLong);

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            Some(CastId {
                fid: 1,
                hash: "".as_bytes().to_vec(),
            }),
            None,
            None,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::HashIsMissing);

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            Some(CastId {
                fid: 0,
                hash: blake3_20("abc".as_bytes()),
            }),
            None,
            None,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::FidIsMissing);

        let msg = create_frame_action(
            1,
            url.clone(),
            button_index,
            Some(CastId {
                fid: 1,
                hash: blake3_20("abc".as_bytes()),
            }),
            None,
            None,
            None,
            None,
        );
        assert_valid(&msg);
    }

    #[test]
    fn test_validate_caip19_format() {
        use crate::core::validations::message::validate_caip19_format;

        // Valid CAIP-19 formats
        // Empty string is valid (for unsetting)
        assert!(validate_caip19_format(&"".to_string()).is_ok());
        // ETH
        assert!(validate_caip19_format(&"eip155:1/slip44:60".to_string()).is_ok());
        //SOL
        assert!(validate_caip19_format(
            &"solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp/slip44:501".to_string()
        )
        .is_ok());
        // Mainnet WETH (ERC-20)
        assert!(validate_caip19_format(
            &"eip155:1/erc20:0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2".to_string()
        )
        .is_ok());

        // Base USDC
        assert!(validate_caip19_format(
            &"eip155:8453/erc20:0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913".to_string()
        )
        .is_ok());
        // Solana USDC (SPL)
        assert!(validate_caip19_format(&"solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp/token:EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string()).is_ok());

        // Invalid CAIP-19 formats
        // Missing chain_id
        assert!(validate_caip19_format(
            &"/erc20:0x6b175474e89094c44da98b954eedeac495271d0f".to_string()
        )
        .is_err());
        // Missing asset namespace
        assert!(validate_caip19_format(
            &"eip155:1/:0x6b175474e89094c44da98b954eedeac495271d0f".to_string()
        )
        .is_err());
        // Missing asset reference
        assert!(validate_caip19_format(&"eip155:1/erc20:".to_string()).is_err());
        // Invalid chain_id format (missing reference)
        assert!(validate_caip19_format(&"eip155/erc20:0x123".to_string()).is_err());
        // Too many slashes
        assert!(validate_caip19_format(&"eip155:1/erc721:0x123/456/789".to_string()).is_err());
        // Empty token_id
        assert!(validate_caip19_format(&"eip155:1/erc721:0x123/".to_string()).is_err());

        // Too long
        let long_caip19 = format!("eip155:1/erc20:0x123/{}", "a".repeat(250));
        assert!(validate_caip19_format(&long_caip19).is_err());
    }

    #[test]
    fn test_validate_lend_storage_body() {
        // Valid storage lend messages
        let msg = create_storage_lend(
            1234, // from_fid
            5678, // to_fid
            100,  // units
            proto::StorageUnitType::UnitTypeLegacy,
            None,
            None,
        );
        assert_valid(&msg);

        let msg = create_storage_lend(
            1234,
            5678,
            5000, // max units
            proto::StorageUnitType::UnitType2024,
            None,
            None,
        );
        assert_valid(&msg);

        let msg = create_storage_lend(
            1234,
            5678,
            1,
            proto::StorageUnitType::UnitType2025,
            None,
            None,
        );
        assert_valid(&msg);

        // Invalid unit type (> 2)
        let mut msg = create_storage_lend(
            1234,
            5678,
            100,
            proto::StorageUnitType::UnitTypeLegacy,
            None,
            None,
        );
        if let Some(proto::message_data::Body::LendStorageBody(ref mut lend_storage_body)) =
            msg.data.as_mut().unwrap().body.as_mut()
        {
            lend_storage_body.unit_type = 3; // Invalid unit type
        }
        assert_mutated_invalid(&mut msg, ValidationError::InvalidStorageUnitType);

        // Exceeded max storage units (> 5000)
        let msg = create_storage_lend(
            1234,
            5678,
            5001, // exceeds max
            proto::StorageUnitType::UnitTypeLegacy,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::ExceededMaxStorageUnits);
    }

    #[test]
    fn test_storage_lend_timestamp_too_far_in_past() {
        let current_time = FarcasterTime::current();

        let msg = create_storage_lend(
            1234, // from_fid
            5678, // to_fid
            100,  // units
            proto::StorageUnitType::UnitTypeLegacy,
            Some((current_time.decr_by(60 * 20).to_u64()) as u32), // Set timestamp to 20 minutes ago
            None,
        );

        assert_validation_error(&msg, ValidationError::TimestampTooFarInThePast);
    }

    #[test]
    fn test_username_proof_max_message_size() {
        let long_name = "a".repeat(20000); // Much larger than MAX_DATA_BYTES_FOR_USERNAME_PROOF (16384)
        let proof_message = messages_factory::username_proof::create_username_proof(
            123,
            UserNameType::UsernameTypeEnsL1,
            long_name,
            hex::decode("849151d7D0bF1F34b70d5caD5149D28CC2308bf1").unwrap(),
            "signature".to_string(),
            messages_factory::farcaster_time() as u64,
            None,
        );
        assert_validation_error(&proof_message, ValidationError::DataBytesTooLong(16384));

        // Create a valid username proof that's within the limit
        let valid_name = "valid.eth".to_string();
        let valid_proof_message = messages_factory::username_proof::create_username_proof(
            123,
            UserNameType::UsernameTypeEnsL1,
            valid_name,
            hex::decode("849151d7D0bF1F34b70d5caD5149D28CC2308bf1").unwrap(),
            "signature".to_string(),
            messages_factory::farcaster_time() as u64,
            None,
        );
        assert_valid(&valid_proof_message);
    }

    #[test]
    fn test_live_at_user_data_validation() {
        for value in ["", "x", "http://example.com/live", "opaque-presence-token"] {
            let msg = create_user_data_add(
                1234,
                proto::UserDataType::LiveAt,
                &value.to_string(),
                None,
                None,
            );
            assert_valid(&msg);
        }

        let boundary_value = "a".repeat(256);
        let msg = create_user_data_add(
            1234,
            proto::UserDataType::LiveAt,
            &boundary_value,
            None,
            None,
        );
        assert_valid(&msg);

        let too_long_value = "a".repeat(257);
        let msg = create_user_data_add(
            1234,
            proto::UserDataType::LiveAt,
            &too_long_value,
            None,
            None,
        );
        assert_validation_error(&msg, ValidationError::UrlValueTooLong);
    }

    #[test]
    fn test_live_at_user_data_requires_activation() {
        let msg = create_user_data_add(
            1234,
            proto::UserDataType::LiveAt,
            &"https://example.com/live".to_string(),
            None,
            None,
        );
        assert_eq!(
            validate_with_version(&msg, EngineVersion::V16).unwrap_err(),
            ValidationError::UnsupportedFeature
        );
        assert!(validate_with_version(&msg, EngineVersion::V17).is_ok());
    }

    fn validate_as(
        msg: &proto::Message,
        is_pro_user: bool,
        version: EngineVersion,
    ) -> Result<(), ValidationError> {
        validate_message(
            msg,
            FarcasterNetwork::Testnet,
            is_pro_user,
            &FarcasterTime::current(),
            version,
        )
    }

    /// Pins both sides of the `UngateProMessageVariants` boundary for banners. Below it, only Pro
    /// can set one, so pre-V21 history replays identically; at and above it, anyone can.
    #[test]
    fn banners_are_open_to_everyone_from_v21() {
        let banner = create_user_data_add(
            1234,
            proto::UserDataType::Banner,
            &"https://example.com/banner.png".to_string(),
            None,
            None,
        );
        assert_eq!(
            validate_as(&banner, false, EngineVersion::V20),
            Err(ValidationError::ProUserFeature)
        );
        assert!(validate_as(&banner, true, EngineVersion::V20).is_ok());
        for version in [EngineVersion::V21, EngineVersion::latest()] {
            assert!(validate_as(&banner, false, version).is_ok());
            assert!(validate_as(&banner, true, version).is_ok());
        }

        let too_long = create_user_data_add(
            1234,
            proto::UserDataType::Banner,
            &"a".repeat(257),
            None,
            None,
        );
        assert_eq!(
            validate_as(&too_long, false, EngineVersion::V21),
            Err(ValidationError::BannerValueTooLong)
        );
    }

    /// A 10k cast does not fit in the default 2 KiB data ceiling, so the 16 KiB ceiling has to open
    /// at the same boundary as the cast type or the ungate is useless. Below V21 a non-Pro 10k cast
    /// is rejected on size before the cast type is even checked.
    #[test]
    fn ten_k_cast_data_ceiling_is_open_to_everyone_from_v21() {
        let ten_k_cast = messages_factory::casts::create_cast_add_rich(
            1234,
            &"a".repeat(9_999),
            Some(proto::CastType::TenKCast),
            vec![],
            None,
            vec![],
            None,
            None,
        );
        assert_eq!(
            validate_as(&ten_k_cast, false, EngineVersion::V20),
            Err(ValidationError::DataBytesTooLong(2048))
        );
        assert!(validate_as(&ten_k_cast, true, EngineVersion::V20).is_ok());
        for version in [EngineVersion::V21, EngineVersion::latest()] {
            assert!(validate_as(&ten_k_cast, false, version).is_ok());
            assert!(validate_as(&ten_k_cast, true, version).is_ok());
        }

        // The ceiling only applies to casts: other message types keep the default.
        let oversized_bio = create_user_data_add(
            1234,
            proto::UserDataType::Bio,
            &"a".repeat(4_000),
            None,
            None,
        );
        assert_eq!(
            validate_as(&oversized_bio, false, EngineVersion::V21),
            Err(ValidationError::DataBytesTooLong(2048))
        );
    }

    fn cast_with_body_suffix(
        format_version: u32,
        chain: Option<proto::ChainCast>,
        extra: &[u8],
    ) -> proto::Message {
        messages_factory::casts::create_cast_add_with_body_suffix(
            1234,
            format_version,
            chain,
            extra,
            None,
            &generate_signer(),
        )
    }

    /// Pins the `ChainedCasts` boundary. Below it a node accepts exactly what v0.14.3 accepted,
    /// which skipped fields 9 and 10 as unknown; at and above it, `chain` is validated and any
    /// `format_version` is valid.
    #[test]
    fn chain_and_format_version_activate_at_v22() {
        let root = |fid, hash_len| {
            Some(CastId {
                fid,
                hash: vec![1; hash_len],
            })
        };
        let chain = |root, index, count| Some(proto::ChainCast { root, index, count });
        let part = chain(root(1234, 20), 1, 3);

        // The first cast, a part, a part of a growing chain, and the last index the cap allows.
        for (format_version, valid) in [
            (1, chain(None, 0, 3)),
            (u32::MAX, part.clone()),
            (1, chain(root(1234, 20), 7, 0)),
            (1, chain(root(1234, 20), 99, 100)),
        ] {
            let msg = cast_with_body_suffix(format_version, valid, &[]);
            for version in [
                EngineVersion::V21,
                EngineVersion::V22,
                EngineVersion::latest(),
            ] {
                assert!(validate_with_version(&msg, version).is_ok());
            }
        }

        // Each rule, broken once: accepted below the boundary, rejected with its error from V22.
        for (bad, error) in [
            (
                chain(root(1234, 20), 3, 3),
                ValidationError::ChainIndexOutOfRange,
            ),
            (
                chain(root(1234, 20), 100, 0),
                ValidationError::ChainIndexOutOfRange,
            ),
            (chain(None, 0, 101), ValidationError::ChainIndexOutOfRange),
            (
                chain(root(1234, 20), 0, 3),
                ValidationError::ChainRootInvalid,
            ),
            (chain(None, 1, 3), ValidationError::ChainRootInvalid),
            (
                chain(root(5678, 20), 1, 3),
                ValidationError::ChainRootInvalid,
            ),
            (chain(root(0, 20), 1, 3), ValidationError::FidIsMissing),
            (chain(root(1234, 19), 1, 3), ValidationError::HashIsMissing),
            // The root is checked as a `CastId` before its fid is compared.
            (chain(root(5678, 19), 1, 3), ValidationError::HashIsMissing),
        ] {
            let msg = cast_with_body_suffix(1, bad, &[]);
            assert!(validate_with_version(&msg, EngineVersion::V21).is_ok());
            assert_eq!(validate_with_version(&msg, EngineVersion::V22), Err(error));
        }

        // Field 9 as bytes, and field 10 as a varint.
        for bad_field in [&[0x4a, 0x02, 0xff, 0xff][..], &[0x50, 0x01]] {
            let msg = cast_with_body_suffix(0, None, bad_field);
            assert!(validate_with_version(&msg, EngineVersion::V21).is_ok());
            assert_eq!(
                validate_with_version(&msg, EngineVersion::V22),
                Err(ValidationError::InvalidData)
            );
        }

        // Sent in `data` alone, v0.14.3 hashes `data` without the added fields: a signed one fails
        // the hash, and an unsigned one is ignored. From V22 the hash covers them.
        for (format_version, added) in [(1, None), (0, part)] {
            let mut signed = cast_with_body_suffix(format_version, added.clone(), &[]);
            signed.data = Some(
                proto::MessageData::decode(signed.data_bytes.take().unwrap().as_slice()).unwrap(),
            );
            assert_eq!(
                validate_with_version(&signed, EngineVersion::V21),
                Err(ValidationError::InvalidHash)
            );
            assert!(validate_with_version(&signed, EngineVersion::V22).is_ok());

            let mut unsigned = messages_factory::casts::create_cast_add(1234, "part", None, None);
            if let Some(proto::message_data::Body::CastAddBody(body)) =
                &mut unsigned.data.as_mut().unwrap().body
            {
                body.format_version = format_version;
                body.chain = added;
            }
            assert!(validate_with_version(&unsigned, EngineVersion::V21).is_ok());
            assert_eq!(
                validate_with_version(&unsigned, EngineVersion::V22),
                Err(ValidationError::InvalidHash)
            );
        }
    }

    #[test]
    fn test_channel_bodies_validate_stateless_fields() {
        use proto::message_data::Body;
        use proto::{ChannelMemberAction, ChannelModerateAction, MessageType};

        for (message_type, body) in messages_factory::channels::all_message_bodies() {
            let message =
                messages_factory::create_message_with_data(1234, message_type, body, None, None);
            assert_valid(&message);
        }

        let invalid = |reason: &str| {
            ValidationError::HubError(crate::core::error::HubError::validation_failure(reason))
        };

        let mut member = messages_factory::create_message_with_data(
            1234,
            MessageType::ChannelMember,
            Body::ChannelMemberBody(proto::ChannelMemberBody {
                channel_id: vec![1; 32],
                fid: 0,
                action: ChannelMemberAction::AddMember as i32,
            }),
            None,
            None,
        );
        assert_mutated_invalid(
            &mut member,
            invalid("channel member fid must fit in a non-zero u32"),
        );

        if let Some(Body::ChannelMemberBody(body)) =
            member.data.as_mut().and_then(|data| data.body.as_mut())
        {
            body.fid = 99;
            body.action = ChannelMemberAction::None as i32;
        }
        assert_mutated_invalid(&mut member, invalid("invalid channel member action"));

        let mut pin = messages_factory::create_message_with_data(
            1234,
            MessageType::ChannelPin,
            Body::ChannelPinBody(proto::ChannelPinBody {
                channel_id: vec![1; 32],
                cast_hash: vec![2; 19],
            }),
            None,
            None,
        );
        assert_mutated_invalid(
            &mut pin,
            invalid("channel pin cast hash must be empty or 20 bytes"),
        );

        let mut moderate = messages_factory::create_message_with_data(
            1234,
            MessageType::ChannelModerate,
            Body::ChannelModerateBody(proto::ChannelModerateBody {
                channel_id: vec![1; 31],
                cast_hash: vec![2; 20],
                action: ChannelModerateAction::Hide as i32,
            }),
            None,
            None,
        );
        assert_mutated_invalid(&mut moderate, invalid("channel id must be 32 bytes"));

        if let Some(Body::ChannelModerateBody(body)) =
            moderate.data.as_mut().and_then(|data| data.body.as_mut())
        {
            body.channel_id = vec![1; 32];
            body.action = ChannelModerateAction::None as i32;
        }
        assert_mutated_invalid(&mut moderate, invalid("invalid channel moderate action"));
    }
}

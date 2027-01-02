use crate::core::util::FarcasterTime;
use crate::core::validations::error::ValidationError;
use crate::core::validations::validate_cast_id;
use crate::proto::{
    self, FarcasterNetwork, FrameActionBody, MessageType, StorageUnitType, UserDataBody,
    UserDataType, UserNameType,
};
use crate::storage::store::account::{
    decode_message_data, drop_unknown_data_fields, CHANNEL_ID_LENGTH,
    CHANNEL_MODERATE_CAST_HASH_LENGTH,
};
use crate::storage::util::{blake3_20, bytes_compare};

use super::{cast, key, link, reaction, verification};
use crate::version::version::{EngineVersion, ProtocolFeature};
use alloy_primitives::hex::FromHex;
use alloy_primitives::Address;
use ed25519_dalek::{Signature, VerifyingKey};
use fancy_regex::Regex;
use prost::Message;
use std::sync::LazyLock;

const MAX_DATA_BYTES: usize = 2048;
const MAX_DATA_BYTES_FOR_10K_CAST: usize = 16_384;
const MAX_DATA_BYTES_FOR_LINK_COMPACT: usize = 65536;
const MAX_DATA_BYTES_FOR_USERNAME_PROOF: usize = 16_384;
const EMBEDS_V1_CUTOFF: u32 = 73612800;
const TWITTER_USERNAME_REGEX: &str = "^[a-z0-9_]{0,15}$";
const FNAME_REGEX: &str = "^[a-z0-9][a-z0-9-]{0,15}$";
const GITHUB_USERNAME_REGEX: &str = "^[a-zA-Z\\d](?:[a-zA-Z\\d]|-(?!-)){0,38}$";

static FNAME_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(FNAME_REGEX).unwrap());
static TWITTER_USERNAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(TWITTER_USERNAME_REGEX).unwrap());
static GITHUB_USERNAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(GITHUB_USERNAME_REGEX).unwrap());
static GEO_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^geo:(-?\d{1,2}\.\d{2}),(-?\d{1,3}\.\d{2})$").unwrap());

/** Number of seconds (10 minutes) that is appropriate for clock skew */
const ALLOWED_CLOCK_SKEW_SECONDS: u64 = 10 * 60;

pub fn validate_message_type(message_type: i32) -> Result<(), ValidationError> {
    MessageType::try_from(message_type)
        .map_or_else(|_| Err(ValidationError::InvalidMessageType), |_| Ok(()))
}

/// The body must be the one that the message type names. Stores and scope checks read the type,
/// while body validation reads the body, so both must describe the same operation.
pub fn validate_body_matches_type(data: &proto::MessageData) -> Result<(), ValidationError> {
    use proto::message_data::Body;

    let message_type =
        MessageType::try_from(data.r#type).map_err(|_| ValidationError::InvalidMessageType)?;
    let matches = match message_type {
        MessageType::None => false,
        MessageType::CastAdd => matches!(data.body, Some(Body::CastAddBody(_))),
        MessageType::CastRemove => matches!(data.body, Some(Body::CastRemoveBody(_))),
        MessageType::ReactionAdd | MessageType::ReactionRemove => {
            matches!(data.body, Some(Body::ReactionBody(_)))
        }
        MessageType::LinkAdd | MessageType::LinkRemove => {
            matches!(data.body, Some(Body::LinkBody(_)))
        }
        MessageType::LinkCompactState => {
            matches!(data.body, Some(Body::LinkCompactStateBody(_)))
        }
        MessageType::VerificationAddEthAddress => {
            matches!(data.body, Some(Body::VerificationAddAddressBody(_)))
        }
        MessageType::VerificationRemove => {
            matches!(data.body, Some(Body::VerificationRemoveBody(_)))
        }
        MessageType::UserDataAdd => matches!(data.body, Some(Body::UserDataBody(_))),
        MessageType::UsernameProof => matches!(data.body, Some(Body::UsernameProofBody(_))),
        MessageType::FrameAction => matches!(data.body, Some(Body::FrameActionBody(_))),
        MessageType::LendStorage => matches!(data.body, Some(Body::LendStorageBody(_))),
        MessageType::KeyAdd => matches!(data.body, Some(Body::KeyAddBody(_))),
        MessageType::KeyRemove => matches!(data.body, Some(Body::KeyRemoveBody(_))),
        MessageType::ChannelUpdate => matches!(data.body, Some(Body::ChannelUpdateBody(_))),
        MessageType::ChannelMember => matches!(data.body, Some(Body::ChannelMemberBody(_))),
        MessageType::ChannelPin => matches!(data.body, Some(Body::ChannelPinBody(_))),
        MessageType::ChannelModerate => matches!(data.body, Some(Body::ChannelModerateBody(_))),
    };
    if matches {
        Ok(())
    } else {
        Err(ValidationError::InvalidMessageType)
    }
}

fn validate_bytes_as_string(
    byte_array: &Vec<u8>,
    max_length: u64,
    required: bool,
) -> Result<(), ValidationError> {
    if required && byte_array.is_empty() {
        return Err(ValidationError::MissingString);
    }
    if byte_array.len() as u64 > max_length {
        return Err(ValidationError::StringTooLong);
    }
    Ok(())
}

fn validate_frame_action_body(body: &FrameActionBody) -> Result<(), ValidationError> {
    // url and buttonId are required and must not exceed the length limits. cast id is optional
    if body.button_index > 5 {
        return Err(ValidationError::InvalidButtonIndex);
    }

    validate_bytes_as_string(&body.url, 1024, true)?;

    validate_bytes_as_string(&body.input_text, 256, false)?;

    validate_bytes_as_string(&body.state, 4096, false)?;

    validate_bytes_as_string(&body.transaction_id, 256, false)?;

    validate_bytes_as_string(&body.address, 64, false)?;

    if let Some(cast_id) = &body.cast_id {
        validate_cast_id(cast_id)?;
    }

    Ok(())
}

pub fn validate_timestamp(
    message_timestamp: u32,
    block_timestamp: &FarcasterTime,
    engine_version: EngineVersion,
) -> Result<(), ValidationError> {
    if engine_version.is_enabled(ProtocolFeature::FutureTimestampValidation) {
        // Using checked_sub to manage message timestamps from the past correctly. The times are all represented as uints so with regular subtraction this code will panic on underflow.
        if let Some(difference) = (message_timestamp as u64).checked_sub(block_timestamp.to_u64()) {
            if difference > ALLOWED_CLOCK_SKEW_SECONDS {
                return Err(ValidationError::TimestampTooFarInFuture);
            }
        }
    }
    Ok(())
}

pub fn validate_message(
    message: &proto::Message,
    current_network: proto::FarcasterNetwork,
    is_pro_user: bool,
    block_timestamp: &FarcasterTime,
    version: EngineVersion,
) -> Result<(), ValidationError> {
    let data_bytes;
    let mut message_data;
    if message.data_bytes.is_some() {
        data_bytes = message.data_bytes.as_ref().unwrap().clone();
        if data_bytes.is_empty() {
            return Err(ValidationError::MissingData);
        }
        match decode_message_data(message.data_bytes.as_ref().unwrap(), Some(version)) {
            Ok(data) => {
                message_data = data.clone();
            }
            Err(_) => {
                return Err(ValidationError::InvalidData);
            }
        }
    } else {
        if message.data.is_none() {
            return Err(ValidationError::MissingData);
        }
        message_data = message.data.as_ref().unwrap().clone();
        // Older nodes skip added fields as unknown, so they size and hash `data` without them.
        drop_unknown_data_fields(&mut message_data, version);
        data_bytes = message_data.encode_to_vec();
    }

    let max_data_size =
        if version.is_enabled(crate::version::version::ProtocolFeature::MessageLengthCheckFix) {
            if message_data.r#type() == MessageType::LinkCompactState {
                MAX_DATA_BYTES_FOR_LINK_COMPACT
            } else if message_data.r#type() == MessageType::CastAdd
                && (is_pro_user || version.is_enabled(ProtocolFeature::UngateProMessageVariants))
            {
                MAX_DATA_BYTES_FOR_10K_CAST
            } else if message_data.r#type() == MessageType::UsernameProof
                && version.is_enabled(ProtocolFeature::IncreaseUsernameProofSizeLimit)
            {
                MAX_DATA_BYTES_FOR_USERNAME_PROOF
            } else {
                MAX_DATA_BYTES
            }
        } else {
            MAX_DATA_BYTES
        };

    if data_bytes.len() > max_data_size {
        return Err(ValidationError::DataBytesTooLong(max_data_size as u64));
    }

    let network = FarcasterNetwork::try_from(message_data.network)
        .or_else(|_| Err(ValidationError::InvalidNetwork))?;

    if network == FarcasterNetwork::None {
        return Err(ValidationError::InvalidNetwork);
    }
    // Only allow mainnet messages on mainnet. On testnet and devnet, allow all messages.
    if current_network == FarcasterNetwork::Mainnet {
        if network != FarcasterNetwork::Mainnet {
            return Err(ValidationError::InvalidNetwork);
        }
    }

    if version.is_enabled(ProtocolFeature::MessageTypeMatchesBody) {
        validate_body_matches_type(&message_data)?;
        // The merge reads `data`, which a block can carry next to different `data_bytes`.
        if let Some(data) = &message.data {
            validate_body_matches_type(data)?;
        }
    }

    validate_message_hash(message.hash_scheme, &data_bytes, &message.hash)?;
    validate_signature(
        message.signature_scheme,
        &message.hash,
        &message.signature,
        &message.signer,
    )?;
    validate_timestamp(message_data.timestamp, block_timestamp, version)?;

    match &message_data.body {
        Some(proto::message_data::Body::UserDataBody(user_data)) => {
            validate_user_data_add_body(user_data, is_pro_user, version)?;
        }
        Some(proto::message_data::Body::UsernameProofBody(proof)) => {
            match UserNameType::try_from(proof.r#type) {
                Ok(UserNameType::UsernameTypeEnsL1) => {
                    if version.is_enabled(ProtocolFeature::EnsValidation) {
                        let name = &std::str::from_utf8(&proof.name)
                            .map_err(|_| ValidationError::InvalidData)?
                            .to_string();
                        validate_ens_name(name)?;
                    }
                }
                Ok(UserNameType::UsernameTypeBasename) => {
                    if version.is_enabled(ProtocolFeature::Basenames) {
                        let name = &std::str::from_utf8(&proof.name)
                            .map_err(|_| ValidationError::InvalidData)?
                            .to_string();
                        validate_base_name(name)?;
                    } else {
                        return Err(ValidationError::UnsupportedFeature);
                    }
                }
                _ => return Err(ValidationError::InvalidUsernameType),
            }
        }
        Some(proto::message_data::Body::VerificationAddAddressBody(add)) => {
            verification::validate_add_address(&add, message_data.fid, network)?;
        }
        Some(proto::message_data::Body::LinkCompactStateBody(link_compact_state_body)) => {
            link::validate_link_compact_state_body(&link_compact_state_body)?;
        }
        Some(proto::message_data::Body::CastAddBody(cast_add_body)) => {
            cast::validate_cast_add_body(
                &cast_add_body,
                message_data.timestamp < EMBEDS_V1_CUTOFF,
                is_pro_user,
                version,
            )?;
            if let Some(chain) = &cast_add_body.chain {
                if version.is_enabled(ProtocolFeature::ChainedCasts) {
                    cast::validate_chain(chain, message_data.fid)?;
                }
            }
        }
        Some(proto::message_data::Body::CastRemoveBody(cast_remove_body)) => {
            cast::validate_cast_remove_body(&cast_remove_body)?;
        }
        Some(proto::message_data::Body::ReactionBody(reaction_body)) => {
            reaction::validate_reaction_body(&reaction_body)?;
        }
        Some(proto::message_data::Body::LinkBody(link_body)) => {
            link::validate_link_body(&link_body)?;
        }
        Some(proto::message_data::Body::VerificationRemoveBody(remove_body)) => {
            verification::validate_remove_address(&remove_body)?;
        }
        Some(proto::message_data::Body::FrameActionBody(frame_action_body)) => {
            validate_frame_action_body(&frame_action_body)?;
        }
        Some(proto::message_data::Body::LendStorageBody(lend_storage_body)) => {
            // We have this backdating check for storage lends because we prune out removes eagerly and don't want people to reconcile old storage lends successfully.
            if message_data.timestamp < block_timestamp.decr_by(60 * 10).to_u64() as u32 {
                return Err(ValidationError::TimestampTooFarInThePast);
            }
            validate_lend_storage_body(&lend_storage_body)?;
        }
        Some(proto::message_data::Body::KeyAddBody(key_add_body)) => {
            key::validate_key_add_body(&key_add_body)?;
        }
        Some(proto::message_data::Body::KeyRemoveBody(key_remove_body)) => {
            key::validate_key_remove_body(&key_remove_body)?;
        }
        // Channel bodies become statelessly admissible only with ChannelMessages. BlockEngine
        // independently retains the consensus-critical width and state-aware authority checks.
        Some(proto::message_data::Body::ChannelUpdateBody(body)) => {
            if !version.is_enabled(ProtocolFeature::ChannelMessages) {
                return Err(ValidationError::InvalidMessageType);
            }
            validate_channel_update_body(&body)?;
        }
        Some(proto::message_data::Body::ChannelMemberBody(body)) => {
            if !version.is_enabled(ProtocolFeature::ChannelMessages) {
                return Err(ValidationError::InvalidMessageType);
            }
            validate_channel_member_body(&body)?;
        }
        Some(proto::message_data::Body::ChannelPinBody(body)) => {
            if !version.is_enabled(ProtocolFeature::ChannelMessages) {
                return Err(ValidationError::InvalidMessageType);
            }
            validate_channel_pin_body(&body)?;
        }
        Some(proto::message_data::Body::ChannelModerateBody(body)) => {
            if !version.is_enabled(ProtocolFeature::ChannelMessages) {
                return Err(ValidationError::InvalidMessageType);
            }
            validate_channel_moderate_body(&body)?;
        }
        None => {}
    }

    Ok(())
}

fn invalid_channel(reason: &str) -> ValidationError {
    ValidationError::HubError(crate::core::error::HubError::validation_failure(reason))
}

fn validate_channel_id(channel_id: &[u8]) -> Result<(), ValidationError> {
    if channel_id.len() != CHANNEL_ID_LENGTH {
        return Err(invalid_channel("channel id must be 32 bytes"));
    }
    Ok(())
}

fn validate_channel_update_body(body: &proto::ChannelUpdateBody) -> Result<(), ValidationError> {
    validate_channel_id(&body.channel_id)?;
    if body
        .casting_mode
        .is_some_and(|mode| proto::CastingMode::try_from(mode).is_err())
    {
        return Err(invalid_channel("invalid channel casting mode"));
    }
    if body
        .membership_mode
        .is_some_and(|mode| proto::MembershipMode::try_from(mode).is_err())
    {
        return Err(invalid_channel("invalid channel membership mode"));
    }
    Ok(())
}

fn validate_channel_member_body(body: &proto::ChannelMemberBody) -> Result<(), ValidationError> {
    validate_channel_id(&body.channel_id)?;
    if body.fid == 0 || u32::try_from(body.fid).is_err() {
        return Err(invalid_channel(
            "channel member fid must fit in a non-zero u32",
        ));
    }
    let action = proto::ChannelMemberAction::try_from(body.action)
        .map_err(|_| invalid_channel("invalid channel member action"))?;
    if action == proto::ChannelMemberAction::None {
        return Err(invalid_channel("invalid channel member action"));
    }
    Ok(())
}

fn validate_channel_pin_body(body: &proto::ChannelPinBody) -> Result<(), ValidationError> {
    validate_channel_id(&body.channel_id)?;
    if !body.cast_hash.is_empty() && body.cast_hash.len() != CHANNEL_MODERATE_CAST_HASH_LENGTH {
        return Err(invalid_channel(
            "channel pin cast hash must be empty or 20 bytes",
        ));
    }
    Ok(())
}

fn validate_channel_moderate_body(
    body: &proto::ChannelModerateBody,
) -> Result<(), ValidationError> {
    validate_channel_id(&body.channel_id)?;
    if body.cast_hash.len() != CHANNEL_MODERATE_CAST_HASH_LENGTH {
        return Err(invalid_channel(
            "channel moderate cast hash must be 20 bytes",
        ));
    }
    let action = proto::ChannelModerateAction::try_from(body.action)
        .map_err(|_| invalid_channel("invalid channel moderate action"))?;
    if action == proto::ChannelModerateAction::None {
        return Err(invalid_channel("invalid channel moderate action"));
    }
    Ok(())
}

fn validate_lend_storage_body(
    lend_storage_body: &proto::LendStorageBody,
) -> Result<(), ValidationError> {
    StorageUnitType::try_from(lend_storage_body.unit_type)
        .map_err(|_| ValidationError::InvalidStorageUnitType)?;

    // This is $1,000 worth of storage units and provides more storage than anybody would currently use.
    if lend_storage_body.num_units > 5000 {
        return Err(ValidationError::ExceededMaxStorageUnits);
    }

    Ok(())
}

fn validate_signature(
    signature_scheme: i32,
    data_bytes: &Vec<u8>,
    signature: &Vec<u8>,
    signer: &Vec<u8>,
) -> Result<(), ValidationError> {
    if signature_scheme != proto::SignatureScheme::Ed25519 as i32 {
        return Err(ValidationError::InvalidSignatureScheme);
    }

    if signature.is_empty() {
        return Err(ValidationError::MissingSignature);
    }

    let sig = Signature::from_slice(signature).map_err(|_| ValidationError::InvalidSignature)?;
    let public_key = VerifyingKey::try_from(signer.as_slice())
        .map_err(|_| ValidationError::MissingOrInvalidSigner)?;

    public_key
        .verify_strict(data_bytes.as_slice(), &sig)
        .map_err(|_| ValidationError::InvalidSignature)?;

    Ok(())
}

pub fn validate_message_hash(
    hash_scheme: i32,
    data_bytes: &Vec<u8>,
    hash: &Vec<u8>,
) -> Result<(), ValidationError> {
    if hash_scheme != proto::HashScheme::Blake3 as i32 {
        return Err(ValidationError::InvalidHashScheme);
    }

    if data_bytes.is_empty() {
        return Err(ValidationError::MissingData);
    }

    let result = blake3_20(data_bytes);
    if bytes_compare(&result, hash) != 0 {
        return Err(ValidationError::InvalidHash);
    }
    Ok(())
}

pub fn validate_fname(input: &String) -> Result<(), ValidationError> {
    if input.is_empty() {
        return Err(ValidationError::FnameIsMissing);
    }

    // FNAME_MAX_LENGTH - ".eth".length
    if input.len() > 16 {
        return Err(ValidationError::FnameExceedsLength(input.clone()));
    }

    if !FNAME_RE
        .is_match(&input)
        .map_err(|_| ValidationError::InvalidData)?
    {
        return Err(ValidationError::FnameDoesntMatch(
            input.clone(),
            FNAME_REGEX.to_string(),
        ));
    }

    Ok(())
}

pub fn validate_ens_name(input: &String) -> Result<(), ValidationError> {
    if !input.ends_with(".eth") {
        return Err(ValidationError::EnsNameDoesntEndWith(
            input.clone(),
            ".eth".to_string(),
        ));
    }

    let name_parts: Vec<&str> = input.split('.').collect();

    if name_parts.len() > 2 {
        return Err(ValidationError::EnsNameUnsupportedSubdomain(input.clone()));
    }

    if name_parts.len() != 2 || name_parts[0].is_empty() {
        return Err(ValidationError::EnsNameNotValid(input.clone()));
    }

    if input.len() > 20 {
        return Err(ValidationError::EnsNameExceedsLength(input.clone()));
    }

    if !FNAME_RE
        .is_match(name_parts[0])
        .map_err(|_| ValidationError::InvalidData)?
    {
        return Err(ValidationError::EnsNameDoesntMatch(
            input.clone(),
            FNAME_REGEX.to_string(),
        ));
    }

    Ok(())
}

pub fn validate_base_name(input: &String) -> Result<(), ValidationError> {
    if !input.ends_with(".base.eth") {
        return Err(ValidationError::EnsNameDoesntEndWith(
            input.clone(),
            ".base.eth".to_string(),
        ));
    }

    let name_parts: Vec<&str> = input.split('.').collect();
    if name_parts.len() != 3 || name_parts[0].is_empty() {
        return Err(ValidationError::InvalidData);
    }

    if input.len() > 25 {
        // 16 for fname + 9 for ".base.eth"
        return Err(ValidationError::EnsNameExceedsLength(input.clone()));
    }

    if !FNAME_RE
        .is_match(&name_parts[0])
        .map_err(|_| ValidationError::InvalidData)?
    {
        return Err(ValidationError::EnsNameDoesntMatch(
            input.clone(),
            FNAME_REGEX.to_string(),
        ));
    }

    Ok(())
}

pub fn validate_twitter_username(input: &String) -> Result<(), ValidationError> {
    if input.len() > 15 {
        return Err(ValidationError::UsernameExceedsLength(input.clone(), 15));
    }

    if !TWITTER_USERNAME_RE
        .is_match(&input)
        .map_err(|_| ValidationError::InvalidData)?
    {
        return Err(ValidationError::UsernameDoesntMatch(
            input.clone(),
            TWITTER_USERNAME_REGEX.to_string(),
        ));
    }

    Ok(())
}

pub fn validate_github_username(input: &String) -> Result<(), ValidationError> {
    if input.len() > 38 {
        return Err(ValidationError::UsernameExceedsLength(input.clone(), 38));
    }

    if !GITHUB_USERNAME_RE
        .is_match(&input)
        .map_err(|_| ValidationError::InvalidData)?
    {
        return Err(ValidationError::UsernameDoesntMatch(
            input.clone(),
            GITHUB_USERNAME_REGEX.to_string(),
        ));
    }

    Ok(())
}

fn validate_number(value: &str) -> Result<f64, ValidationError> {
    return value
        .parse::<f64>()
        .map_err(|_| ValidationError::InvalidLocationString);
}

fn validate_latitude(value: &str) -> Result<(), ValidationError> {
    let number = validate_number(value)?;

    if number < -90.0 || number > 90.0 {
        return Err(ValidationError::LatitudeOutOfRange);
    }

    Ok(())
}

fn validate_longitude(value: &str) -> Result<(), ValidationError> {
    let number = validate_number(value)?;

    if number < -180.0 || number > 180.0 {
        return Err(ValidationError::LongitudeOutOfRange);
    }

    Ok(())
}

pub fn validate_user_data_primary_address_ethereum(input: &String) -> Result<(), ValidationError> {
    // Empty string is allowed for unsetting the primary address
    if input.is_empty() {
        return Ok(());
    }

    if !input.starts_with("0x") || input.len() != 42 {
        return Err(ValidationError::InvalidEthAddressLength);
    }

    let parsed = Address::from_hex(input).map_err(|_| ValidationError::InvalidData)?;
    verification::validate_eth_address(&parsed.to_vec())?;

    // Also check the checksum
    let checksummed = parsed.to_checksum(None);
    if checksummed != *input {
        return Err(ValidationError::InvalidData);
    }
    Ok(())
}

pub fn validate_user_data_primary_address_solana(input: &String) -> Result<(), ValidationError> {
    // Empty string is allowed for unsetting the primary address
    if input.is_empty() {
        return Ok(());
    }

    // validate the address is base58
    let decoded = bs58::decode(input)
        .into_vec()
        .map_err(|_| ValidationError::InvalidData)?;
    verification::validate_sol_address(&decoded)?;

    Ok(())
}

pub fn validate_caip19_format(input: &String) -> Result<(), ValidationError> {
    // Empty string is allowed for unsetting the profile token
    if input.is_empty() {
        return Ok(());
    }

    if input.len() > 256 {
        return Err(ValidationError::Caip19TooLong);
    }

    // CAIP-19 format: chain_id + "/" + asset_namespace + ":" + asset_reference
    // Optional asset_id: chain_id + "/" + asset_namespace + ":" + asset_reference + "/" + token_id
    // Example: eip155:1/erc20:0x6b175474e89094c44da98b954eedeac495271d0f
    // Example with token_id: eip155:1/erc721:0x06012c8cf97BEaD5deAe237070F9587f8E7A266d/771769

    // Basic regex pattern for CAIP-19 format
    // chain_id: namespace:reference (CAIP-2 format)
    // asset_namespace: [-a-z0-9]{3,8}
    // asset_reference: [-.%a-zA-Z0-9]{1,128}
    // optional token_id: any alphanumeric string after the last /
    let caip19_regex =
        r"^[a-z0-9]+:[a-zA-Z0-9]+/[a-z0-9-]{3,8}:[-.%a-zA-Z0-9]{1,128}(/[a-zA-Z0-9]+)?$";

    if !Regex::new(caip19_regex)
        .unwrap()
        .is_match(input)
        .map_err(|_| ValidationError::InvalidData)?
    {
        return Err(ValidationError::InvalidData);
    }

    // Additional validation: ensure the asset_reference part doesn't exceed 128 characters
    let parts: Vec<&str> = input.split('/').collect();
    if parts.len() < 2 || parts.len() > 3 {
        return Err(ValidationError::InvalidData);
    }

    let asset_part = parts[1];
    if let Some(colon_pos) = asset_part.find(':') {
        let asset_reference = &asset_part[colon_pos + 1..];
        if asset_reference.len() > 128 {
            return Err(ValidationError::InvalidData);
        }
    }

    Ok(())
}

pub fn validate_user_location(location: &str) -> Result<(), ValidationError> {
    if location.is_empty() {
        return Ok(());
    }

    let captures = GEO_RE
        .captures(location)
        .map_err(|_| ValidationError::InvalidLocationString)?;

    if captures.is_none() {
        return Err(ValidationError::InvalidLocationString);
    }

    let captured = captures.unwrap();

    let latitude = captured
        .get(1)
        .ok_or_else(|| ValidationError::InvalidLocationString)?;
    validate_latitude(latitude.as_str())?;

    let longitude = captured
        .get(2)
        .ok_or_else(|| ValidationError::InvalidLocationString)?;
    validate_longitude(longitude.as_str())?;

    Ok(())
}

pub fn validate_user_data_add_body(
    body: &UserDataBody,
    is_pro_user: bool,
    version: EngineVersion,
) -> Result<(), ValidationError> {
    let value_bytes = body.value.as_bytes();

    match UserDataType::try_from(body.r#type).map_err(|_| ValidationError::InvalidData)? {
        UserDataType::Pfp => {
            if value_bytes.len() > 256 {
                return Err(ValidationError::PfpValueTooLong);
            }
        }
        UserDataType::Banner => {
            if !is_pro_user && !version.is_enabled(ProtocolFeature::UngateProMessageVariants) {
                return Err(ValidationError::ProUserFeature);
            }
            if value_bytes.len() > 256 {
                return Err(ValidationError::BannerValueTooLong);
            }
        }
        UserDataType::Display => {
            if value_bytes.len() > 32 {
                return Err(ValidationError::DisplayValueTooLong);
            }
        }
        UserDataType::Bio => {
            if value_bytes.len() > 256 {
                return Err(ValidationError::BioValueTooLong);
            }
        }
        UserDataType::Url => {
            if value_bytes.len() > 256 {
                return Err(ValidationError::UrlValueTooLong);
            }
        }
        UserDataType::LiveAt => {
            if !version.is_enabled(ProtocolFeature::LiveAt) {
                return Err(ValidationError::UnsupportedFeature);
            }
            if value_bytes.len() > 256 {
                return Err(ValidationError::UrlValueTooLong);
            }
        }
        UserDataType::Username => {
            // Users are allowed to set fname = '' to remove their fname
            if !body.value.is_empty() {
                if body.value.ends_with(".base.eth") {
                    validate_base_name(&body.value)?;
                } else if body.value.ends_with(".eth") {
                    validate_ens_name(&body.value)?;
                } else {
                    validate_fname(&body.value)?;
                };
            }
        }
        UserDataType::Location => {
            validate_user_location(&body.value)?;
        }
        UserDataType::Twitter => {
            validate_twitter_username(&body.value)?;
        }
        UserDataType::Github => {
            validate_github_username(&body.value)?;
        }
        UserDataType::UserDataPrimaryAddressEthereum => {
            if !version.is_enabled(ProtocolFeature::PrimaryAddresses) {
                return Err(ValidationError::UnsupportedFeature);
            }
            validate_user_data_primary_address_ethereum(&body.value)?;
        }
        UserDataType::UserDataPrimaryAddressSolana => {
            if !version.is_enabled(ProtocolFeature::PrimaryAddresses) {
                return Err(ValidationError::UnsupportedFeature);
            }
            validate_user_data_primary_address_solana(&body.value)?;
        }
        UserDataType::ProfileToken => {
            if !version.is_enabled(ProtocolFeature::UserProfileToken) {
                return Err(ValidationError::UnsupportedFeature);
            }
            validate_caip19_format(&body.value)?;
        }
        UserDataType::None => return Err(ValidationError::InvalidUserDataType),
    }

    Ok(())
}

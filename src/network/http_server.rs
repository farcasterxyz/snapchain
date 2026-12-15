use base64::prelude::*;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::header::HeaderValue;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{body::Bytes, Method};
use hyper::{HeaderMap, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use libp2p::PeerId;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tonic::async_trait;
use tonic::metadata::MetadataValue;
use tracing::error;

use crate::network::mesh::nodes::NodeRegistry;
use crate::proto::{
    self, embed, hub_service_server::HubService, link_body::Target, message_data::Body, CastType,
    FarcasterNetwork, HashScheme, MessageType, ReactionType, SignatureScheme, UserDataType,
    UserNameType,
};
use crate::proto::{
    casts_by_parent_request, hub_event, link_request, links_by_target_request, on_chain_event,
    reaction_request, reactions_by_target_request, GetConnectedPeersRequest, Protocol,
};
use crate::storage::store::account::{message_bytes_decode, message_decode};

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Config {
    cors_origin: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            cors_origin: "*".to_string(),
        }
    }
}

// Protobuf POST requests require a browser CORS preflight.
fn protobuf_cors_preflight<B>(
    req: &Request<B>,
    cors_origin: &HeaderValue,
) -> Option<Response<BoxBody<Bytes, Infallible>>> {
    if req.method() != Method::OPTIONS
        || !matches!(
            req.uri().path(),
            "/v1/submitMessage" | "/v1/validateMessage" | "/v1/submitBulkMessages"
        )
        || !req.headers().contains_key("origin")
        || !req
            .headers()
            .get("access-control-request-method")
            .is_some_and(|method| method == "POST")
    {
        return None;
    }

    Some(
        Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header("Access-Control-Allow-Origin", cors_origin.clone())
            .header("Access-Control-Allow-Methods", "POST")
            .header(
                "Access-Control-Allow-Headers",
                "Content-Type, Authorization",
            )
            .header("Access-Control-Max-Age", "600")
            .header(
                "Vary",
                "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
            )
            .body(Full::new(Bytes::new()).boxed())
            .unwrap(),
    )
}

mod serdebase64 {
    use base64::prelude::*;

    use serde::{Deserialize, Serialize};
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &Vec<u8>, s: S) -> Result<S::Ok, S::Error> {
        let base64 = BASE64_STANDARD.encode(v);
        String::serialize(&base64, s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let base64 = String::deserialize(d)?;
        BASE64_STANDARD
            .decode(base64.as_bytes())
            .map_err(|e| serde::de::Error::custom(e))
    }
}

mod serdebase64opt {
    use base64::prelude::*;

    use serde::{Deserialize, Serialize};
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        let default = vec![];
        let v = v.as_ref().unwrap_or(&default);
        let base64 = BASE64_STANDARD.encode(v);
        String::serialize(&base64, s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        let base64 = String::deserialize(d)?.replace(" ", "+");
        if base64.is_empty() {
            Ok(None)
        } else {
            let decoded = BASE64_STANDARD
                .decode(base64.as_bytes())
                .map_err(|e| serde::de::Error::custom(e))?;
            Ok(Some(decoded))
        }
    }
}

mod serdehex {
    use hex;
    use serde::Deserialize;
    use serde::{de::Error, Deserializer, Serializer};
    /// Serialize a byte vector to a "0x"‑prefixed hex string.
    pub fn serialize<S: Serializer>(v: &Vec<u8>, s: S) -> Result<S::Ok, S::Error> {
        // hex::encode turns &[u8] → lowercase hex (no prefix)
        let mut prefixed = String::with_capacity(v.len() * 2 + 2);
        prefixed.push_str("0x");
        prefixed.push_str(&hex::encode(v));
        s.serialize_str(&prefixed)
    }
    /// Deserialize from either a "0x"‑prefixed or raw hex string into Vec<u8>.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        // strip optional "0x"
        let hex_str = s.strip_prefix("0x").unwrap_or(&s);
        hex::decode(hex_str).map_err(D::Error::custom)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Message {
    pub data: MessageData,
    pub hash: String,
    #[serde(rename = "hashScheme")]
    pub hash_scheme: String,
    #[serde(with = "serdebase64")]
    pub signature: Vec<u8>,
    #[serde(rename = "signatureScheme")]
    pub signature_scheme: String,
    pub signer: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MessageData {
    #[serde(rename = "type")]
    pub message_type: String,
    pub fid: u64,
    pub timestamp: u32,
    pub network: String,
    #[serde(rename = "castAddBody", skip_serializing_if = "Option::is_none")]
    pub cast_add_body: Option<CastAddBody>,
    #[serde(rename = "castRemoveBody", skip_serializing_if = "Option::is_none")]
    pub cast_remove_body: Option<CastRemoveBody>,
    #[serde(rename = "reactionBody", skip_serializing_if = "Option::is_none")]
    pub reaction_body: Option<ReactionBody>,
    #[serde(
        rename = "verificationAddAddressBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub verification_add_address_body: Option<VerificationAddAddressBody>,
    #[serde(
        rename = "verificationRemoveBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub verification_remove_body: Option<VerificationRemoveBody>,
    #[serde(rename = "userDataBody", skip_serializing_if = "Option::is_none")]
    pub user_data_body: Option<UserDataBody>,
    #[serde(rename = "linkBody", skip_serializing_if = "Option::is_none")]
    pub link_body: Option<LinkBody>,
    #[serde(rename = "usernameProofBody", skip_serializing_if = "Option::is_none")]
    pub username_proof_body: Option<UsernameProofBody>,
    #[serde(rename = "frameActionBody", skip_serializing_if = "Option::is_none")]
    pub frame_action_body: Option<FrameActionBody>,
    #[serde(
        rename = "linkCompactStateBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub link_compact_state_body: Option<LinkCompactStateBody>,
    #[serde(rename = "lendStorageBody", skip_serializing_if = "Option::is_none")]
    pub lend_storage_body: Option<LendStorageBody>,
    #[serde(rename = "keyAddBody", skip_serializing_if = "Option::is_none")]
    pub key_add_body: Option<KeyAddBody>,
    #[serde(rename = "keyRemoveBody", skip_serializing_if = "Option::is_none")]
    pub key_remove_body: Option<KeyRemoveBody>,
    #[serde(rename = "channelUpdateBody", skip_serializing_if = "Option::is_none")]
    pub channel_update_body: Option<ChannelUpdateBody>,
    #[serde(rename = "channelMemberBody", skip_serializing_if = "Option::is_none")]
    pub channel_member_body: Option<ChannelMemberBody>,
    #[serde(rename = "channelPinBody", skip_serializing_if = "Option::is_none")]
    pub channel_pin_body: Option<ChannelPinBody>,
    #[serde(
        rename = "channelModerateBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub channel_moderate_body: Option<ChannelModerateBody>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum EmbedUrlOrCastId {
    Url(EmbedUrl),
    CastId(EmbedCastId),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EmbedUrl {
    pub url: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EmbedCastId {
    #[serde(rename = "castId")]
    pub cast_id: CastId,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CastAddBody {
    #[serde(rename = "embedsDeprecated")]
    pub embeds_deprecated: Vec<String>,
    pub mentions: Vec<u64>,
    #[serde(rename = "parentCastId")]
    pub parent_cast_id: Option<CastId>,
    #[serde(rename = "parentUrl")]
    pub parent_url: Option<String>,
    pub text: String,
    pub embeds: Vec<EmbedUrlOrCastId>,
    #[serde(rename = "mentionsPositions")]
    pub mentions_positions: Vec<u32>,
    #[serde(rename = "type")]
    pub cast_type: String,
    #[serde(rename = "formatVersion", skip_serializing_if = "Option::is_none")]
    pub format_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chain: Option<ChainCast>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChainCast {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<CastId>,
    pub index: u32,
    pub count: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CastRemoveBody {
    #[serde(rename = "targetHash", with = "serdebase64")]
    pub target_hash: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReactionBody {
    #[serde(rename = "type")]
    pub reaction_type: String,
    #[serde(rename = "targetCastId", skip_serializing_if = "Option::is_none")]
    pub target_cast_id: Option<CastId>,
    #[serde(rename = "targetUrl", skip_serializing_if = "Option::is_none")]
    pub target_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationAddAddressBody {
    pub address: String,
    #[serde(rename = "claimSignature", with = "serdebase64")]
    pub claim_signature: Vec<u8>,
    #[serde(rename = "blockHash")]
    pub block_hash: String,
    #[serde(rename = "type")]
    pub verification_type: u32,
    #[serde(rename = "chainId")]
    pub chain_id: u32,
    pub protocol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationRemoveBody {
    pub address: String,
    pub protocol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserDataBody {
    #[serde(rename = "type")]
    pub user_data_type: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkBody {
    #[serde(rename = "type")]
    pub link_type: String,
    #[serde(rename = "displayTimestamp")]
    pub display_timestamp: Option<u32>,
    #[serde(rename = "targetFid")]
    pub target_fid: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsernameProofBody {
    pub timestamp: u64,
    pub name: String,
    pub owner: String,
    #[serde(with = "serdebase64")]
    pub signature: Vec<u8>,
    pub fid: u64,
    #[serde(rename = "type")]
    pub username_proof_type: String,
}

// Serialize as base64 strings for compatibility with hubs
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrameActionBody {
    #[serde(with = "serdebase64")]
    pub url: Vec<u8>,
    #[serde(rename = "buttonIndex")]
    pub button_index: u32,
    #[serde(rename = "castId", skip_serializing_if = "Option::is_none")]
    pub cast_id: Option<CastId>,
    #[serde(with = "serdebase64", rename = "inputText")]
    pub input_text: Vec<u8>,
    #[serde(with = "serdebase64")]
    pub state: Vec<u8>,
    #[serde(with = "serdebase64", rename = "transactionId")]
    pub transaction_id: Vec<u8>,
    #[serde(with = "serdehex")]
    pub address: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkCompactStateBody {
    #[serde(rename = "type")]
    pub link_compact_type: String,
    #[serde(rename = "targetFids")]
    pub target_fids: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LendStorageBody {
    #[serde(rename = "toFid")]
    pub to_fid: u64,
    #[serde(rename = "numUnits")]
    pub num_units: u64,
    #[serde(rename = "unitType")]
    pub unit_type: StorageUnitType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyAddBody {
    #[serde(with = "serdehex")]
    pub key: Vec<u8>,
    #[serde(rename = "keyType")]
    pub key_type: u32,
    #[serde(with = "serdehex", rename = "custodySignature")]
    pub custody_signature: Vec<u8>,
    pub deadline: u32,
    pub nonce: u32,
    #[serde(with = "serdehex")]
    pub metadata: Vec<u8>,
    #[serde(rename = "metadataType")]
    pub metadata_type: u32,
    #[serde(with = "serdehex", rename = "registrationTxHash")]
    pub registration_tx_hash: Vec<u8>,
    pub scopes: Vec<String>,
    pub ttl: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyRemoveBody {
    #[serde(with = "serdehex")]
    pub key: Vec<u8>,
    #[serde(with = "serdehex")]
    pub signature: Vec<u8>,
    #[serde(rename = "signatureType")]
    pub signature_type: u32,
    pub deadline: u32,
    pub nonce: u32,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum CastingMode {
    CASTING_MODE_NONE = 0,
    CASTING_MODE_EVERYONE = 1,
    CASTING_MODE_MEMBERS_ONLY = 2,
    CASTING_MODE_RECOMMENDED = 3,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum MembershipMode {
    MEMBERSHIP_MODE_NONE = 0,
    MEMBERSHIP_MODE_OPEN = 1,
    MEMBERSHIP_MODE_APPROVAL = 2,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum ChannelMemberAction {
    CHANNEL_MEMBER_ACTION_NONE = 0,
    CHANNEL_MEMBER_ACTION_ADD_MEMBER = 1,
    CHANNEL_MEMBER_ACTION_REMOVE_MEMBER = 2,
    CHANNEL_MEMBER_ACTION_ADD_MODERATOR = 3,
    CHANNEL_MEMBER_ACTION_REMOVE_MODERATOR = 4,
    CHANNEL_MEMBER_ACTION_BAN = 5,
    CHANNEL_MEMBER_ACTION_UNBAN = 6,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum ChannelModerateAction {
    CHANNEL_MODERATE_ACTION_NONE = 0,
    CHANNEL_MODERATE_ACTION_HIDE = 1,
    CHANNEL_MODERATE_ACTION_UNHIDE = 2,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelUpdateBody {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(rename = "imageUrl", skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rules: Option<String>,
    #[serde(rename = "castingMode", skip_serializing_if = "Option::is_none")]
    pub casting_mode: Option<CastingMode>,
    #[serde(rename = "membershipMode", skip_serializing_if = "Option::is_none")]
    pub membership_mode: Option<MembershipMode>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMemberBody {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    pub fid: u64,
    pub action: ChannelMemberAction,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelPinBody {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(with = "serdehex", rename = "castHash")]
    pub cast_hash: Vec<u8>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelModerateBody {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(with = "serdehex", rename = "castHash")]
    pub cast_hash: Vec<u8>,
    pub action: ChannelModerateAction,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CastId {
    pub fid: u64,
    pub hash: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PagedResponse {
    pub messages: Vec<Message>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IdRequest {
    pub fid: String,
    pub hash: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InfoRequest {} // Doesn't take dbstats not sure if issue

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InfoResponse {
    #[serde(rename = "dbStats", skip_serializing_if = "Option::is_none")]
    pub db_stats: Option<DbStats>,
    #[serde(rename = "numShards")]
    pub num_shards: u32,
    #[serde(rename = "shardInfos")]
    pub shard_infos: Vec<ShardInfo>,
    pub version: String,
    #[serde(rename = "peer_id")]
    pub peer_id: String,
    #[serde(rename = "nextEngineVersionTimestamp")]
    pub next_engine_version_timestamp: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DbStats {
    #[serde(rename = "numMessages")]
    pub num_messages: u64,
    #[serde(rename = "numFidRegistrations")]
    pub num_fid_registrations: u64,
    #[serde(rename = "approxSize")]
    pub approx_size: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ShardInfo {
    #[serde(rename = "shardId")]
    pub shard_id: u32,
    #[serde(rename = "maxHeight")]
    pub max_height: u64,
    #[serde(rename = "numMessages")]
    pub num_messages: u64,
    #[serde(rename = "numFidRegistrations")]
    pub num_fid_registrations: u64,
    #[serde(rename = "approxSize")]
    pub approx_size: u64,
    #[serde(rename = "blockDelay")]
    pub block_delay: u64,
    #[serde(rename = "mempoolSize")]
    pub mempool_size: u64,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GetFidsRequest {
    pub shard_id: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl GetFidsRequest {
    pub fn to_proto(self) -> proto::FidsRequest {
        proto::FidsRequest {
            shard_id: self.shard_id,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GetFidsResponse {
    pub fids: Vec<u64>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FidRequest {
    pub fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl FidRequest {
    pub fn to_proto(self) -> proto::FidRequest {
        proto::FidRequest {
            fid: self.fid,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FidTimestampRequest {
    pub fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_timestamp: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_timestamp: Option<u64>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startTimestamp: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopTimestamp: Option<u64>,
}

impl FidTimestampRequest {
    pub fn to_proto(self) -> proto::FidTimestampRequest {
        proto::FidTimestampRequest {
            fid: self.fid,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            start_timestamp: self.start_timestamp.or(self.startTimestamp),
            stop_timestamp: self.stop_timestamp.or(self.stopTimestamp),
            reverse: self.reverse,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CastsByParentRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fid: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl CastsByParentRequest {
    pub fn to_proto(
        self,
        parent: Option<casts_by_parent_request::Parent>,
    ) -> proto::CastsByParentRequest {
        proto::CastsByParentRequest {
            parent,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ReactionRequest {
    fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_fid: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_hash: Option<String>,
    reaction_type: ReactionType,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ReactionsByFidRequest {
    fid: u64,
    reaction_type: ReactionType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ReactionsByFidRequest {
    pub fn to_proto(self) -> proto::ReactionsByFidRequest {
        proto::ReactionsByFidRequest {
            fid: self.fid,
            reaction_type: Some(self.reaction_type as i32),
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ReactionsByCastRequest {
    pub target_fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reaction_type: Option<ReactionType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ReactionsByCastRequest {
    pub fn to_proto(
        self,
        target: reactions_by_target_request::Target,
    ) -> proto::ReactionsByTargetRequest {
        proto::ReactionsByTargetRequest {
            target: Some(target),
            reaction_type: self.reaction_type.map(|r| r as i32),
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ReactionsByTargetRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cast_id: Option<CastId>,
    #[serde(default, rename = "url", skip_serializing_if = "Option::is_none")]
    pub target_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reaction_type: Option<ReactionType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ReactionsByTargetRequest {
    pub fn to_proto(
        self,
        target: reactions_by_target_request::Target,
    ) -> proto::ReactionsByTargetRequest {
        proto::ReactionsByTargetRequest {
            target: Some(target),
            reaction_type: self.reaction_type.map(|r| r as i32),
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LinkRequest {
    fid: u64,
    link_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_fid: Option<u64>,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LinksByFidRequest {
    fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    link_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl LinksByFidRequest {
    pub fn to_proto(self) -> proto::LinksByFidRequest {
        proto::LinksByFidRequest {
            fid: self.fid,
            link_type: self.link_type,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LinksByTargetRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_fid: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    link_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl LinksByTargetRequest {
    pub fn to_proto(self, target: links_by_target_request::Target) -> proto::LinksByTargetRequest {
        proto::LinksByTargetRequest {
            target: Some(target),
            link_type: self.link_type,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum StorageUnitType {
    UnitTypeLegacy = 0,
    UnitType2024 = 1,
    UnitType2025 = 2,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StorageUnitDetails {
    #[serde(rename = "unitType")]
    unit_type: StorageUnitType,
    #[serde(rename = "unitSize")]
    unit_size: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TierDetails {
    tier_type: TierType,
    expires_at: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum StoreType {
    None = 0,
    Casts = 1,
    Links = 2,
    Reactions = 3,
    UserData = 4,
    Verifications = 5,
    UsernameProofs = 6,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StorageLimit {
    #[serde(rename = "storeType")]
    pub store_type: StoreType,
    pub name: String,
    pub limit: u64,
    pub used: u64,
    #[serde(rename = "earliestTimestamp")]
    pub earliest_timestamp: u64,
    #[serde(rename = "earliestHash")]
    pub earliest_hash: Vec<u8>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StorageLimitsResponse {
    pub limits: Vec<StorageLimit>,
    pub units: u32,
    #[serde(rename = "unitDetails")]
    pub unit_details: Vec<StorageUnitDetails>,
    pub tier_subscriptions: Vec<TierDetails>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UsernameProofRequest {
    name: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UserNameProof {
    pub timestamp: u64,
    pub name: String,
    pub owner: String,
    #[serde(with = "serdebase64")]
    pub signature: Vec<u8>,
    pub fid: u64,
    pub r#type: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UsernameProofsResponse {
    pub proofs: Vec<UserNameProof>,
}
#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum OnChainEventType {
    EVENT_TYPE_NONE = 0,
    EVENT_TYPE_SIGNER = 1,
    EVENT_TYPE_SIGNER_MIGRATED = 2,
    EVENT_TYPE_ID_REGISTER = 3,
    EVENT_TYPE_STORAGE_RENT = 4,
    EVENT_TYPE_TIER_PURCHASE = 5,
    EVENT_TYPE_CHANNEL_REGISTER = 6,
}
#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum SignerEventType {
    SIGNER_EVENT_TYPE_NONE = 0,
    SIGNER_EVENT_TYPE_ADD = 1,
    SIGNER_EVENT_TYPE_REMOVE = 2,
    SIGNER_EVENT_TYPE_ADMIN_RESET = 3,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum TierType {
    None = 0,
    Pro = 1,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum IdRegisterEventType {
    None = 0,
    Register = 1,
    Transfer = 2,
    ChangeRecovery = 3,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SignerEventBody {
    #[serde(with = "serdehex")]
    pub key: Vec<u8>,
    #[serde(rename = "keyType")]
    pub key_type: u32,
    #[serde(rename = "eventType")]
    pub event_type: SignerEventType,
    #[serde(with = "serdebase64")]
    pub metadata: Vec<u8>,
    #[serde(rename = "metadataType")]
    pub metadata_type: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SignerMigratedEventBody {
    #[serde(rename = "migratedAt")]
    pub migrated_at: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IdRegisterEventBody {
    #[serde(with = "serdehex")]
    pub to: Vec<u8>,
    #[serde(rename = "eventType")]
    pub event_type: IdRegisterEventType,
    #[serde(with = "serdehex")]
    pub from: Vec<u8>,
    #[serde(with = "serdehex", rename = "recoveryAddress")]
    pub recovery_address: Vec<u8>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StorageRentEventBody {
    #[serde(with = "serdehex")]
    pub payer: Vec<u8>,
    pub units: u32,
    pub expiry: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TierPurchaseEventBody {
    #[serde(with = "serdehex")]
    pub payer: Vec<u8>,
    pub for_days: u64,
    pub tier_type: TierType,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum ChannelRegisterEventType {
    CHANNEL_REGISTER_EVENT_TYPE_NONE = 0,
    CHANNEL_REGISTER_EVENT_TYPE_REGISTER = 1,
    CHANNEL_REGISTER_EVENT_TYPE_RENEW = 2,
    CHANNEL_REGISTER_EVENT_TYPE_TRANSFER = 3,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelRegisterEventBody {
    #[serde(rename = "channelKey")]
    pub channel_key: String,
    pub expiry: u64,
    #[serde(with = "serdehex", rename = "ownerAddress")]
    pub owner_address: Vec<u8>,
    #[serde(rename = "eventType")]
    pub event_type: ChannelRegisterEventType,
    #[serde(with = "serdehex")]
    pub label: Vec<u8>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnChainEvent {
    pub r#type: OnChainEventType,
    #[serde(rename = "chainId")]
    pub chain_id: u32,
    #[serde(rename = "blockNumber")]
    pub block_number: u32,
    #[serde(with = "serdehex", rename = "blockHash")]
    pub block_hash: Vec<u8>,
    #[serde(rename = "blockTimestamp")]
    pub block_timestamp: u64,
    #[serde(with = "serdehex", rename = "transactionHash")]
    pub transaction_hash: Vec<u8>,
    #[serde(rename = "logIndex")]
    pub log_index: u32,
    pub fid: u64,
    #[serde(rename = "signerEventBody", skip_serializing_if = "Option::is_none")]
    pub signer_event_body: Option<SignerEventBody>,
    #[serde(
        rename = "signerMigratedEventBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub signer_migrated_event_body: Option<SignerMigratedEventBody>,
    #[serde(
        rename = "idRegisterEventBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub id_register_event_body: Option<IdRegisterEventBody>,
    #[serde(
        rename = "storageRentEventBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub storage_rent_event_body: Option<StorageRentEventBody>,
    pub tier_purchase_event_body: Option<TierPurchaseEventBody>,
    #[serde(
        rename = "channelRegisterEventBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub channel_register_event_body: Option<ChannelRegisterEventBody>,
    #[serde(rename = "txIndex")]
    pub tx_index: u32,
    pub version: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnChainEventResponse {
    pub events: Vec<OnChainEvent>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum SignerSource {
    SIGNER_SOURCE_NONE = 0,
    SIGNER_SOURCE_ONCHAIN = 1,
    SIGNER_SOURCE_OFFCHAIN = 2,
}

/// Unified signer record returned by `/v1/signer` and `/v1/signersByFid`.
/// Off-chain–only and on-chain–only fields are populated only when the
/// underlying record carries them; consumers should treat absent fields as
/// "not applicable for this source" rather than zero/empty.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Signer {
    pub source: SignerSource,
    #[serde(with = "serdehex")]
    pub key: Vec<u8>,
    #[serde(rename = "keyType")]
    pub key_type: u32,
    pub fid: u64,

    #[serde(rename = "addedAt", skip_serializing_if = "Option::is_none")]
    pub added_at: Option<u64>,
    #[serde(rename = "lastUsedAt", skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl: Option<u32>,
    #[serde(rename = "expiresAt", skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,

    /// MessageType variant names (e.g. "MESSAGE_TYPE_CAST_ADD"). Empty for
    /// on-chain signers.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    #[serde(rename = "requestFid", skip_serializing_if = "Option::is_none")]
    pub request_fid: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nonce: Option<u32>,

    #[serde(rename = "onChainEvent", skip_serializing_if = "Option::is_none")]
    pub onchain_event: Option<OnChainEvent>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SignerResponse {
    pub signer: Signer,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SignersByFidResponse {
    pub signers: Vec<Signer>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
    /// Total active gasless (off-chain) keys for this FID. Read from the O(1)
    /// per-FID counter, so it stays accurate regardless of pagination.
    #[serde(rename = "gaslessSignerCount")]
    pub gasless_signer_count: u32,
    /// Per-FID cap on active gasless keys (NEYN-10579). Surfaced so clients
    /// can render "X/Y" without duplicating the constant.
    #[serde(rename = "gaslessSignerLimit")]
    pub gasless_signer_limit: u32,
    /// Current user-nonce for this FID. The next valid KEY_ADD or
    /// custody-signed KEY_REMOVE nonce is strictly greater than this. Returns
    /// 0 when no gasless activity has occurred yet, matching merge-time
    /// validation semantics.
    #[serde(rename = "currentUserNonce")]
    pub current_user_nonce: u32,
    /// Current app-nonce keyed by requester FID. Contains one entry for each
    /// FID supplied in `requesterFids`; missing counters are reported as 0.
    /// JSON object keys are stringified FIDs (JSON requires string keys).
    #[serde(
        rename = "requesterFidNonces",
        skip_serializing_if = "HashMap::is_empty"
    )]
    pub requester_fid_nonces: HashMap<u64, u32>,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SignersByFidHttpRequest {
    pub fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    /// FIDs whose current app-nonce should be returned alongside the signer
    /// list. Repeat the query param (`?requesterFids=1&requesterFids=2`) to
    /// request multiple. The response carries one entry per supplied FID,
    /// in request order, in `requesterFidNonces`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requester_fids: Vec<u64>,

    // For backwards compatibility with the camelCase query params accepted by
    // existing endpoints in this file (see `FidRequest`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requesterFids: Vec<u64>,
}

impl SignersByFidHttpRequest {
    pub fn to_proto(self) -> proto::SignersByFidRequest {
        let requester_fids = if self.requester_fids.is_empty() {
            self.requesterFids
        } else {
            self.requester_fids
        };
        proto::SignersByFidRequest {
            fid: self.fid,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
            requester_fids,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SignerHttpRequest {
    pub fid: u64,
    #[serde(with = "serdehex")]
    pub signer: Vec<u8>,
}

impl SignerHttpRequest {
    pub fn to_proto(self) -> proto::SignerRequest {
        proto::SignerRequest {
            fid: self.fid,
            signer: self.signer,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FidAddressTypeRequest {
    pub fid: u64,
    #[serde(with = "serdehex")]
    pub address: Vec<u8>,
}

impl FidAddressTypeRequest {
    pub fn to_proto(self) -> proto::FidAddressTypeRequest {
        proto::FidAddressTypeRequest {
            fid: self.fid,
            address: self.address,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FidAddressTypeResponse {
    pub is_custody: bool,
    pub is_auth: bool,
    pub is_verified: bool,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnChainEventRequest {
    fid: u64,
    event_type: OnChainEventType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl OnChainEventRequest {
    pub fn to_proto(self) -> proto::OnChainEventRequest {
        proto::OnChainEventRequest {
            fid: self.fid,
            event_type: self.event_type as i32,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelOwnerRequest {
    pub channel_key: String,
}

impl ChannelOwnerRequest {
    pub fn to_proto(self) -> proto::ChannelOwnerRequest {
        proto::ChannelOwnerRequest {
            channel_key: self.channel_key,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelOwnerResponse {
    /// 0 = registered but no verified owner in shard-0 consensus state
    /// ("parked"). Parking is computed at read time, never stored.
    pub fid: u64,
    /// Raw 20-byte EVM address from the channel registry fold, hex-encoded.
    #[serde(with = "serdehex", rename = "ownerAddress")]
    pub owner_address: Vec<u8>,
    /// Absolute expiry, unix seconds, as emitted by the registry contract.
    pub expiry: u64,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelsByAddressRequest {
    #[serde(with = "serdehex", rename = "address")]
    pub owner_address: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelsByAddressRequest {
    pub fn to_proto(self) -> proto::ChannelsByAddressRequest {
        proto::ChannelsByAddressRequest {
            owner_address: self.owner_address,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelsByFidRequest {
    pub fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelsByFidRequest {
    pub fn to_proto(self) -> proto::ChannelsByFidRequest {
        proto::ChannelsByFidRequest {
            fid: self.fid,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelInfo {
    #[serde(rename = "channelKey")]
    pub channel_key: String,
    /// Resolved winner; 0 = parked.
    pub fid: u64,
    #[serde(with = "serdehex", rename = "ownerAddress")]
    pub owner_address: Vec<u8>,
    /// Absolute expiry, unix seconds, as emitted by the registry contract.
    pub expiry: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelsResponse {
    pub channels: Vec<ChannelInfo>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

impl From<proto::ChannelInfo> for ChannelInfo {
    fn from(channel: proto::ChannelInfo) -> Self {
        ChannelInfo {
            channel_key: channel.channel_key,
            fid: channel.fid,
            owner_address: channel.owner_address,
            expiry: channel.expiry,
        }
    }
}

impl From<proto::ChannelsResponse> for ChannelsResponse {
    fn from(response: proto::ChannelsResponse) -> Self {
        ChannelsResponse {
            channels: response
                .channels
                .into_iter()
                .map(ChannelInfo::from)
                .collect(),
            next_page_token: response
                .next_page_token
                .map(|token| BASE64_STANDARD.encode(token)),
        }
    }
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
pub enum ChannelMemberState {
    CHANNEL_MEMBER_STATE_NONE = 0,
    CHANNEL_MEMBER_STATE_MEMBER = 1,
    CHANNEL_MEMBER_STATE_MODERATOR = 2,
    CHANNEL_MEMBER_STATE_REMOVED = 3,
    CHANNEL_MEMBER_STATE_BANNED = 4,
}

fn channel_member_state_from_proto(state: i32) -> Result<ChannelMemberState, ErrorResponse> {
    match proto::ChannelMemberState::try_from(state).map_err(|_| ErrorResponse {
        error: "Invalid channel member state".to_string(),
        error_detail: Some(state.to_string()),
        status: None,
    })? {
        proto::ChannelMemberState::None => Ok(ChannelMemberState::CHANNEL_MEMBER_STATE_NONE),
        proto::ChannelMemberState::Member => Ok(ChannelMemberState::CHANNEL_MEMBER_STATE_MEMBER),
        proto::ChannelMemberState::Moderator => {
            Ok(ChannelMemberState::CHANNEL_MEMBER_STATE_MODERATOR)
        }
        proto::ChannelMemberState::Removed => Ok(ChannelMemberState::CHANNEL_MEMBER_STATE_REMOVED),
        proto::ChannelMemberState::Banned => Ok(ChannelMemberState::CHANNEL_MEMBER_STATE_BANNED),
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelIdRequest {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
}

impl ChannelIdRequest {
    fn to_proto(self) -> proto::ChannelRequest {
        proto::ChannelRequest {
            channel_id: self.channel_id,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMemberRequest {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    pub fid: u64,
}

impl ChannelMemberRequest {
    fn to_proto(self) -> proto::ChannelMemberRequest {
        proto::ChannelMemberRequest {
            channel_id: self.channel_id,
            fid: self.fid,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMemberResponse {
    pub state: ChannelMemberState,
    #[serde(rename = "lastActionTs", skip_serializing_if = "Option::is_none")]
    pub last_action_ts: Option<u32>,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMembersRequest {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(
        default,
        rename = "stateFilter",
        alias = "state_filter",
        skip_serializing_if = "Option::is_none"
    )]
    pub state_filter: Option<ChannelMemberState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelMembersRequest {
    fn to_proto(self) -> proto::ChannelMembersRequest {
        proto::ChannelMembersRequest {
            channel_id: self.channel_id,
            state_filter: self.state_filter.map(|state| state as i32),
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMember {
    pub fid: u64,
    pub state: ChannelMemberState,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMembersResponse {
    pub members: Vec<ChannelMember>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelPin {
    #[serde(with = "serdehex", rename = "castHash")]
    pub cast_hash: Vec<u8>,
    #[serde(rename = "authorFid")]
    pub author_fid: u64,
}

/// `pin: null` means the channel has no pin — never pinned, or pinned and then
/// cleared. Nesting the pair keeps a half-populated pin unrepresentable.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelPinResponse {
    pub pin: Option<ChannelPin>,
}

// Channel follows. A follow is an ordinary ReactionAdd(LIKE) targeting the
// channel's CAIP-19 asset id; these endpoints read the index derived from it.
// See the contract on GetChannelFollowers in rpc.proto — notably that
// `pageSize` is per shard on `channelFollowers` (the only paginated fan-out
// read), and that a node not hosting every shard refuses rather than answering
// partially.

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollowersRequest {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelFollowersRequest {
    fn to_proto(self) -> proto::ChannelFollowersRequest {
        proto::ChannelFollowersRequest {
            channel_id: self.channel_id,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollower {
    pub fid: u64,
    #[serde(rename = "followedAt")]
    pub followed_at: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollowersResponse {
    pub followers: Vec<ChannelFollower>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollowerCountRequest {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
}

impl ChannelFollowerCountRequest {
    fn to_proto(self) -> proto::ChannelFollowerCountRequest {
        proto::ChannelFollowerCountRequest {
            channel_id: self.channel_id,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollowerCountResponse {
    pub count: u64,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollowsRequest {
    pub fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelFollowsRequest {
    fn to_proto(self) -> proto::ChannelFollowsRequest {
        proto::ChannelFollowsRequest {
            fid: self.fid,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollow {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(rename = "followedAt")]
    pub followed_at: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelFollowsResponse {
    pub follows: Vec<ChannelFollow>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IsFollowingChannelRequest {
    pub fid: u64,
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
}

impl IsFollowingChannelRequest {
    fn to_proto(self) -> proto::IsFollowingChannelRequest {
        proto::IsFollowingChannelRequest {
            fid: self.fid,
            channel_id: self.channel_id,
        }
    }
}

/// `followedAt` is present exactly when `following` is true.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IsFollowingChannelResponse {
    pub following: bool,
    #[serde(rename = "followedAt", skip_serializing_if = "Option::is_none")]
    pub followed_at: Option<u32>,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelModerationsRequest {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelModerationsRequest {
    fn to_proto(self) -> proto::ChannelModerationsRequest {
        proto::ChannelModerationsRequest {
            channel_id: self.channel_id,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelModeration {
    #[serde(with = "serdehex", rename = "castHash")]
    pub cast_hash: Vec<u8>,
    pub action: ChannelModerateAction,
    #[serde(rename = "authorFid")]
    pub author_fid: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelModerationsResponse {
    pub moderations: Vec<ChannelModeration>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// The five string fields deliberately do NOT use `skip_serializing_if`, unlike
/// most response types here. ChannelUpdate is a whole-replace fold, so an absent
/// field means the latest update cleared it — omitting it from the JSON would
/// make a deliberately cleared description byte-identical to one that never
/// existed, and any consumer doing `if let Some(v) = resp.name` would keep
/// deleted metadata forever. Serializing explicit `null` makes the clear visible.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMetadataResponse {
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(rename = "imageUrl")]
    pub image_url: Option<String>,
    pub header: Option<String>,
    pub rules: Option<String>,
    #[serde(rename = "castingMode")]
    pub casting_mode: CastingMode,
    #[serde(rename = "membershipMode")]
    pub membership_mode: MembershipMode,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMembershipsByFidRequest {
    pub fid: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl ChannelMembershipsByFidRequest {
    fn to_proto(self) -> proto::ChannelMembershipsByFidRequest {
        proto::ChannelMembershipsByFidRequest {
            fid: self.fid,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMembership {
    #[serde(with = "serdehex", rename = "channelId")]
    pub channel_id: Vec<u8>,
    pub state: ChannelMemberState,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelMembershipsResponse {
    pub memberships: Vec<ChannelMembership>,
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum HubEventType {
    HUB_EVENT_TYPE_NONE = 0,
    HUB_EVENT_TYPE_MERGE_MESSAGE = 1,
    HUB_EVENT_TYPE_PRUNE_MESSAGE = 2,
    HUB_EVENT_TYPE_REVOKE_MESSAGE = 3,
    HUB_EVENT_TYPE_MERGE_USERNAME_PROOF = 6,
    HUB_EVENT_TYPE_MERGE_ON_CHAIN_EVENT = 9,
    HUB_EVENT_TYPE_MERGE_FAILURE = 10,
    HUB_EVENT_TYPE_BLOCK_CONFIRMED = 11,
    HUB_EVENT_TYPE_CHANNEL_OWNER_CHANGE_HINT = 12,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MergeMessageBody {
    pub message: Message,
    #[serde(rename = "deletedMessages")]
    pub deleted_messages: Vec<Message>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MergeFailureBody {
    pub message: Message,
    pub code: String,
    pub reason: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PruneMessageBody {
    pub message: Message,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RevokeMessageBody {
    pub message: Message,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MergeOnChainEventBody {
    #[serde(rename = "onChainEvent")]
    pub on_chain_event: OnChainEvent,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MergeUsernameProofBody {
    #[serde(rename = "usernameProof", skip_serializing_if = "Option::is_none")]
    pub username_proof: Option<UsernameProofBody>,
    #[serde(
        rename = "deletedUsernameProof",
        skip_serializing_if = "Option::is_none"
    )]
    pub deleted_username_proof: Option<UsernameProofBody>,
    #[serde(
        rename = "usernameProofMessage",
        skip_serializing_if = "Option::is_none"
    )]
    pub username_proof_message: Option<Message>,
    #[serde(
        rename = "deletedUsernameProofMessage",
        skip_serializing_if = "Option::is_none"
    )]
    pub deleted_username_proof_message: Option<Message>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BlockConfirmedBody {
    #[serde(rename = "blockNumber")]
    pub block_number: u64,
    #[serde(rename = "shardIndex")]
    pub shard_index: u32,
    pub timestamp: u64,
    #[serde(rename = "blockHash", with = "serdehex")]
    pub block_hash: Vec<u8>,
    #[serde(rename = "totalEvents")]
    pub total_events: u64,
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum ChannelOwnerChangeCause {
    CHANNEL_OWNER_CHANGE_CAUSE_NONE = 0,
    CHANNEL_OWNER_CHANGE_CAUSE_REGISTER = 1,
    CHANNEL_OWNER_CHANGE_CAUSE_TRANSFER = 2,
    CHANNEL_OWNER_CHANGE_CAUSE_VERIFICATION_ADD = 3,
    CHANNEL_OWNER_CHANGE_CAUSE_VERIFICATION_REMOVE = 4,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChannelOwnerChangeHintBody {
    #[serde(rename = "channelKey")]
    pub channel_key: String,
    #[serde(with = "serdehex", rename = "ownerAddress")]
    pub owner_address: Vec<u8>,
    pub cause: ChannelOwnerChangeCause,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HubEvent {
    #[serde(rename = "type")]
    pub hub_event_type: String,
    pub id: u64,
    #[serde(rename = "mergeMessageBody", skip_serializing_if = "Option::is_none")]
    pub merge_message_body: Option<MergeMessageBody>,
    #[serde(rename = "pruneMessageBody", skip_serializing_if = "Option::is_none")]
    pub prune_message_body: Option<PruneMessageBody>,
    #[serde(rename = "revokeMessageBody", skip_serializing_if = "Option::is_none")]
    pub revoke_message_body: Option<RevokeMessageBody>,
    #[serde(
        rename = "mergeUsernameProofBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub merge_username_proof_body: Option<MergeUsernameProofBody>,
    #[serde(
        rename = "mergeOnChainEventBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub merge_on_chain_event_body: Option<MergeOnChainEventBody>,
    #[serde(rename = "mergeFailureBody", skip_serializing_if = "Option::is_none")]
    pub merge_failure_body: Option<MergeFailureBody>,
    #[serde(rename = "blockConfirmedBody", skip_serializing_if = "Option::is_none")]
    pub block_confirmed_body: Option<BlockConfirmedBody>,
    #[serde(
        rename = "channelOwnerChangeHintBody",
        skip_serializing_if = "Option::is_none"
    )]
    pub channel_owner_change_hint_body: Option<ChannelOwnerChangeHintBody>,
    #[serde(rename = "blockNumber")]
    pub block_number: u64,
    #[serde(rename = "shardIndex")]
    pub shard_index: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EventsResponse {
    pub events: Vec<HubEvent>,
    // TODO: What's the best way to support next page token with multiple shards?
    // #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    // pub next_page_token: Option<String>,
}

#[allow(non_snake_case)]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EventsRequest {
    #[serde(default, rename = "from_event_id")] // To keep it consistent with hubble
    start_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shard_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stop_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_size: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    page_token: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reverse: Option<bool>,

    // For backwards compatibility
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pageSize: Option<u32>,
    #[serde(
        default,
        with = "serdebase64opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub pageToken: Option<Vec<u8>>,
}

impl EventsRequest {
    pub fn to_proto(self) -> proto::EventsRequest {
        proto::EventsRequest {
            start_id: self.start_id,
            shard_index: self.shard_index,
            stop_id: self.stop_id,
            page_size: self.page_size.or(self.pageSize),
            page_token: self.page_token.or(self.pageToken),
            reverse: self.reverse,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EventRequest {
    event_id: u64,
    shard_index: u32,
}

impl EventRequest {
    pub fn to_proto(self) -> proto::EventRequest {
        proto::EventRequest {
            id: self.event_id,
            shard_index: self.shard_index,
        }
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IdRegistryEventByAddressRequest {
    #[serde(with = "serdehex")]
    pub address: Vec<u8>,
}

impl IdRegistryEventByAddressRequest {
    pub fn to_proto(self) -> proto::IdRegistryEventByAddressRequest {
        proto::IdRegistryEventByAddressRequest {
            address: self.address,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ContactInfoBody {
    gossip_address: String,
    announce_rpc_address: String,
    peer_id: String,
    snapchain_version: String,
    network: FarcasterNetwork,
    timestamp: u64,
}

impl TryFrom<proto::ContactInfoBody> for ContactInfoBody {
    type Error = ErrorResponse;

    fn try_from(value: proto::ContactInfoBody) -> Result<Self, Self::Error> {
        Ok(ContactInfoBody {
            gossip_address: value.gossip_address.clone(),
            announce_rpc_address: value.announce_rpc_address.clone(),
            peer_id: PeerId::from_bytes(&value.peer_id)
                .map_err(|err| ErrorResponse {
                    error: "Invalid peer id".to_string(),
                    error_detail: Some(err.to_string()),
                    status: None,
                })?
                .to_string(),
            snapchain_version: value.snapchain_version.clone(),
            network: value.network(),
            timestamp: value.timestamp,
        })
    }
}

/// Source-tagged connected peer. `DERIVED` entries (e.g. validators, which
/// never publish contact info) carry only the PeerId + observed connection
/// address — never conflated with `COLLECTED` peer-attested contact info.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ConnectedPeerJson {
    source: String,
    peer_id: String,
    observed_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    contact_info: Option<ContactInfoBody>,
}

impl TryFrom<proto::ConnectedPeer> for ConnectedPeerJson {
    type Error = ErrorResponse;

    fn try_from(value: proto::ConnectedPeer) -> Result<Self, Self::Error> {
        let peer_id = PeerId::from_bytes(&value.peer_id)
            .map(|p| p.to_string())
            .unwrap_or_else(|_| hex::encode(&value.peer_id));
        let source = contact_source_label(value.source).to_string();
        let contact_info = value
            .contact_info
            .map(ContactInfoBody::try_from)
            .transpose()?;
        Ok(ConnectedPeerJson {
            source,
            peer_id,
            observed_address: value.observed_address,
            contact_info,
        })
    }
}

fn contact_source_label(source: i32) -> &'static str {
    match proto::ContactSource::try_from(source) {
        Ok(proto::ContactSource::Collected) => "collected",
        Ok(proto::ContactSource::Derived) => "derived",
        _ => "unknown",
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GetConnectedPeersResponse {
    contacts: Vec<ContactInfoBody>,
    // Source-tagged view incl. connected peers we have no collected contact
    // info for (DERIVED). Distinct from `contacts` (COLLECTED only).
    peers: Vec<ConnectedPeerJson>,
}

impl TryFrom<proto::GetConnectedPeersResponse> for GetConnectedPeersResponse {
    type Error = ErrorResponse;

    fn try_from(value: proto::GetConnectedPeersResponse) -> Result<Self, Self::Error> {
        Ok(GetConnectedPeersResponse {
            contacts: value
                .contacts
                .into_iter()
                .map(ContactInfoBody::try_from)
                .collect::<Result<_, _>>()?,
            peers: value
                .peers
                .into_iter()
                .map(ConnectedPeerJson::try_from)
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SubmitBulkMessagesResponse {
    pub messages: Vec<BulkMessageResponse>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum BulkMessageResponse {
    Message(Message),
    Error(MessageError),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MessageError {
    #[serde(with = "serdehex")]
    pub hash: Vec<u8>,
    #[serde(rename = "errCode")]
    pub err_code: String,
    pub message: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ValidationResult {
    pub valid: bool,
    pub message: Option<Message>,
}

// Common error response
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ErrorResponse {
    pub error: String,
    pub error_detail: Option<String>,
    /// Transport-only and never serialized into the body: the HTTP status
    /// `handle_request` should return. `None` keeps the historical behavior of
    /// 400 for every handler error.
    ///
    /// Set it when the failure is a server fault rather than caller input.
    /// Flattening both into 400 means an operator watching 4xx/5xx rates sees
    /// store corruption — a dangling slot pointer, a malformed counter — as
    /// client-error-shaped traffic.
    #[serde(skip)]
    pub status: Option<StatusCode>,
}

impl ErrorResponse {
    /// Maps a gRPC `Status` from an in-process service call to an HTTP error,
    /// preserving the server/caller distinction the gRPC layer already drew.
    /// Anything the service classified as `Internal`, `DataLoss`, or `Unknown` is
    /// a server fault and becomes 500; everything else stays 400.
    pub(crate) fn from_status(err: &tonic::Status, error: &str) -> Self {
        let status = match err.code() {
            tonic::Code::Internal | tonic::Code::DataLoss | tonic::Code::Unknown => {
                Some(StatusCode::INTERNAL_SERVER_ERROR)
            }
            _ => None,
        };
        ErrorResponse {
            error: error.to_string(),
            error_detail: Some(err.to_string()),
            status,
        }
    }
}

/// Build the in-process gRPC mesh request, forwarding the caller's
/// `authorization` header into gRPC metadata so the service's admin check runs.
fn mesh_grpc_request(
    headers: &HeaderMap,
    validators_only: bool,
) -> tonic::Request<proto::GetMeshViewRequest> {
    let mut grpc_req = tonic::Request::new(proto::GetMeshViewRequest {
        validators_only,
        ttl: 0,
        visited_peer_ids: vec![],
    });
    if let Some(auth) = headers.get("authorization") {
        if let Ok(s) = auth.to_str() {
            if let Ok(v) = MetadataValue::from_str(s) {
                grpc_req.metadata_mut().insert("authorization", v);
            }
        }
    }
    grpc_req
}

// Shared response builders for the mesh endpoints (local view + crawl topology).
fn text_plain_ok(body: String) -> Response<BoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/plain; charset=utf-8")
        .body(Full::new(Bytes::from(body)).boxed())
        .unwrap()
}

fn json_ok(json: serde_json::Value) -> Response<BoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&json).unwrap())).boxed())
        .unwrap()
}

fn html_ok(body: &'static str) -> Response<BoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/html; charset=utf-8")
        // The page is static, but the data it fetches is admin-gated — don't let
        // a shared cache hold it.
        .header("cache-control", "no-store")
        .body(Full::new(Bytes::from(body)).boxed())
        .unwrap()
}

fn mesh_error_response(status: tonic::Status) -> Response<BoxBody<Bytes, Infallible>> {
    // Deliberately no `WWW-Authenticate` header: the dashboard collects
    // credentials in its own form, and a challenge header would make the browser
    // pop a redundant native Basic-auth modal. The page's fetch() handles the
    // 401 body itself.
    let code = if status.code() == tonic::Code::Unauthenticated {
        StatusCode::UNAUTHORIZED
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    let err = ErrorResponse {
        error: status.message().to_string(),
        error_detail: None,
        status: None,
    };
    Response::builder()
        .status(code)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())).boxed())
        .unwrap()
}

// Implementation struct
pub struct HubHttpServiceImpl<T: HubService> {
    pub service: Arc<T>,
}

impl<T: HubService> Clone for HubHttpServiceImpl<T> {
    fn clone(&self) -> Self {
        HubHttpServiceImpl {
            service: Arc::clone(&self.service),
        }
    }
}

fn map_get_info_response_to_json_info_response(
    info_response: proto::GetInfoResponse,
) -> Result<InfoResponse, ErrorResponse> {
    Ok(InfoResponse {
        db_stats: info_response.db_stats.map(|db_stats| DbStats {
            num_messages: db_stats.num_messages,
            num_fid_registrations: db_stats.num_fid_registrations,
            approx_size: db_stats.approx_size,
        }),
        num_shards: info_response.num_shards,
        peer_id: info_response.peer_id,
        version: info_response.version,
        next_engine_version_timestamp: info_response.next_engine_version_timestamp,
        shard_infos: info_response
            .shard_infos
            .iter()
            .map(|shard_info| ShardInfo {
                shard_id: shard_info.shard_id,
                max_height: shard_info.max_height,
                num_messages: shard_info.num_messages,
                num_fid_registrations: shard_info.num_fid_registrations,
                approx_size: shard_info.approx_size,
                block_delay: shard_info.block_delay,
                mempool_size: shard_info.mempool_size,
            })
            .collect(),
    })
}

fn map_proto_cast_add_body_to_json_cast_add_body(
    cast_add_body: proto::CastAddBody,
) -> Result<CastAddBody, ErrorResponse> {
    Ok(CastAddBody {
        embeds_deprecated: cast_add_body.embeds_deprecated,
        mentions: cast_add_body.mentions,
        parent_cast_id: cast_add_body.parent.clone().map_or_else(
            || None,
            |p| match p {
                proto::cast_add_body::Parent::ParentCastId(cast_id) => Some(CastId {
                    fid: cast_id.fid,
                    hash: format!("0x{}", hex::encode(cast_id.hash)),
                }),
                proto::cast_add_body::Parent::ParentUrl(_) => None,
            },
        ),
        parent_url: cast_add_body.parent.clone().map_or_else(
            || None,
            |p| match p {
                proto::cast_add_body::Parent::ParentCastId(_) => None,
                proto::cast_add_body::Parent::ParentUrl(url) => Some(url),
            },
        ),
        text: cast_add_body.text,
        embeds: cast_add_body
            .embeds
            .iter()
            .map(|e| match &e.embed {
                Some(embed::Embed::CastId(cast_id)) => EmbedUrlOrCastId::CastId(EmbedCastId {
                    cast_id: CastId {
                        fid: cast_id.fid,
                        hash: format!("0x{}", hex::encode(cast_id.hash.clone())),
                    },
                }),
                Some(embed::Embed::Url(url)) => EmbedUrlOrCastId::Url(EmbedUrl {
                    url: url.to_string(),
                }),
                None => EmbedUrlOrCastId::Url(EmbedUrl {
                    url: "".to_string(),
                }), // This arm never executes
            })
            .collect(),
        mentions_positions: cast_add_body.mentions_positions,
        cast_type: CastType::try_from(cast_add_body.r#type)
            .map(|t| t.as_str_name().to_string())
            .map_err(|_| ErrorResponse {
                error: "Invalid cast type".to_string(),
                error_detail: None,
                status: None,
            })?,
        format_version: (cast_add_body.format_version > 0).then_some(cast_add_body.format_version),
        chain: cast_add_body.chain.map(|chain| ChainCast {
            root: chain.root.map(|root| CastId {
                fid: root.fid,
                hash: format!("0x{}", hex::encode(root.hash)),
            }),
            index: chain.index,
            count: chain.count,
        }),
    })
}

fn map_proto_link_body_to_json_link_body(
    link_body: proto::LinkBody,
) -> Result<LinkBody, ErrorResponse> {
    Ok(LinkBody {
        link_type: link_body.r#type,
        display_timestamp: link_body.display_timestamp,
        target_fid: link_body.target.map_or_else(
            || {
                Err(ErrorResponse {
                    error: "Invalid link target".to_string(),
                    error_detail: None,
                    status: None,
                })
            },
            |t| match t {
                Target::TargetFid(fid) => Ok(fid),
            },
        )?,
    })
}

fn map_proto_link_compact_body_to_json_link_compact_body(
    link_compact_body: proto::LinkCompactStateBody,
) -> Result<LinkCompactStateBody, ErrorResponse> {
    Ok(LinkCompactStateBody {
        link_compact_type: link_compact_body.r#type,
        target_fids: link_compact_body.target_fids,
    })
}

fn map_proto_reaction_body_to_json_reaction_body(
    reaction_body: proto::ReactionBody,
) -> Result<ReactionBody, ErrorResponse> {
    Ok(ReactionBody {
        reaction_type: ReactionType::try_from(reaction_body.r#type)
            .map_err(|_| ErrorResponse {
                error: "Invalid reaction type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
        target_cast_id: reaction_body.target.clone().map_or_else(
            || None,
            |t| match t {
                proto::reaction_body::Target::TargetCastId(cast_id) => Some(CastId {
                    fid: cast_id.fid,
                    hash: format!("0x{}", hex::encode(cast_id.hash)),
                }),
                proto::reaction_body::Target::TargetUrl(_) => None,
            },
        ),
        target_url: reaction_body.target.clone().map_or_else(
            || None,
            |t| match t {
                proto::reaction_body::Target::TargetCastId(_) => None,
                proto::reaction_body::Target::TargetUrl(url) => Some(url),
            },
        ),
    })
}

fn map_proto_user_data_body_to_json_user_data_body(
    user_data_body: proto::UserDataBody,
) -> Result<UserDataBody, ErrorResponse> {
    Ok(UserDataBody {
        user_data_type: UserDataType::try_from(user_data_body.r#type)
            .map_err(|_| ErrorResponse {
                error: "Invalid user data type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
        value: user_data_body.value,
    })
}

fn map_proto_username_proof_body_to_json_username_proof_body(
    username_proof_body: proto::UserNameProof,
) -> Result<UsernameProofBody, ErrorResponse> {
    Ok(UsernameProofBody {
        username_proof_type: UserNameType::try_from(username_proof_body.r#type)
            .map_err(|_| ErrorResponse {
                error: "Invalid username proof type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
        timestamp: username_proof_body.timestamp,
        name: std::str::from_utf8(&username_proof_body.name)
            .map_err(|_| ErrorResponse {
                error: "Invalid name".to_string(),
                error_detail: None,
                status: None,
            })?
            .to_string(),
        owner: format!("0x{}", hex::encode(username_proof_body.owner)),
        signature: username_proof_body.signature,
        fid: username_proof_body.fid,
    })
}

fn map_proto_verification_add_body_to_json_verification_add_body(
    verification_add_address_body: proto::VerificationAddAddressBody,
) -> Result<VerificationAddAddressBody, ErrorResponse> {
    Ok(VerificationAddAddressBody {
        address: if verification_add_address_body.protocol == 0 {
            format!("0x{}", hex::encode(verification_add_address_body.address))
        } else {
            bs58::encode(verification_add_address_body.address).into_string()
        },
        claim_signature: verification_add_address_body.claim_signature,
        block_hash: if verification_add_address_body.protocol == 0 {
            format!(
                "0x{}",
                hex::encode(verification_add_address_body.block_hash)
            )
        } else {
            bs58::encode(verification_add_address_body.block_hash).into_string()
        },
        verification_type: verification_add_address_body.verification_type,
        chain_id: verification_add_address_body.chain_id,
        protocol: Protocol::try_from(verification_add_address_body.protocol)
            .map_err(|_| ErrorResponse {
                error: "Invalid protocol type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
    })
}

fn map_proto_verification_remove_body_to_json_verification_remove_body(
    verification_remove_body: proto::VerificationRemoveBody,
) -> Result<VerificationRemoveBody, ErrorResponse> {
    Ok(VerificationRemoveBody {
        address: if verification_remove_body.protocol == 0 {
            format!("0x{}", hex::encode(verification_remove_body.address))
        } else {
            bs58::encode(verification_remove_body.address).into_string()
        },
        protocol: Protocol::try_from(verification_remove_body.protocol)
            .map_err(|_| ErrorResponse {
                error: "Invalid protocol type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
    })
}

fn map_proto_lend_storage_body_to_json_lend_storage_body(
    lend_storage_body: proto::LendStorageBody,
) -> Result<LendStorageBody, ErrorResponse> {
    Ok(LendStorageBody {
        to_fid: lend_storage_body.to_fid,
        num_units: lend_storage_body.num_units,
        unit_type: match lend_storage_body.unit_type {
            2 => StorageUnitType::UnitType2025,
            1 => StorageUnitType::UnitType2024,
            _ => StorageUnitType::UnitTypeLegacy,
        },
    })
}

fn map_proto_key_add_body_to_json_key_add_body(
    key_add_body: proto::KeyAddBody,
) -> Result<KeyAddBody, ErrorResponse> {
    // Mirror the Signer mapper: scopes are raw `MessageType` ints over the wire;
    // expand to variant names and drop unknown ints (validation rejects unknown
    // scopes at merge time, so anything reaching here is a known variant).
    let scopes: Vec<String> = key_add_body
        .scopes
        .iter()
        .filter_map(|i| {
            MessageType::try_from(*i)
                .ok()
                .map(|t| t.as_str_name().to_string())
        })
        .collect();
    Ok(KeyAddBody {
        key: key_add_body.key,
        key_type: key_add_body.key_type,
        custody_signature: key_add_body.custody_signature,
        deadline: key_add_body.deadline,
        nonce: key_add_body.nonce,
        metadata: key_add_body.metadata,
        metadata_type: key_add_body.metadata_type,
        registration_tx_hash: key_add_body.registration_tx_hash,
        scopes,
        ttl: key_add_body.ttl,
    })
}

fn map_proto_key_remove_body_to_json_key_remove_body(
    key_remove_body: proto::KeyRemoveBody,
) -> Result<KeyRemoveBody, ErrorResponse> {
    Ok(KeyRemoveBody {
        key: key_remove_body.key,
        signature: key_remove_body.signature,
        signature_type: key_remove_body.signature_type,
        deadline: key_remove_body.deadline,
        nonce: key_remove_body.nonce,
    })
}

fn map_proto_casting_mode_to_json_casting_mode(
    casting_mode: i32,
) -> Result<CastingMode, ErrorResponse> {
    Ok(
        match proto::CastingMode::try_from(casting_mode).map_err(|_| ErrorResponse {
            error: "Invalid casting mode".to_string(),
            error_detail: None,
            status: None,
        })? {
            proto::CastingMode::None => CastingMode::CASTING_MODE_NONE,
            proto::CastingMode::Everyone => CastingMode::CASTING_MODE_EVERYONE,
            proto::CastingMode::MembersOnly => CastingMode::CASTING_MODE_MEMBERS_ONLY,
            proto::CastingMode::Recommended => CastingMode::CASTING_MODE_RECOMMENDED,
        },
    )
}

fn map_proto_membership_mode_to_json_membership_mode(
    membership_mode: i32,
) -> Result<MembershipMode, ErrorResponse> {
    Ok(
        match proto::MembershipMode::try_from(membership_mode).map_err(|_| ErrorResponse {
            error: "Invalid membership mode".to_string(),
            error_detail: None,
            status: None,
        })? {
            proto::MembershipMode::None => MembershipMode::MEMBERSHIP_MODE_NONE,
            proto::MembershipMode::Open => MembershipMode::MEMBERSHIP_MODE_OPEN,
            proto::MembershipMode::Approval => MembershipMode::MEMBERSHIP_MODE_APPROVAL,
        },
    )
}

fn map_proto_channel_member_action_to_json_channel_member_action(
    action: i32,
) -> Result<ChannelMemberAction, ErrorResponse> {
    Ok(
        match proto::ChannelMemberAction::try_from(action).map_err(|_| ErrorResponse {
            error: "Invalid channel member action".to_string(),
            error_detail: None,
            status: None,
        })? {
            proto::ChannelMemberAction::None => ChannelMemberAction::CHANNEL_MEMBER_ACTION_NONE,
            proto::ChannelMemberAction::AddMember => {
                ChannelMemberAction::CHANNEL_MEMBER_ACTION_ADD_MEMBER
            }
            proto::ChannelMemberAction::RemoveMember => {
                ChannelMemberAction::CHANNEL_MEMBER_ACTION_REMOVE_MEMBER
            }
            proto::ChannelMemberAction::AddModerator => {
                ChannelMemberAction::CHANNEL_MEMBER_ACTION_ADD_MODERATOR
            }
            proto::ChannelMemberAction::RemoveModerator => {
                ChannelMemberAction::CHANNEL_MEMBER_ACTION_REMOVE_MODERATOR
            }
            proto::ChannelMemberAction::Ban => ChannelMemberAction::CHANNEL_MEMBER_ACTION_BAN,
            proto::ChannelMemberAction::Unban => ChannelMemberAction::CHANNEL_MEMBER_ACTION_UNBAN,
        },
    )
}

fn map_proto_channel_moderate_action_to_json_channel_moderate_action(
    action: i32,
) -> Result<ChannelModerateAction, ErrorResponse> {
    Ok(
        match proto::ChannelModerateAction::try_from(action).map_err(|_| ErrorResponse {
            error: "Invalid channel moderate action".to_string(),
            error_detail: None,
            status: None,
        })? {
            proto::ChannelModerateAction::None => {
                ChannelModerateAction::CHANNEL_MODERATE_ACTION_NONE
            }
            proto::ChannelModerateAction::Hide => {
                ChannelModerateAction::CHANNEL_MODERATE_ACTION_HIDE
            }
            proto::ChannelModerateAction::Unhide => {
                ChannelModerateAction::CHANNEL_MODERATE_ACTION_UNHIDE
            }
        },
    )
}

fn map_proto_channel_update_body_to_json_channel_update_body(
    body: proto::ChannelUpdateBody,
) -> Result<ChannelUpdateBody, ErrorResponse> {
    Ok(ChannelUpdateBody {
        channel_id: body.channel_id,
        name: body.name,
        description: body.description,
        image_url: body.image_url,
        header: body.header,
        rules: body.rules,
        casting_mode: body
            .casting_mode
            .map(map_proto_casting_mode_to_json_casting_mode)
            .transpose()?,
        membership_mode: body
            .membership_mode
            .map(map_proto_membership_mode_to_json_membership_mode)
            .transpose()?,
    })
}

fn map_proto_channel_member_body_to_json_channel_member_body(
    body: proto::ChannelMemberBody,
) -> Result<ChannelMemberBody, ErrorResponse> {
    Ok(ChannelMemberBody {
        channel_id: body.channel_id,
        fid: body.fid,
        action: map_proto_channel_member_action_to_json_channel_member_action(body.action)?,
    })
}

fn map_proto_channel_pin_body_to_json_channel_pin_body(
    body: proto::ChannelPinBody,
) -> ChannelPinBody {
    ChannelPinBody {
        channel_id: body.channel_id,
        cast_hash: body.cast_hash,
    }
}

fn map_proto_channel_moderate_body_to_json_channel_moderate_body(
    body: proto::ChannelModerateBody,
) -> Result<ChannelModerateBody, ErrorResponse> {
    Ok(ChannelModerateBody {
        channel_id: body.channel_id,
        cast_hash: body.cast_hash,
        action: map_proto_channel_moderate_action_to_json_channel_moderate_action(body.action)?,
    })
}

fn map_proto_message_data_without_body(
    message_type: i32,
    fid: u64,
    timestamp: u32,
    network: i32,
) -> Result<MessageData, ErrorResponse> {
    Ok(MessageData {
        message_type: MessageType::try_from(message_type)
            .map_err(|_| ErrorResponse {
                error: "Invalid message type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
        fid,
        timestamp,
        network: FarcasterNetwork::try_from(network)
            .map_err(|_| ErrorResponse {
                error: "Invalid network".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
        cast_add_body: None,
        cast_remove_body: None,
        reaction_body: None,
        verification_add_address_body: None,
        verification_remove_body: None,
        user_data_body: None,
        link_body: None,
        username_proof_body: None,
        frame_action_body: None,
        link_compact_state_body: None,
        lend_storage_body: None,
        key_add_body: None,
        key_remove_body: None,
        channel_update_body: None,
        channel_member_body: None,
        channel_pin_body: None,
        channel_moderate_body: None,
    })
}

fn map_proto_message_data_to_json_message_data(
    message_data: proto::MessageData,
) -> Result<MessageData, ErrorResponse> {
    match message_data.body {
        Some(Body::CastAddBody(cast_add_body)) => {
            let result = map_proto_cast_add_body_to_json_cast_add_body(cast_add_body)?;
            Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: Some(result),
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            })
        }
        Some(Body::CastRemoveBody(cast_remove_body)) => Ok(MessageData {
            message_type: MessageType::try_from(message_data.r#type)
                .map_err(|_| ErrorResponse {
                    error: "Invalid message type".to_string(),
                    error_detail: None,
                    status: None,
                })?
                .as_str_name()
                .to_owned(),
            fid: message_data.fid,
            network: FarcasterNetwork::try_from(message_data.network)
                .map_err(|_| ErrorResponse {
                    error: "Invalid network".to_string(),
                    error_detail: None,
                    status: None,
                })?
                .as_str_name()
                .to_owned(),
            timestamp: message_data.timestamp,
            cast_add_body: None,
            cast_remove_body: Some(CastRemoveBody {
                target_hash: cast_remove_body.target_hash,
            }),
            reaction_body: None,
            verification_add_address_body: None,
            verification_remove_body: None,
            user_data_body: None,
            link_body: None,
            username_proof_body: None,
            frame_action_body: None,
            link_compact_state_body: None,
            lend_storage_body: None,
            key_add_body: None,
            key_remove_body: None,
            channel_update_body: None,
            channel_member_body: None,
            channel_pin_body: None,
            channel_moderate_body: None,
        }),
        Some(Body::FrameActionBody(frame_action_body)) => {
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: Some(FrameActionBody {
                    url: frame_action_body.url,
                    button_index: frame_action_body.button_index,
                    cast_id: frame_action_body.cast_id.map(|cast_id| CastId {
                        fid: cast_id.fid,
                        hash: format!("0x{}", hex::encode(cast_id.hash)),
                    }),
                    input_text: frame_action_body.input_text,
                    state: frame_action_body.state,
                    transaction_id: frame_action_body.transaction_id,
                    address: frame_action_body.address,
                }),
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::LinkBody(link_body)) => {
            let result = map_proto_link_body_to_json_link_body(link_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: Some(result),
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::LinkCompactStateBody(link_compact_state_body)) => {
            let result =
                map_proto_link_compact_body_to_json_link_compact_body(link_compact_state_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                lend_storage_body: None,
                link_compact_state_body: Some(result),
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::ReactionBody(reaction_body)) => {
            let result = map_proto_reaction_body_to_json_reaction_body(reaction_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: Some(result),
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::UserDataBody(user_data_body)) => {
            let result = map_proto_user_data_body_to_json_user_data_body(user_data_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: Some(result),
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::UsernameProofBody(username_proof_body)) => {
            let result =
                map_proto_username_proof_body_to_json_username_proof_body(username_proof_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: Some(result),
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::VerificationAddAddressBody(verification_add_address_body)) => {
            let result = map_proto_verification_add_body_to_json_verification_add_body(
                verification_add_address_body,
            )?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: Some(result),
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::VerificationRemoveBody(verification_remove_body)) => {
            let result = map_proto_verification_remove_body_to_json_verification_remove_body(
                verification_remove_body,
            )?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: Some(result),
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::LendStorageBody(lend_storage_body)) => {
            let result = map_proto_lend_storage_body_to_json_lend_storage_body(lend_storage_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: Some(result),
                key_add_body: None,
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::KeyAddBody(key_add_body)) => {
            let result = map_proto_key_add_body_to_json_key_add_body(key_add_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: Some(result),
                key_remove_body: None,
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::KeyRemoveBody(key_remove_body)) => {
            let result = map_proto_key_remove_body_to_json_key_remove_body(key_remove_body)?;
            return Ok(MessageData {
                message_type: MessageType::try_from(message_data.r#type)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid message type".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                fid: message_data.fid,
                network: FarcasterNetwork::try_from(message_data.network)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid network".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                timestamp: message_data.timestamp,
                cast_add_body: None,
                cast_remove_body: None,
                reaction_body: None,
                verification_add_address_body: None,
                verification_remove_body: None,
                user_data_body: None,
                link_body: None,
                username_proof_body: None,
                frame_action_body: None,
                link_compact_state_body: None,
                lend_storage_body: None,
                key_add_body: None,
                key_remove_body: Some(result),
                channel_update_body: None,
                channel_member_body: None,
                channel_pin_body: None,
                channel_moderate_body: None,
            });
        }
        Some(Body::ChannelUpdateBody(body)) => {
            let mut result = map_proto_message_data_without_body(
                message_data.r#type,
                message_data.fid,
                message_data.timestamp,
                message_data.network,
            )?;
            result.channel_update_body = Some(
                map_proto_channel_update_body_to_json_channel_update_body(body)?,
            );
            Ok(result)
        }
        Some(Body::ChannelMemberBody(body)) => {
            let mut result = map_proto_message_data_without_body(
                message_data.r#type,
                message_data.fid,
                message_data.timestamp,
                message_data.network,
            )?;
            result.channel_member_body = Some(
                map_proto_channel_member_body_to_json_channel_member_body(body)?,
            );
            Ok(result)
        }
        Some(Body::ChannelPinBody(body)) => {
            let mut result = map_proto_message_data_without_body(
                message_data.r#type,
                message_data.fid,
                message_data.timestamp,
                message_data.network,
            )?;
            result.channel_pin_body =
                Some(map_proto_channel_pin_body_to_json_channel_pin_body(body));
            Ok(result)
        }
        Some(Body::ChannelModerateBody(body)) => {
            let mut result = map_proto_message_data_without_body(
                message_data.r#type,
                message_data.fid,
                message_data.timestamp,
                message_data.network,
            )?;
            result.channel_moderate_body =
                Some(map_proto_channel_moderate_body_to_json_channel_moderate_body(body)?);
            Ok(result)
        }
        None => Err(ErrorResponse {
            error: "No message data".to_string(),
            error_detail: None,
            status: None,
        }),
    }
}

fn map_proto_message_to_json_message(
    mut message: proto::Message,
) -> Result<Message, ErrorResponse> {
    // Map the signed `data_bytes` when present: HTTP has no `data_bytes`, and before ChainedCasts a
    // block's `data` has no `format_version` or `chain`.
    let block_data = message.data.take();
    message_bytes_decode(&mut message);
    match message.data.or(block_data) {
        Some(message_data) => {
            let result = map_proto_message_data_to_json_message_data(message_data)?;
            Ok(Message {
                data: result,
                hash: format!("0x{}", hex::encode(message.hash)),
                hash_scheme: HashScheme::try_from(message.hash_scheme)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid hash scheme".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                signature: message.signature,
                signature_scheme: SignatureScheme::try_from(message.signature_scheme)
                    .map_err(|_| ErrorResponse {
                        error: "Invalid signature scheme".to_string(),
                        error_detail: None,
                        status: None,
                    })?
                    .as_str_name()
                    .to_owned(),
                signer: format!("0x{}", hex::encode(message.signer)),
            })
        }
        None => Err(ErrorResponse {
            error: "No message data".to_string(),
            error_detail: None,
            status: None,
        }),
    }
}

fn map_proto_messages_response_to_json_paged_response(
    messages_response: proto::MessagesResponse,
) -> Result<PagedResponse, ErrorResponse> {
    Ok(PagedResponse {
        messages: messages_response
            .messages
            .iter()
            .map(|m| map_proto_message_to_json_message(m.clone()).unwrap())
            .collect(),
        next_page_token: Some(
            messages_response
                .next_page_token
                .map(|t| BASE64_STANDARD.encode(t))
                .unwrap_or_else(|| "".to_string()),
        ),
    })
}

fn map_proto_on_chain_event_to_json_on_chain_event(
    onchain_event: proto::OnChainEvent,
) -> Result<OnChainEvent, ErrorResponse> {
    let mut signer_event_body: Option<SignerEventBody> = None;
    let mut signer_migrated_event_body: Option<SignerMigratedEventBody> = None;
    let mut id_register_event_body: Option<IdRegisterEventBody> = None;
    let mut storage_rent_event_body: Option<StorageRentEventBody> = None;
    let mut tier_purchase_event_body: Option<TierPurchaseEventBody> = None;
    let mut channel_register_event_body: Option<ChannelRegisterEventBody> = None;
    match &onchain_event.body {
        None => {}
        Some(on_chain_event::Body::ChannelRegisterEventBody(body)) => {
            channel_register_event_body = Some(ChannelRegisterEventBody {
                channel_key: body.channel_key.clone(),
                expiry: body.expiry,
                owner_address: body.owner_address.clone(),
                event_type: match body.event_type {
                    1 => ChannelRegisterEventType::CHANNEL_REGISTER_EVENT_TYPE_REGISTER,
                    2 => ChannelRegisterEventType::CHANNEL_REGISTER_EVENT_TYPE_RENEW,
                    3 => ChannelRegisterEventType::CHANNEL_REGISTER_EVENT_TYPE_TRANSFER,
                    _ => ChannelRegisterEventType::CHANNEL_REGISTER_EVENT_TYPE_NONE,
                },
                label: body.label.clone(),
            });
        }
        Some(on_chain_event::Body::SignerEventBody(body)) => {
            signer_event_body = Some(SignerEventBody {
                key: body.key.clone(),
                key_type: body.key_type,
                event_type: match body.event_type {
                    1 => SignerEventType::SIGNER_EVENT_TYPE_ADD,
                    2 => SignerEventType::SIGNER_EVENT_TYPE_REMOVE,
                    3 => SignerEventType::SIGNER_EVENT_TYPE_ADMIN_RESET,
                    _ => SignerEventType::SIGNER_EVENT_TYPE_NONE,
                },
                metadata: body.metadata.clone(),
                metadata_type: body.metadata_type,
            });
        }
        Some(on_chain_event::Body::SignerMigratedEventBody(body)) => {
            signer_migrated_event_body = Some(SignerMigratedEventBody {
                migrated_at: body.migrated_at,
            });
        }
        Some(on_chain_event::Body::IdRegisterEventBody(body)) => {
            id_register_event_body = Some(IdRegisterEventBody {
                to: body.to.clone(),
                event_type: match body.event_type {
                    1 => IdRegisterEventType::Register,
                    2 => IdRegisterEventType::Transfer,
                    3 => IdRegisterEventType::ChangeRecovery,
                    _ => IdRegisterEventType::None,
                },
                from: body.from.clone(),
                recovery_address: body.recovery_address.clone(),
            });
        }
        Some(on_chain_event::Body::StorageRentEventBody(body)) => {
            storage_rent_event_body = Some(StorageRentEventBody {
                payer: body.payer.clone(),
                units: body.units,
                expiry: body.expiry,
            });
        }
        Some(on_chain_event::Body::TierPurchaseEventBody(body)) => {
            tier_purchase_event_body = Some(TierPurchaseEventBody {
                payer: body.payer.clone(),
                for_days: body.for_days,
                tier_type: match body.tier_type {
                    1 => TierType::Pro,
                    _ => TierType::None,
                },
            })
        }
    }
    Ok(OnChainEvent {
        r#type: match onchain_event.r#type {
            1 => OnChainEventType::EVENT_TYPE_SIGNER,
            2 => OnChainEventType::EVENT_TYPE_SIGNER_MIGRATED,
            3 => OnChainEventType::EVENT_TYPE_ID_REGISTER,
            4 => OnChainEventType::EVENT_TYPE_STORAGE_RENT,
            5 => OnChainEventType::EVENT_TYPE_TIER_PURCHASE,
            6 => OnChainEventType::EVENT_TYPE_CHANNEL_REGISTER,
            _ => OnChainEventType::EVENT_TYPE_NONE,
        },
        chain_id: onchain_event.chain_id,
        block_number: onchain_event.block_number,
        block_hash: onchain_event.block_hash.clone(),
        block_timestamp: onchain_event.block_timestamp,
        transaction_hash: onchain_event.transaction_hash.clone(),
        log_index: onchain_event.log_index,
        fid: onchain_event.fid,
        tx_index: onchain_event.tx_index,
        version: onchain_event.version,
        signer_event_body,
        signer_migrated_event_body,
        id_register_event_body,
        storage_rent_event_body,
        tier_purchase_event_body,
        channel_register_event_body,
    })
}

fn map_proto_signer_to_json_signer(proto_signer: proto::Signer) -> Result<Signer, ErrorResponse> {
    // Scopes go over the wire as raw `MessageType` ints (mirrors
    // KeyAddBody.scopes); the HTTP layer expands them into named-variant
    // strings so JSON consumers don't need a parallel enum table. Unknown
    // ints are dropped rather than rejected — the engine validates scope
    // values at KEY_ADD-merge time, so by the time a signer reaches this
    // mapper any unknown int would have to be a future protobuf addition.
    let scopes: Vec<String> = proto_signer
        .scopes
        .iter()
        .filter_map(|i| {
            MessageType::try_from(*i)
                .ok()
                .map(|t| t.as_str_name().to_string())
        })
        .collect();

    let onchain_event = match proto_signer.onchain_event {
        Some(event) => Some(map_proto_on_chain_event_to_json_on_chain_event(event)?),
        None => None,
    };

    Ok(Signer {
        source: match proto_signer.source {
            1 => SignerSource::SIGNER_SOURCE_ONCHAIN,
            2 => SignerSource::SIGNER_SOURCE_OFFCHAIN,
            _ => SignerSource::SIGNER_SOURCE_NONE,
        },
        key: proto_signer.key,
        key_type: proto_signer.key_type,
        fid: proto_signer.fid,
        added_at: proto_signer.added_at,
        last_used_at: proto_signer.last_used_at,
        ttl: proto_signer.ttl,
        expires_at: proto_signer.expires_at,
        scopes,
        request_fid: proto_signer.request_fid,
        nonce: proto_signer.nonce,
        onchain_event,
    })
}

pub fn map_proto_hub_event_to_json_hub_event(
    hub_event: proto::HubEvent,
) -> Result<HubEvent, ErrorResponse> {
    let mut merge_message_body: Option<MergeMessageBody> = None;
    let mut prune_message_body: Option<PruneMessageBody> = None;
    let mut revoke_message_body: Option<RevokeMessageBody> = None;
    let mut merge_username_proof_body: Option<MergeUsernameProofBody> = None;
    let mut merge_on_chain_event_body: Option<MergeOnChainEventBody> = None;
    let mut merge_failure_body: Option<MergeFailureBody> = None;
    let mut block_confirmed_body: Option<BlockConfirmedBody> = None;
    let mut channel_owner_change_hint_body: Option<ChannelOwnerChangeHintBody> = None;
    match &hub_event.body {
        None => {}
        Some(hub_event::Body::MergeMessageBody(body)) => {
            merge_message_body = body.message.clone().map(|msg| MergeMessageBody {
                message: map_proto_message_to_json_message(msg).unwrap(),
                deleted_messages: body
                    .deleted_messages
                    .iter()
                    .map(|m| map_proto_message_to_json_message(m.clone()).unwrap())
                    .collect(),
            });
        }
        Some(hub_event::Body::PruneMessageBody(body)) => {
            prune_message_body = body.message.clone().map(|msg| PruneMessageBody {
                message: map_proto_message_to_json_message(msg).unwrap(),
            })
        }
        Some(hub_event::Body::RevokeMessageBody(body)) => {
            revoke_message_body = body.message.clone().map(|msg| RevokeMessageBody {
                message: map_proto_message_to_json_message(msg).unwrap(),
            })
        }
        Some(hub_event::Body::MergeUsernameProofBody(body)) => {
            let username_proof_body = body
                .username_proof
                .clone()
                .map(|u| map_proto_username_proof_body_to_json_username_proof_body(u).unwrap());
            let username_proof_message = body
                .username_proof_message
                .clone()
                .map(|msg| map_proto_message_to_json_message(msg).unwrap());
            let deleted_username_proof_body = body
                .deleted_username_proof
                .clone()
                .map(|u| map_proto_username_proof_body_to_json_username_proof_body(u).unwrap());
            let deleted_username_proof_message = body
                .deleted_username_proof_message
                .clone()
                .map(|msg| map_proto_message_to_json_message(msg).unwrap());

            merge_username_proof_body = Some(MergeUsernameProofBody {
                username_proof: username_proof_body,
                username_proof_message,
                deleted_username_proof: deleted_username_proof_body,
                deleted_username_proof_message,
            });
        }
        Some(hub_event::Body::MergeOnChainEventBody(body)) => {
            merge_on_chain_event_body =
                body.on_chain_event.clone().map(|e| MergeOnChainEventBody {
                    on_chain_event: map_proto_on_chain_event_to_json_on_chain_event(e).unwrap(),
                });
        }
        Some(hub_event::Body::MergeFailure(body)) => {
            merge_failure_body = body.message.clone().map(|msg| MergeFailureBody {
                message: map_proto_message_to_json_message(msg).unwrap(),
                code: body.code.clone(),
                reason: body.reason.clone(),
            });
        }
        Some(hub_event::Body::BlockConfirmedBody(body)) => {
            block_confirmed_body = Some(BlockConfirmedBody {
                block_number: body.block_number,
                shard_index: body.shard_index,
                timestamp: body.timestamp,
                block_hash: body.block_hash.clone(),
                total_events: body.total_events,
            });
        }
        Some(hub_event::Body::ChannelOwnerChangeHintBody(body)) => {
            channel_owner_change_hint_body = Some(ChannelOwnerChangeHintBody {
                channel_key: body.channel_key.clone(),
                owner_address: body.owner_address.clone(),
                // Anchored to the proto enum (not raw ints) so a proto renumber/rename
                // fails to compile here instead of silently mis-mapping, and adding a
                // proto variant forces a decision at this arm. Runtime forward-compat is
                // preserved: an unset cause (None) or an integer a newer producer added
                // that this binary doesn't know (`Err`) both degrade to NONE.
                cause: match proto::ChannelOwnerChangeCause::try_from(body.cause) {
                    Ok(proto::ChannelOwnerChangeCause::Register) => {
                        ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_REGISTER
                    }
                    Ok(proto::ChannelOwnerChangeCause::Transfer) => {
                        ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_TRANSFER
                    }
                    Ok(proto::ChannelOwnerChangeCause::VerificationAdd) => {
                        ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_VERIFICATION_ADD
                    }
                    Ok(proto::ChannelOwnerChangeCause::VerificationRemove) => {
                        ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_VERIFICATION_REMOVE
                    }
                    Ok(proto::ChannelOwnerChangeCause::None) | Err(_) => {
                        ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_NONE
                    }
                },
            });
        }
    }

    Ok(HubEvent {
        hub_event_type: proto::HubEventType::try_from(hub_event.r#type)
            .map_err(|_| ErrorResponse {
                error: "Invalid hub event type".to_string(),
                error_detail: None,
                status: None,
            })?
            .as_str_name()
            .to_owned(),
        id: hub_event.id,
        merge_message_body,
        prune_message_body,
        revoke_message_body,
        merge_username_proof_body,
        merge_on_chain_event_body,
        merge_failure_body,
        block_confirmed_body,
        channel_owner_change_hint_body,
        block_number: hub_event.block_number,
        shard_index: hub_event.shard_index,
    })
}

// Service trait for type-safe request handling
#[async_trait]
pub trait HubHttpService {
    async fn get_info(&self, req: InfoRequest) -> Result<InfoResponse, ErrorResponse>;
    async fn get_fids(&self, req: GetFidsRequest) -> Result<GetFidsResponse, ErrorResponse>;
    async fn get_cast_by_id(&self, req: IdRequest) -> Result<Message, ErrorResponse>;
    async fn get_casts_by_fid(
        &self,
        req: FidTimestampRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_casts_by_mention(&self, req: FidRequest) -> Result<PagedResponse, ErrorResponse>;
    async fn get_casts_by_parent(
        &self,
        req: CastsByParentRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_reaction_by_id(&self, req: ReactionRequest) -> Result<Message, ErrorResponse>;
    async fn get_reactions_by_fid(
        &self,
        req: ReactionsByFidRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_reactions_by_cast(
        &self,
        req: ReactionsByCastRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_reactions_by_target(
        &self,
        req: ReactionsByTargetRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_link_by_id(&self, req: LinkRequest) -> Result<Message, ErrorResponse>;
    async fn get_links_by_fid(
        &self,
        req: LinksByFidRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_links_by_target_fid(
        &self,
        req: LinksByTargetRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_user_data_by_fid(&self, req: FidRequest) -> Result<PagedResponse, ErrorResponse>;
    async fn get_storage_limits_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<StorageLimitsResponse, ErrorResponse>;
    async fn get_user_name_proof_by_name(
        &self,
        req: UsernameProofRequest,
    ) -> Result<UserNameProof, ErrorResponse>;
    async fn get_user_name_proofs_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<UsernameProofsResponse, ErrorResponse>;
    async fn validate_message(
        &self,
        req: proto::Message,
    ) -> Result<ValidationResult, ErrorResponse>;
    async fn submit_message(
        &self,
        req: proto::Message,
        headers: HeaderMap<HeaderValue>,
    ) -> Result<Message, ErrorResponse>;
    async fn submit_bulk_messages(
        &self,
        req: proto::SubmitBulkMessagesRequest,
        headers: HeaderMap<HeaderValue>,
    ) -> Result<SubmitBulkMessagesResponse, ErrorResponse>;
    async fn get_verifications_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<PagedResponse, ErrorResponse>;
    async fn get_on_chain_signers_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<OnChainEventResponse, ErrorResponse>;
    async fn get_signer(&self, req: SignerHttpRequest) -> Result<SignerResponse, ErrorResponse>;
    async fn get_signers_by_fid(
        &self,
        req: SignersByFidHttpRequest,
    ) -> Result<SignersByFidResponse, ErrorResponse>;
    async fn get_on_chain_events_by_fid(
        &self,
        req: OnChainEventRequest,
    ) -> Result<OnChainEventResponse, ErrorResponse>;
    async fn get_channel_owner(
        &self,
        req: ChannelOwnerRequest,
    ) -> Result<ChannelOwnerResponse, ErrorResponse>;
    async fn get_channels_by_address(
        &self,
        req: ChannelsByAddressRequest,
    ) -> Result<ChannelsResponse, ErrorResponse>;
    async fn get_channels_by_fid(
        &self,
        req: ChannelsByFidRequest,
    ) -> Result<ChannelsResponse, ErrorResponse>;
    async fn get_channel_member(
        &self,
        req: ChannelMemberRequest,
    ) -> Result<ChannelMemberResponse, ErrorResponse>;
    async fn get_channel_members(
        &self,
        req: ChannelMembersRequest,
    ) -> Result<ChannelMembersResponse, ErrorResponse>;
    async fn get_channel_pin(
        &self,
        req: ChannelIdRequest,
    ) -> Result<ChannelPinResponse, ErrorResponse>;
    async fn get_channel_moderations(
        &self,
        req: ChannelModerationsRequest,
    ) -> Result<ChannelModerationsResponse, ErrorResponse>;
    async fn get_channel_metadata(
        &self,
        req: ChannelIdRequest,
    ) -> Result<ChannelMetadataResponse, ErrorResponse>;
    async fn get_channel_memberships_by_fid(
        &self,
        req: ChannelMembershipsByFidRequest,
    ) -> Result<ChannelMembershipsResponse, ErrorResponse>;
    async fn get_channel_followers(
        &self,
        req: ChannelFollowersRequest,
    ) -> Result<ChannelFollowersResponse, ErrorResponse>;
    async fn get_channel_follower_count(
        &self,
        req: ChannelFollowerCountRequest,
    ) -> Result<ChannelFollowerCountResponse, ErrorResponse>;
    async fn get_channel_follows(
        &self,
        req: ChannelFollowsRequest,
    ) -> Result<ChannelFollowsResponse, ErrorResponse>;
    async fn is_following_channel(
        &self,
        req: IsFollowingChannelRequest,
    ) -> Result<IsFollowingChannelResponse, ErrorResponse>;
    async fn get_fid_address_type(
        &self,
        req: FidAddressTypeRequest,
    ) -> Result<FidAddressTypeResponse, ErrorResponse>;
    async fn get_events(&self, req: EventsRequest) -> Result<EventsResponse, ErrorResponse>;
    async fn get_event_by_id(&self, req: EventRequest) -> Result<HubEvent, ErrorResponse>;
    async fn get_id_registry_on_chain_event_by_address(
        &self,
        req: IdRegistryEventByAddressRequest,
    ) -> Result<OnChainEvent, ErrorResponse>;
    async fn get_connected_peers(
        &self,
        req: GetConnectedPeersRequest,
    ) -> Result<GetConnectedPeersResponse, ErrorResponse>;
}

#[async_trait]
impl<T> HubHttpService for HubHttpServiceImpl<T>
where
    T: HubService,
{
    async fn get_info(&self, _request: InfoRequest) -> Result<InfoResponse, ErrorResponse> {
        let response = self
            .service
            .get_info(tonic::Request::<proto::GetInfoRequest>::new(
                proto::GetInfoRequest {},
            ))
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get info".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto = response.into_inner();
        map_get_info_response_to_json_info_response(proto)
    }

    async fn get_fids(&self, request: GetFidsRequest) -> Result<GetFidsResponse, ErrorResponse> {
        let response = self
            .service
            .get_fids(tonic::Request::<proto::FidsRequest>::new(
                request.to_proto(),
            ))
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get fids".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto = response.into_inner();

        Ok(GetFidsResponse {
            fids: proto.fids,
            next_page_token: proto.next_page_token.map(|t| BASE64_STANDARD.encode(t)),
        })
    }

    async fn get_cast_by_id(&self, req: IdRequest) -> Result<Message, ErrorResponse> {
        let fid = req.fid.parse::<u64>().map_err(|e| ErrorResponse {
            error: "Invalid fid".to_string(),
            error_detail: Some(e.to_string()),
            status: None,
        })?;

        let hash = hex::decode(&req.hash.replace("0x", "")).map_err(|e| ErrorResponse {
            error: "Invalid hash".to_string(),
            error_detail: Some(e.to_string()),
            status: None,
        })?;

        let service = &self.service;
        let response = service
            .get_cast(tonic::Request::<proto::CastId>::new(proto::CastId {
                fid,
                hash: hash.into(),
            }))
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get cast".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;

        let message = response.into_inner();
        return map_proto_message_to_json_message(message);
    }

    async fn get_casts_by_fid(
        &self,
        req: FidTimestampRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let response = service
            .get_all_cast_messages_by_fid(tonic::Request::<proto::FidTimestampRequest>::new(
                req.to_proto(),
            ))
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get casts".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;

        let response_body = response.into_inner();
        return map_proto_messages_response_to_json_paged_response(response_body);
    }

    async fn get_casts_by_mention(&self, req: FidRequest) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;

        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_casts_by_mention(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get casts by mention".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    async fn get_casts_by_parent(
        &self,
        req: CastsByParentRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let parent = if req.hash.is_some() && req.fid.is_some() {
            Ok(Some(casts_by_parent_request::Parent::ParentCastId(
                proto::CastId {
                    fid: req.fid.unwrap(),
                    hash: hex::decode(req.hash.clone().unwrap().replace("0x", "")).map_err(
                        |e| ErrorResponse {
                            error: "Invalid request".to_string(),
                            error_detail: Some(e.to_string()),
                            status: None,
                        },
                    )?,
                },
            )))
        } else if req.url.is_some() {
            Ok(Some(casts_by_parent_request::Parent::ParentUrl(
                req.url.clone().unwrap(),
            )))
        } else {
            Err(ErrorResponse {
                error: "Invalid request".to_string(),
                error_detail: Some(
                    "fid and hash must be specified or url must be specified".to_string(),
                ),
                status: None,
            })
        }?;

        let grpc_req = tonic::Request::new(req.to_proto(parent));
        let response = service
            .get_casts_by_parent(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get casts by mention".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;

        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    async fn get_reaction_by_id(&self, req: ReactionRequest) -> Result<Message, ErrorResponse> {
        let service = &self.service;
        let target = if req.target_fid.is_some() {
            let hash = if let Some(hash_str) = req.target_hash.as_deref() {
                hex::decode(hash_str.trim_start_matches("0x")).map_err(|e| ErrorResponse {
                    error: "Invalid hash".to_string(),
                    error_detail: Some(e.to_string()),
                    status: None,
                })?
            } else {
                Vec::new()
            };

            reaction_request::Target::TargetCastId(proto::CastId {
                fid: req.target_fid.expect("target fid not specified"),
                hash,
            })
        } else if req.target_url.is_some() {
            reaction_request::Target::TargetUrl(req.target_url.unwrap())
        } else {
            return Err(ErrorResponse {
                error: "target not specified".to_string(),
                error_detail: None,
                status: None,
            });
        };
        let grpc_req = tonic::Request::new(proto::ReactionRequest {
            fid: req.fid,
            reaction_type: req.reaction_type as i32,
            target: Some(target),
        });
        let response = service
            .get_reaction(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get reaction".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_msg = response.into_inner();
        map_proto_message_to_json_message(proto_msg)
    }

    /// GET /v1/reactionsByFid
    async fn get_reactions_by_fid(
        &self,
        req: ReactionsByFidRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_reactions_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get reactions by fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/reactionsByCast
    async fn get_reactions_by_cast(
        &self,
        req: ReactionsByCastRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let hash = if let Some(hash_str) = req.target_hash.as_deref() {
            hex::decode(hash_str.trim_start_matches("0x")).map_err(|e| ErrorResponse {
                error: "Invalid hash".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?
        } else {
            Vec::new()
        };

        let target = reactions_by_target_request::Target::TargetCastId(proto::CastId {
            fid: req.target_fid,
            hash,
        });

        let grpc_req = tonic::Request::new(req.to_proto(target));

        let response = self
            .service
            .get_reactions_by_target(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get reactions by cast".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;

        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/reactionsByTarget
    async fn get_reactions_by_target(
        &self,
        req: ReactionsByTargetRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let target = if req.target_cast_id.is_some() {
            let cast_id = req.target_cast_id.clone().unwrap();
            let hash = hex::decode(cast_id.hash.replace("0x", ""));
            if hash.is_err() {
                return Err(ErrorResponse {
                    error: hash.unwrap_err().to_string(),
                    error_detail: None,
                    status: None,
                });
            }
            reactions_by_target_request::Target::TargetCastId(proto::CastId {
                fid: cast_id.fid,
                hash: hash.unwrap(),
            })
        } else if req.target_url.is_some() {
            reactions_by_target_request::Target::TargetUrl(req.target_url.clone().unwrap())
        } else {
            return Err(ErrorResponse {
                error: "target not specified".to_string(),
                error_detail: None,
                status: None,
            });
        };
        let grpc_req = tonic::Request::new(req.to_proto(target));
        let response = service
            .get_reactions_by_target(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get reactions by target".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/linkById
    async fn get_link_by_id(&self, req: LinkRequest) -> Result<Message, ErrorResponse> {
        let service = &self.service;
        let target = if req.target_fid.is_some() {
            link_request::Target::TargetFid(req.target_fid.unwrap())
        } else {
            return Err(ErrorResponse {
                error: "target not specified".to_string(),
                error_detail: None,
                status: None,
            });
        };
        let grpc_req = tonic::Request::new(proto::LinkRequest {
            fid: req.fid,
            link_type: req.link_type,
            target: Some(target),
        });
        let response = service
            .get_link(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get link".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_msg = response.into_inner();
        map_proto_message_to_json_message(proto_msg)
    }

    /// GET /v1/linksByFid
    async fn get_links_by_fid(
        &self,
        req: LinksByFidRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_links_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get links by fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/linksByTargetFid
    /// (Assumes that this endpoint uses FidTimestampRequest to retrieve all link messages for a given target fid.)
    async fn get_links_by_target_fid(
        &self,
        req: LinksByTargetRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let target = if req.target_fid.is_some() {
            links_by_target_request::Target::TargetFid(req.target_fid.unwrap())
        } else {
            return Err(ErrorResponse {
                error: "target not specified".to_string(),
                error_detail: None,
                status: None,
            });
        };
        let grpc_req = tonic::Request::new(req.to_proto(target));
        let response = service
            .get_links_by_target(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get links by target fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/userDataByFid
    async fn get_user_data_by_fid(&self, req: FidRequest) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_user_data_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get user data by fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/storageLimitsByFid
    async fn get_storage_limits_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<StorageLimitsResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_current_storage_limits_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get storage limits".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let limits = response.into_inner();
        Ok(StorageLimitsResponse {
            limits: limits
                .limits
                .iter()
                .map(|l: &proto::StorageLimit| StorageLimit {
                    store_type: match l.store_type {
                        1 => StoreType::Casts,
                        2 => StoreType::Links,
                        3 => StoreType::Reactions,
                        4 => StoreType::UserData,
                        5 => StoreType::Verifications,
                        6 => StoreType::UsernameProofs,
                        _ => StoreType::None,
                    },
                    name: l.name.clone(),
                    limit: l.limit,
                    used: l.used,
                    earliest_timestamp: l.earliest_timestamp,
                    earliest_hash: l.earliest_hash.clone(),
                })
                .collect(),
            units: limits.units,
            unit_details: limits
                .unit_details
                .iter()
                .map(|u: &proto::StorageUnitDetails| StorageUnitDetails {
                    unit_size: u.unit_size,
                    unit_type: match u.unit_type {
                        2 => StorageUnitType::UnitType2025,
                        1 => StorageUnitType::UnitType2024,
                        _ => StorageUnitType::UnitTypeLegacy,
                    },
                })
                .collect(),
            tier_subscriptions: limits
                .tier_subscriptions
                .iter()
                .map(|d| TierDetails {
                    tier_type: match d.tier_type {
                        1 => TierType::Pro,
                        _ => TierType::None,
                    },
                    expires_at: d.expires_at,
                })
                .collect(),
        })
    }

    /// GET /v1/userNameProofByName
    async fn get_user_name_proof_by_name(
        &self,
        req: UsernameProofRequest,
    ) -> Result<UserNameProof, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(proto::UsernameProofRequest {
            name: req.name.into(),
        });
        let response = service
            .get_username_proof(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get username proof".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proof = response.into_inner();
        let proof_type = proof.r#type().as_str_name().to_owned();
        Ok(UserNameProof {
            timestamp: proof.timestamp,
            name: std::str::from_utf8(&proof.name.as_slice())
                .unwrap()
                .to_string(),
            owner: format!("0x{}", hex::encode(&proof.owner)),
            signature: proof.signature,
            fid: proof.fid,
            r#type: proof_type,
        })
    }

    /// GET /v1/userNameProofsByFid
    async fn get_user_name_proofs_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<UsernameProofsResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_user_name_proofs_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get username proofs".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proof = response.into_inner();
        Ok(UsernameProofsResponse {
            proofs: proof
                .proofs
                .iter()
                .map(|p| UserNameProof {
                    timestamp: p.timestamp,
                    name: std::str::from_utf8(&p.name.as_slice()).unwrap().to_string(),
                    owner: format!("0x{}", hex::encode(&p.owner)),
                    signature: p.signature.clone(),
                    fid: p.fid,
                    r#type: p.r#type().as_str_name().to_owned(),
                })
                .collect(),
        })
    }

    /// POST /v1/validateMessage
    async fn validate_message(
        &self,
        req: proto::Message,
    ) -> Result<ValidationResult, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req);
        let response = service
            .validate_message(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to validate message".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        return Ok(ValidationResult {
            valid: proto_resp.valid,
            message: Some(map_proto_message_to_json_message(
                proto_resp.message.unwrap(),
            )?),
        });
    }

    // POST /v1/submitMessage
    async fn submit_message(
        &self,
        req: proto::Message,
        headers: HeaderMap<HeaderValue>,
    ) -> Result<Message, ErrorResponse> {
        let service = &self.service;
        let mut grpc_req = tonic::Request::new(req);

        if let Some(auth) = headers.get("authorization") {
            match auth.to_str() {
                Err(err) => {
                    return Err(ErrorResponse {
                        error: "Invalid auth header".to_string(),
                        error_detail: Some(err.to_string()),
                        status: None,
                    })
                }
                Ok(auth) => {
                    grpc_req
                        .metadata_mut()
                        .append("authorization", MetadataValue::from_str(auth).unwrap());
                }
            }
        };

        let response = service
            .submit_message(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to submit message".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_message_to_json_message(proto_resp)
    }

    // POST /v1/submitBulkMessages
    async fn submit_bulk_messages(
        &self,
        req: proto::SubmitBulkMessagesRequest,
        headers: HeaderMap<HeaderValue>,
    ) -> Result<SubmitBulkMessagesResponse, ErrorResponse> {
        let service = &self.service;
        let mut grpc_req = tonic::Request::new(req);

        // Forward authorization header if present
        if let Some(auth) = headers.get("authorization") {
            match auth.to_str() {
                Err(err) => {
                    return Err(ErrorResponse {
                        error: "Invalid auth header".to_string(),
                        error_detail: Some(err.to_string()),
                        status: None,
                    })
                }
                Ok(auth) => {
                    grpc_req
                        .metadata_mut()
                        .append("authorization", MetadataValue::from_str(auth).unwrap());
                }
            }
        };

        let response = service
            .submit_bulk_messages(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to submit bulk messages".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;

        let proto_resp = response.into_inner();

        let mapped_responses = proto_resp
            .messages
            .into_iter()
            .map(|bulk_resp| match bulk_resp.response {
                Some(proto::bulk_message_response::Response::Message(msg)) => {
                    map_proto_message_to_json_message(msg).map(BulkMessageResponse::Message)
                }
                Some(proto::bulk_message_response::Response::MessageError(err)) => {
                    Ok(BulkMessageResponse::Error(MessageError {
                        hash: err.hash,
                        err_code: err.err_code,
                        message: err.message,
                    }))
                }
                None => Err(ErrorResponse {
                    error: "Invalid bulk message response from server".to_string(),
                    error_detail: None,
                    status: None,
                }),
            })
            .collect::<Result<Vec<BulkMessageResponse>, _>>()?;

        Ok(SubmitBulkMessagesResponse {
            messages: mapped_responses,
        })
    }

    /// GET /v1/verificationsByFid
    async fn get_verifications_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<PagedResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_verifications_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get verifications by fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        map_proto_messages_response_to_json_paged_response(proto_resp)
    }

    /// GET /v1/onChainSignersByFid
    async fn get_on_chain_signers_by_fid(
        &self,
        req: FidRequest,
    ) -> Result<OnChainEventResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_on_chain_signers_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get on chain signers".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let onchain_event_response = response.into_inner();
        Ok(OnChainEventResponse {
            events: onchain_event_response
                .events
                .iter()
                .map(|e| map_proto_on_chain_event_to_json_on_chain_event(e.clone()).unwrap())
                .collect(),
            next_page_token: onchain_event_response
                .next_page_token
                .map(|t| BASE64_STANDARD.encode(t)),
        })
    }

    /// GET /v1/signer
    async fn get_signer(&self, req: SignerHttpRequest) -> Result<SignerResponse, ErrorResponse> {
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = self
            .service
            .get_signer(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get signer".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let inner = response.into_inner();
        let signer = inner.signer.ok_or_else(|| ErrorResponse {
            error: "Signer not found".to_string(),
            error_detail: None,
            status: None,
        })?;
        Ok(SignerResponse {
            signer: map_proto_signer_to_json_signer(signer)?,
        })
    }

    /// GET /v1/signersByFid
    async fn get_signers_by_fid(
        &self,
        req: SignersByFidHttpRequest,
    ) -> Result<SignersByFidResponse, ErrorResponse> {
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = self
            .service
            .get_signers_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get signers by fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let inner = response.into_inner();
        let signers = inner
            .signers
            .into_iter()
            .map(map_proto_signer_to_json_signer)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(SignersByFidResponse {
            signers,
            next_page_token: inner.next_page_token.map(|t| BASE64_STANDARD.encode(t)),
            gasless_signer_count: inner.gasless_signer_count,
            gasless_signer_limit: inner.gasless_signer_limit,
            current_user_nonce: inner.current_user_nonce,
            requester_fid_nonces: inner.requester_fid_nonces,
        })
    }

    /// GET /v1/onChainEventsByFid
    async fn get_on_chain_events_by_fid(
        &self,
        req: OnChainEventRequest,
    ) -> Result<OnChainEventResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_on_chain_events(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get on chain events".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let onchain_event_response = response.into_inner();
        Ok(OnChainEventResponse {
            events: onchain_event_response
                .events
                .iter()
                .map(|e| map_proto_on_chain_event_to_json_on_chain_event(e.clone()).unwrap())
                .collect(),
            next_page_token: onchain_event_response
                .next_page_token
                .map(|t| BASE64_STANDARD.encode(t)),
        })
    }

    /// GET /v1/channelOwner
    async fn get_channel_owner(
        &self,
        req: ChannelOwnerRequest,
    ) -> Result<ChannelOwnerResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_channel_owner(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get channel owner".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let channel_owner = response.into_inner();
        Ok(ChannelOwnerResponse {
            fid: channel_owner.fid,
            owner_address: channel_owner.owner_address,
            expiry: channel_owner.expiry,
        })
    }

    /// GET /v1/channelsByAddress
    async fn get_channels_by_address(
        &self,
        req: ChannelsByAddressRequest,
    ) -> Result<ChannelsResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_channels_by_address(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get channels by address".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        Ok(response.into_inner().into())
    }

    /// GET /v1/channelsByFid
    async fn get_channels_by_fid(
        &self,
        req: ChannelsByFidRequest,
    ) -> Result<ChannelsResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_channels_by_fid(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get channels by fid".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        Ok(response.into_inner().into())
    }

    /// GET /v1/channelMember
    async fn get_channel_member(
        &self,
        req: ChannelMemberRequest,
    ) -> Result<ChannelMemberResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_member(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel member"))?
            .into_inner();
        Ok(ChannelMemberResponse {
            state: channel_member_state_from_proto(response.state)?,
            last_action_ts: response.last_action_ts,
        })
    }

    /// GET /v1/channelMembers
    async fn get_channel_members(
        &self,
        req: ChannelMembersRequest,
    ) -> Result<ChannelMembersResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_members(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel members"))?
            .into_inner();
        Ok(ChannelMembersResponse {
            members: response
                .members
                .into_iter()
                .map(|member| {
                    Ok(ChannelMember {
                        fid: member.fid,
                        state: channel_member_state_from_proto(member.state)?,
                    })
                })
                .collect::<Result<Vec<_>, ErrorResponse>>()?,
            next_page_token: response
                .next_page_token
                .map(|token| BASE64_STANDARD.encode(token)),
        })
    }

    /// GET /v1/channelPin
    async fn get_channel_pin(
        &self,
        req: ChannelIdRequest,
    ) -> Result<ChannelPinResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_pin(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel pin"))?
            .into_inner();
        Ok(ChannelPinResponse {
            pin: response.pin.map(|pin| ChannelPin {
                cast_hash: pin.cast_hash,
                author_fid: pin.author_fid,
            }),
        })
    }

    /// GET /v1/channelModerations
    async fn get_channel_moderations(
        &self,
        req: ChannelModerationsRequest,
    ) -> Result<ChannelModerationsResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_moderations(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel moderations"))?
            .into_inner();
        Ok(ChannelModerationsResponse {
            moderations: response
                .moderations
                .into_iter()
                .map(|moderation| {
                    Ok(ChannelModeration {
                        cast_hash: moderation.cast_hash,
                        action: map_proto_channel_moderate_action_to_json_channel_moderate_action(
                            moderation.action,
                        )?,
                        author_fid: moderation.author_fid,
                    })
                })
                .collect::<Result<Vec<_>, ErrorResponse>>()?,
            next_page_token: response
                .next_page_token
                .map(|token| BASE64_STANDARD.encode(token)),
        })
    }

    /// GET /v1/channelMetadata
    async fn get_channel_metadata(
        &self,
        req: ChannelIdRequest,
    ) -> Result<ChannelMetadataResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_metadata(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel metadata"))?
            .into_inner();
        Ok(ChannelMetadataResponse {
            name: response.name,
            description: response.description,
            image_url: response.image_url,
            header: response.header,
            rules: response.rules,
            casting_mode: map_proto_casting_mode_to_json_casting_mode(response.casting_mode)?,
            membership_mode: map_proto_membership_mode_to_json_membership_mode(
                response.membership_mode,
            )?,
        })
    }

    /// GET /v1/channelMembershipsByFid
    async fn get_channel_memberships_by_fid(
        &self,
        req: ChannelMembershipsByFidRequest,
    ) -> Result<ChannelMembershipsResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_memberships_by_fid(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| {
                ErrorResponse::from_status(&e, "Failed to get channel memberships by fid")
            })?
            .into_inner();
        Ok(ChannelMembershipsResponse {
            memberships: response
                .memberships
                .into_iter()
                .map(|membership| {
                    Ok(ChannelMembership {
                        channel_id: membership.channel_id,
                        state: channel_member_state_from_proto(membership.state)?,
                    })
                })
                .collect::<Result<Vec<_>, ErrorResponse>>()?,
            next_page_token: response
                .next_page_token
                .map(|token| BASE64_STANDARD.encode(token)),
        })
    }

    /// GET /v1/channelFollowers
    async fn get_channel_followers(
        &self,
        req: ChannelFollowersRequest,
    ) -> Result<ChannelFollowersResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_followers(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel followers"))?
            .into_inner();
        Ok(ChannelFollowersResponse {
            followers: response
                .followers
                .into_iter()
                .map(|follower| ChannelFollower {
                    fid: follower.fid,
                    followed_at: follower.followed_at,
                })
                .collect(),
            next_page_token: response
                .next_page_token
                .map(|token| BASE64_STANDARD.encode(token)),
        })
    }

    /// GET /v1/channelFollowerCount
    async fn get_channel_follower_count(
        &self,
        req: ChannelFollowerCountRequest,
    ) -> Result<ChannelFollowerCountResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_follower_count(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel follower count"))?
            .into_inner();
        Ok(ChannelFollowerCountResponse {
            count: response.count,
        })
    }

    /// GET /v1/channelFollows
    async fn get_channel_follows(
        &self,
        req: ChannelFollowsRequest,
    ) -> Result<ChannelFollowsResponse, ErrorResponse> {
        let response = self
            .service
            .get_channel_follows(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to get channel follows"))?
            .into_inner();
        Ok(ChannelFollowsResponse {
            follows: response
                .follows
                .into_iter()
                .map(|follow| ChannelFollow {
                    channel_id: follow.channel_id,
                    followed_at: follow.followed_at,
                })
                .collect(),
            next_page_token: response
                .next_page_token
                .map(|token| BASE64_STANDARD.encode(token)),
        })
    }

    /// GET /v1/isFollowingChannel
    async fn is_following_channel(
        &self,
        req: IsFollowingChannelRequest,
    ) -> Result<IsFollowingChannelResponse, ErrorResponse> {
        let response = self
            .service
            .is_following_channel(tonic::Request::new(req.to_proto()))
            .await
            .map_err(|e| ErrorResponse::from_status(&e, "Failed to check channel follow"))?
            .into_inner();
        Ok(IsFollowingChannelResponse {
            following: response.following,
            followed_at: response.followed_at,
        })
    }

    async fn get_events(&self, req: EventsRequest) -> Result<EventsResponse, ErrorResponse> {
        let service = &self.service;

        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_events(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get events".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let events_response = response.into_inner();
        Ok(EventsResponse {
            events: events_response
                .events
                .iter()
                .map(|e| map_proto_hub_event_to_json_hub_event(e.clone()).unwrap())
                .collect(),
        })
    }

    async fn get_event_by_id(&self, req: EventRequest) -> Result<HubEvent, ErrorResponse> {
        let service = &self.service;

        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_event(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get event".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        Ok(map_proto_hub_event_to_json_hub_event(
            response.into_inner(),
        )?)
    }
    async fn get_id_registry_on_chain_event_by_address(
        &self,
        req: IdRegistryEventByAddressRequest,
    ) -> Result<OnChainEvent, ErrorResponse> {
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = self
            .service
            .get_id_registry_on_chain_event_by_address(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get id registry event".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let onchain = response.into_inner();
        map_proto_on_chain_event_to_json_on_chain_event(onchain)
    }

    /// GET /v1/fidAddressType
    async fn get_fid_address_type(
        &self,
        req: FidAddressTypeRequest,
    ) -> Result<FidAddressTypeResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(req.to_proto());
        let response = service
            .get_fid_address_type(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get fid address type".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        let proto_resp = response.into_inner();
        Ok(FidAddressTypeResponse {
            is_custody: proto_resp.is_custody,
            is_auth: proto_resp.is_auth,
            is_verified: proto_resp.is_verified,
        })
    }

    async fn get_connected_peers(
        &self,
        _req: GetConnectedPeersRequest,
    ) -> Result<GetConnectedPeersResponse, ErrorResponse> {
        let service = &self.service;
        let grpc_req = tonic::Request::new(GetConnectedPeersRequest {});
        let response = service
            .get_connected_peers(grpc_req)
            .await
            .map_err(|e| ErrorResponse {
                error: "Failed to get connected peers".to_string(),
                error_detail: Some(e.to_string()),
                status: None,
            })?;
        Ok(GetConnectedPeersResponse::try_from(response.into_inner())?)
    }
}

// Router implementation
pub struct Router<Service: HubService> {
    service: Arc<HubHttpServiceImpl<Service>>,
    /// Known-node metadata for annotating mesh JSON with human-readable names.
    nodes: Arc<NodeRegistry>,
}

impl<Service> Router<Service>
where
    Service: HubService,
{
    pub fn new(service: HubHttpServiceImpl<Service>, nodes: Arc<NodeRegistry>) -> Self {
        Self {
            service: Arc::new(service),
            nodes,
        }
    }

    pub async fn handle(
        &self,
        req: Request<hyper::body::Incoming>,
        config: &Config,
    ) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible> {
        let Ok(cors_origin) = HeaderValue::from_str(&config.cors_origin) else {
            error!("Invalid configured HTTP CORS origin");
            return Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Full::new(Bytes::new()).boxed())
                .unwrap());
        };

        if let Some(response) = protobuf_cors_preflight(&req, &cors_origin) {
            return Ok(response);
        }

        let mut response = match (req.method(), req.uri().path()) {
            (&Method::GET, "/v1/info") => {
                self.handle_request::<InfoRequest, InfoResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_info(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/fids") => {
                self.handle_request::<GetFidsRequest, GetFidsResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_fids(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/castById") => {
                self.handle_request::<IdRequest, Message, _>(req, |service, req| {
                    Box::pin(async move { service.get_cast_by_id(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/castsByFid") => {
                self.handle_request::<FidTimestampRequest, PagedResponse, _>(
                    req,
                    move |service, req| {
                        Box::pin(async move { service.get_casts_by_fid(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/castsByMention") => {
                self.handle_request::<FidRequest, PagedResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_casts_by_mention(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/castsByParent") => {
                self.handle_request::<CastsByParentRequest, PagedResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_casts_by_parent(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/reactionById") => {
                self.handle_request::<ReactionRequest, Message, _>(req, |service, req| {
                    Box::pin(async move { service.get_reaction_by_id(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/reactionsByFid") => {
                self.handle_request::<ReactionsByFidRequest, PagedResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_reactions_by_fid(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/reactionsByCast") => {
                self.handle_request::<ReactionsByCastRequest, PagedResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_reactions_by_cast(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/reactionsByTarget") => {
                self.handle_request::<ReactionsByTargetRequest, PagedResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_reactions_by_target(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/linkById") => {
                self.handle_request::<LinkRequest, Message, _>(req, |service, req| {
                    Box::pin(async move { service.get_link_by_id(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/linksByFid") => {
                self.handle_request::<LinksByFidRequest, PagedResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_links_by_fid(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/linksByTargetFid") => {
                self.handle_request::<LinksByTargetRequest, PagedResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_links_by_target_fid(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/userDataByFid") => {
                self.handle_request::<FidRequest, PagedResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_user_data_by_fid(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/storageLimitsByFid") => {
                self.handle_request::<FidRequest, StorageLimitsResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_storage_limits_by_fid(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/userNameProofByName") => {
                self.handle_request::<UsernameProofRequest, UserNameProof, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_user_name_proof_by_name(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/userNameProofsByFid") => {
                self.handle_request::<FidRequest, UsernameProofsResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_user_name_proofs_by_fid(req).await })
                })
                .await
            }
            (&Method::POST, "/v1/validateMessage") => {
                self.handle_protobuf_request::<ValidationResult, _>(
                    req,
                    |service, _headers, req| {
                        Box::pin(async move { service.validate_message(req).await })
                    },
                )
                .await
            }
            (&Method::POST, "/v1/submitMessage") => {
                self.handle_protobuf_request::<Message, _>(req, |service, headers, req| {
                    Box::pin(async move { service.submit_message(req, headers).await })
                })
                .await
            }
            (&Method::POST, "/v1/submitBulkMessages") => {
                self.handle_bulk_protobuf_request::<SubmitBulkMessagesResponse, _>(
                    req,
                    |service, headers, req| {
                        Box::pin(async move { service.submit_bulk_messages(req, headers).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/verificationsByFid") => {
                self.handle_request::<FidRequest, PagedResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_verifications_by_fid(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/onChainSignersByFid") => {
                self.handle_request::<FidRequest, OnChainEventResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_on_chain_signers_by_fid(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/signer") => {
                self.handle_request::<SignerHttpRequest, SignerResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_signer(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/signersByFid") => {
                self.handle_request::<SignersByFidHttpRequest, SignersByFidResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_signers_by_fid(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/onChainEventsByFid") => {
                self.handle_request::<OnChainEventRequest, OnChainEventResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_on_chain_events_by_fid(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/channelOwner") => {
                self.handle_request::<ChannelOwnerRequest, ChannelOwnerResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channel_owner(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/channelsByAddress") => {
                self.handle_request::<ChannelsByAddressRequest, ChannelsResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_channels_by_address(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/channelsByFid") => {
                self.handle_request::<ChannelsByFidRequest, ChannelsResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channels_by_fid(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/channelMember") => {
                self.handle_request::<ChannelMemberRequest, ChannelMemberResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channel_member(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/channelMembers") => {
                self.handle_request::<ChannelMembersRequest, ChannelMembersResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channel_members(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/channelPin") => {
                self.handle_request::<ChannelIdRequest, ChannelPinResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channel_pin(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/channelModerations") => {
                self.handle_request::<ChannelModerationsRequest, ChannelModerationsResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_channel_moderations(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/channelMetadata") => {
                self.handle_request::<ChannelIdRequest, ChannelMetadataResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channel_metadata(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/channelMembershipsByFid") => self
                .handle_request::<ChannelMembershipsByFidRequest, ChannelMembershipsResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_channel_memberships_by_fid(req).await })
                    },
                )
                .await,
            (&Method::GET, "/v1/channelFollowers") => {
                self.handle_request::<ChannelFollowersRequest, ChannelFollowersResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_channel_followers(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/channelFollowerCount") => {
                self.handle_request::<ChannelFollowerCountRequest, ChannelFollowerCountResponse, _>(
                    req,
                    |service, req| {
                        Box::pin(async move { service.get_channel_follower_count(req).await })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/channelFollows") => {
                self.handle_request::<ChannelFollowsRequest, ChannelFollowsResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_channel_follows(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/isFollowingChannel") => {
                self.handle_request::<IsFollowingChannelRequest, IsFollowingChannelResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.is_following_channel(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/onChainIdRegistryEventByAddress") => {
                self.handle_request::<IdRegistryEventByAddressRequest, OnChainEvent, _>(
                    req,
                    |service, req| {
                        Box::pin(async move {
                            service.get_id_registry_on_chain_event_by_address(req).await
                        })
                    },
                )
                .await
            }
            (&Method::GET, "/v1/fidAddressType") => {
                self.handle_request::<FidAddressTypeRequest, FidAddressTypeResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_fid_address_type(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/events") => {
                self.handle_request::<EventsRequest, EventsResponse, _>(req, |service, req| {
                    Box::pin(async move { service.get_events(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/eventById") => {
                self.handle_request::<EventRequest, HubEvent, _>(req, |service, req| {
                    Box::pin(async move { service.get_event_by_id(req).await })
                })
                .await
            }
            (&Method::GET, "/v1/currentPeers") => {
                self.handle_request::<GetConnectedPeersRequest, GetConnectedPeersResponse, _>(
                    req,
                    |service, req| Box::pin(async move { service.get_connected_peers(req).await }),
                )
                .await
            }
            (&Method::GET, "/v1/mesh") => self.handle_mesh_view(req).await,
            (&Method::GET, "/v1/mesh/ui") => self.handle_mesh_ui(req).await,
            _ => Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::from("Not Found")).boxed())
                .unwrap()),
        };

        if let Ok(res) = &mut response {
            res.headers_mut()
                .append("Access-Control-Allow-Origin", cors_origin);
        }

        response
    }

    async fn handle_protobuf_request<Resp, F>(
        &self,
        req: Request<hyper::body::Incoming>,
        handler: impl FnOnce(
            Arc<HubHttpServiceImpl<Service>>,
            HeaderMap<HeaderValue>,
            proto::Message,
        ) -> F,
    ) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible>
    where
        Resp: Serialize,
        F: Future<Output = Result<Resp, ErrorResponse>>,
    {
        let content_type = req.headers().get("content-type");
        if content_type.is_none() {
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Full::new(Bytes::from("Missing content type")).boxed())
                .unwrap());
        } else {
            let content_type_str = content_type.unwrap().to_str();
            if content_type_str.is_err() {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Full::new(Bytes::from("Missing content type")).boxed())
                    .unwrap());
            }

            let content_type_str = content_type_str.unwrap();
            if content_type_str != "application/octet-stream" {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(
                        Full::new(Bytes::from(format!(
                            "Invalid content type: {}",
                            content_type_str
                        )))
                        .boxed(),
                    )
                    .unwrap());
            }
        }

        let headers = req.headers().clone();

        // Parse request
        let req_obj = match self.parse_protobuf_request(req).await {
            Ok(req) => req,
            Err(resp) => {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Full::new(resp.into_body()).boxed())
                    .unwrap())
            }
        };

        // Handle request
        match handler(self.service.clone(), headers, req_obj).await {
            Ok(resp) => Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())).boxed())
                .unwrap()),
            Err(err) => Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())).boxed())
                .unwrap()),
        }
    }

    /// Admin-gated mesh view endpoint. Forwards the `authorization` header into
    /// the gRPC request so the service's admin check runs, then returns JSON
    /// (default) or an ASCII render (`?format=ascii`). `?validators_only=false`
    /// includes non-validator peers (default is validators only).
    async fn handle_mesh_view(
        &self,
        req: Request<hyper::body::Incoming>,
    ) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible> {
        let query = req.uri().query().unwrap_or("").to_string();
        let mut format = "json";
        let mut validators_only = true;
        let mut crawl = false;
        let mut topics_param: Option<String> = None;
        for pair in query.split('&') {
            match pair.split_once('=') {
                Some(("format", v)) => {
                    if v == "ascii" {
                        format = "ascii";
                    }
                }
                Some(("validators_only", v)) => {
                    validators_only = !(v == "false" || v == "0");
                }
                Some(("crawl", v)) => {
                    crawl = !(v == "false" || v == "0");
                }
                Some(("topics", v)) => {
                    topics_param = Some(v.to_string());
                }
                _ => {}
            }
        }
        // Topics control the ASCII per-topic columns/matrices only (default
        // consensus,mempool); the JSON always carries every topic.
        let topics = crate::network::mesh::render::parse_topics(topics_param.as_deref());

        let grpc_req = mesh_grpc_request(req.headers(), validators_only);

        // `?crawl=true` assembles the network-wide topology over the gossip port;
        // otherwise return this node's local view.
        if crawl {
            match self.service.service.get_mesh_topology(grpc_req).await {
                Ok(resp) => {
                    let topo = resp.into_inner();
                    if format == "ascii" {
                        let body = crate::network::mesh::render::render_topology(&topo, &topics);
                        Ok(text_plain_ok(body))
                    } else {
                        let json = crate::network::mesh::render::topology_json(&topo, &self.nodes);
                        Ok(json_ok(json))
                    }
                }
                Err(status) => Ok(mesh_error_response(status)),
            }
        } else {
            match self.service.service.get_mesh_view(grpc_req).await {
                Ok(resp) => {
                    let view = resp.into_inner();
                    if format == "ascii" {
                        let body = crate::network::mesh::render::render_mesh_view(&view, &topics);
                        Ok(text_plain_ok(body))
                    } else {
                        let json = crate::network::mesh::render::mesh_view_json(&view, &self.nodes);
                        Ok(json_ok(json))
                    }
                }
                Err(status) => Ok(mesh_error_response(status)),
            }
        }
    }

    /// Serve the self-contained mesh dashboard HTML at `/v1/mesh/ui`.
    ///
    /// The page shell carries no mesh data — every byte of that comes from the
    /// admin-gated `/v1/mesh` JSON the page fetches with credentials entered in
    /// its own form. So the shell itself is served ungated: gating it would make
    /// the browser pop a native Basic-auth modal on navigation (a second,
    /// redundant credential prompt), and would also make the diagnostics page
    /// fail to load in exactly the situations — a wedged gossip loop — where an
    /// operator most needs it. `_req` is unused; auth lives on the data path.
    async fn handle_mesh_ui(
        &self,
        _req: Request<hyper::body::Incoming>,
    ) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible> {
        Ok(html_ok(crate::network::mesh::ui::UI_HTML))
    }

    async fn handle_request<Req, Resp, F>(
        &self,
        req: Request<hyper::body::Incoming>,
        handler: impl FnOnce(Arc<HubHttpServiceImpl<Service>>, Req) -> F,
    ) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible>
    where
        Req: DeserializeOwned,
        Resp: Serialize,
        F: Future<Output = Result<Resp, ErrorResponse>>,
    {
        // Parse request
        let req_obj = match self.parse_request::<Req>(req).await {
            Ok(req) => req,
            Err(resp) => {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Full::new(resp.into_body()).boxed())
                    .unwrap())
            }
        };

        // Handle request
        match handler(self.service.clone(), req_obj).await {
            Ok(resp) => Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())).boxed())
                .unwrap()),
            Err(err) => Ok(Response::builder()
                // Handlers that can tell a server fault from caller input say so
                // via `ErrorResponse::status`; everything else keeps 400.
                .status(err.status.unwrap_or(StatusCode::BAD_REQUEST))
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())).boxed())
                .unwrap()),
        }
    }

    async fn handle_bulk_protobuf_request<Resp, F>(
        &self,
        req: Request<hyper::body::Incoming>,
        handler: impl FnOnce(
            Arc<HubHttpServiceImpl<Service>>,
            HeaderMap<HeaderValue>,
            proto::SubmitBulkMessagesRequest,
        ) -> F,
    ) -> Result<Response<BoxBody<Bytes, Infallible>>, Infallible>
    where
        Resp: Serialize,
        F: Future<Output = Result<Resp, ErrorResponse>>,
    {
        if req
            .headers()
            .get("content-type")
            .map_or(true, |v| v != "application/octet-stream")
        {
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(
                    Full::new(Bytes::from(
                        "Invalid content-type. Must be application/octet-stream",
                    ))
                    .boxed(),
                )
                .unwrap());
        }

        let headers = req.headers().clone();

        let req_obj = match self.parse_bulk_protobuf_request(req).await {
            Ok(req) => req,
            Err(resp) => return Ok(resp.map(|b| Full::new(b).boxed())),
        };

        match handler(self.service.clone(), headers, req_obj).await {
            Ok(resp) => Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&resp).unwrap())).boxed())
                .unwrap()),
            Err(err) => Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&err).unwrap())).boxed())
                .unwrap()),
        }
    }

    // Add this new parser for the bulk request body
    async fn parse_bulk_protobuf_request(
        &self,
        req: Request<hyper::body::Incoming>,
    ) -> Result<proto::SubmitBulkMessagesRequest, Response<Bytes>> {
        use prost::Message;

        let body_bytes = read_request_body(req.into_body()).await?;

        proto::SubmitBulkMessagesRequest::decode(body_bytes).map_err(|e| {
            Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Bytes::from(format!("Invalid protobuf data: {}", e)))
                .unwrap()
        })
    }

    async fn parse_protobuf_request(
        &self,
        req: Request<hyper::body::Incoming>,
    ) -> Result<proto::Message, Response<Bytes>> {
        // For POST/PUT requests, parse body
        let body_bytes = read_request_body(req.into_body()).await?;

        match message_decode(&body_bytes) {
            Ok(parsed) => Ok(parsed),
            Err(e) => Err(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Bytes::from(format!("Invalid protobuf data: {}", e)))
                .unwrap()),
        }
    }

    async fn parse_request<T: DeserializeOwned>(
        &self,
        req: Request<hyper::body::Incoming>,
    ) -> Result<T, Response<Bytes>> {
        // For GET requests, parse from query string
        if req.method() == Method::GET {
            let query = req.uri().query().unwrap_or("");
            return serde_qs::from_str(query).map_err(|e| {
                Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Bytes::from(format!("Invalid query parameters: {}", e)))
                    .unwrap()
            });
        }

        // For POST/PUT requests, parse body
        let body_bytes = read_request_body(req.into_body()).await?;

        match serde_json::from_slice(&body_bytes) {
            Ok(parsed) => Ok(parsed),
            Err(e) => Err(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Bytes::from(format!("Invalid request format: {}", e)))
                .unwrap()),
        }
    }
}

const MAX_REQUEST_BODY_BYTES: usize = 4 * 1024 * 1024;

const REQUEST_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

async fn read_request_body<B>(body: B) -> Result<Bytes, Response<Bytes>>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    read_body_within(body, MAX_REQUEST_BODY_BYTES, REQUEST_BODY_READ_TIMEOUT).await
}

async fn read_body_within<B>(
    body: B,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Bytes, Response<Bytes>>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let refuse = |status: StatusCode, message: String| {
        Response::builder()
            .status(status)
            .body(Bytes::from(message))
            .unwrap()
    };

    let body = Limited::new(body, max_bytes);
    match tokio::time::timeout(timeout, body.collect()).await {
        Ok(Ok(collected)) => Ok(collected.to_bytes()),
        Ok(Err(err)) if err.downcast_ref::<LengthLimitError>().is_some() => Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("Request body exceeds {} bytes", max_bytes),
        )),
        Ok(Err(err)) => Err(refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Internal server error: {}", err),
        )),
        Err(_) => Err(refuse(
            StatusCode::REQUEST_TIMEOUT,
            "Timed out reading request body".to_string(),
        )),
    }
}

/// Spawns the HTTP accept loop against an already-bound `TcpListener`. Identical
/// in behaviour to the inline server in `start_servers` (`src/main.rs`); extracted
/// so integration tests can boot the same code path without duplicating it.
pub fn spawn_http_server<S>(
    listener: TcpListener,
    http_service: HubHttpServiceImpl<S>,
    config: Config,
    nodes: Arc<NodeRegistry>,
) -> tokio::task::JoinHandle<()>
where
    S: HubService + 'static,
{
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let io = TokioIo::new(stream);
                    let config = config.clone();
                    let service_clone = http_service.clone();
                    let nodes = nodes.clone();
                    tokio::spawn(async move {
                        let router = Router::new(service_clone, nodes);
                        if let Err(err) = http1::Builder::new()
                            .serve_connection(io, service_fn(|r| router.handle(r, &config)))
                            .await
                        {
                            error!("Error serving connection: {}", err);
                        }
                    });
                }
                Err(e) => {
                    error!("Error accepting connection: {}", e);
                    break;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{self, message_data::Body, MessageType};
    use http_body_util::StreamBody;
    use hyper::body::Frame;

    struct StalledBody;

    impl hyper::body::Body for StalledBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn request_body_within_the_limit_is_read() {
        let body = Full::new(Bytes::from(vec![7u8; 16]));
        let bytes = read_body_within(body, 16, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(bytes, Bytes::from(vec![7u8; 16]));
    }

    #[tokio::test]
    async fn request_body_over_the_limit_is_refused() {
        let body = Full::new(Bytes::from(vec![7u8; 17]));
        let response = read_body_within(body, 16, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn streamed_request_body_is_limited_in_total() {
        let frames = (0..3).map(|_| Ok::<_, Infallible>(Frame::data(Bytes::from(vec![7u8; 8]))));
        let body = StreamBody::new(futures::stream::iter(frames));
        let response = read_body_within(body, 16, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn stalled_request_body_times_out() {
        let response = read_body_within(StalledBody, 16, Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    }

    fn sample_message_data(body: Body) -> proto::MessageData {
        let r#type = match &body {
            Body::KeyAddBody(_) => MessageType::KeyAdd as i32,
            Body::KeyRemoveBody(_) => MessageType::KeyRemove as i32,
            Body::ChannelUpdateBody(_) => MessageType::ChannelUpdate as i32,
            Body::ChannelMemberBody(_) => MessageType::ChannelMember as i32,
            Body::ChannelPinBody(_) => MessageType::ChannelPin as i32,
            Body::ChannelModerateBody(_) => MessageType::ChannelModerate as i32,
            _ => MessageType::None as i32,
        };
        proto::MessageData {
            r#type,
            fid: 1108653,
            timestamp: 100_000,
            network: proto::FarcasterNetwork::Testnet as i32,
            body: Some(body),
        }
    }

    #[test]
    fn cast_add_json_takes_format_version_and_chain_from_data_bytes() {
        use prost::Message as _;
        let mut data = sample_message_data(Body::CastAddBody(proto::CastAddBody {
            text: "Part two.".to_string(),
            format_version: 1,
            chain: Some(proto::ChainCast {
                root: Some(proto::CastId {
                    fid: 1108653,
                    hash: vec![0x22; 20],
                }),
                index: 1,
                count: 3,
            }),
            ..Default::default()
        }));
        data.r#type = MessageType::CastAdd as i32;
        let data_bytes = data.encode_to_vec();
        // A block's `data` before ChainedCasts, which has neither field.
        if let Some(Body::CastAddBody(body)) = &mut data.body {
            body.format_version = 0;
            body.chain = None;
        }
        let cast_json = |data_bytes| {
            let message = map_proto_message_to_json_message(proto::Message {
                data: Some(data.clone()),
                data_bytes,
                ..Default::default()
            })
            .expect("cast maps");
            serde_json::to_value(message).expect("serialize Message")["data"]["castAddBody"].clone()
        };

        let body = cast_json(Some(data_bytes));
        assert_eq!(body["formatVersion"], 1);
        assert_eq!(
            body["chain"],
            serde_json::json!({
                "root": { "fid": 1108653, "hash": format!("0x{}", "22".repeat(20)) },
                "index": 1,
                "count": 3
            })
        );
        // Plain text and no chain: neither key.
        let body = cast_json(None);
        assert!(body.get("formatVersion").is_none() && body.get("chain").is_none());
    }

    #[test]
    fn channel_update_body_round_trips_to_json_message_data() {
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::ChannelUpdateBody(proto::ChannelUpdateBody {
                channel_id: vec![0x11; 32],
                name: Some("Pets".to_string()),
                description: None,
                image_url: Some("https://example.com/pets.png".to_string()),
                header: Some("Welcome".to_string()),
                rules: Some("Be kind".to_string()),
                casting_mode: Some(proto::CastingMode::Recommended as i32),
                membership_mode: Some(proto::MembershipMode::Approval as i32),
            }),
        ))
        .expect("CHANNEL_UPDATE body must map cleanly");

        assert_eq!(json.message_type, "MESSAGE_TYPE_CHANNEL_UPDATE");
        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["channelUpdateBody"];
        assert_eq!(body["channelId"], format!("0x{}", "11".repeat(32)));
        assert_eq!(body["name"], "Pets");
        assert!(body.get("description").is_none());
        assert_eq!(body["imageUrl"], "https://example.com/pets.png");
        assert_eq!(body["header"], "Welcome");
        assert_eq!(body["rules"], "Be kind");
        assert_eq!(body["castingMode"], "CASTING_MODE_RECOMMENDED");
        assert_eq!(body["membershipMode"], "MEMBERSHIP_MODE_APPROVAL");

        let parsed: MessageData =
            serde_json::from_value(serialized).expect("deserialize MessageData");
        let body = parsed
            .channel_update_body
            .expect("channelUpdateBody survives round trip");
        assert_eq!(body.channel_id, vec![0x11; 32]);
        assert_eq!(body.name.as_deref(), Some("Pets"));
        assert!(body.description.is_none());
        assert_eq!(
            body.image_url.as_deref(),
            Some("https://example.com/pets.png")
        );
        assert!(matches!(
            body.casting_mode,
            Some(CastingMode::CASTING_MODE_RECOMMENDED)
        ));
        assert!(matches!(
            body.membership_mode,
            Some(MembershipMode::MEMBERSHIP_MODE_APPROVAL)
        ));
    }

    #[test]
    fn channel_member_body_round_trips_to_json_message_data() {
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::ChannelMemberBody(proto::ChannelMemberBody {
                channel_id: vec![0x22; 32],
                fid: 42,
                action: proto::ChannelMemberAction::Ban as i32,
            }),
        ))
        .expect("CHANNEL_MEMBER body must map cleanly");

        assert_eq!(json.message_type, "MESSAGE_TYPE_CHANNEL_MEMBER");
        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["channelMemberBody"];
        assert_eq!(body["channelId"], format!("0x{}", "22".repeat(32)));
        assert_eq!(body["fid"], 42);
        assert_eq!(body["action"], "CHANNEL_MEMBER_ACTION_BAN");

        let parsed: MessageData =
            serde_json::from_value(serialized).expect("deserialize MessageData");
        let body = parsed
            .channel_member_body
            .expect("channelMemberBody survives round trip");
        assert_eq!(body.channel_id, vec![0x22; 32]);
        assert_eq!(body.fid, 42);
        assert!(matches!(
            body.action,
            ChannelMemberAction::CHANNEL_MEMBER_ACTION_BAN
        ));
    }

    #[test]
    fn channel_pin_body_round_trips_to_json_message_data() {
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::ChannelPinBody(proto::ChannelPinBody {
                channel_id: vec![0x33; 32],
                cast_hash: vec![0x44; 20],
            }),
        ))
        .expect("CHANNEL_PIN body must map cleanly");

        assert_eq!(json.message_type, "MESSAGE_TYPE_CHANNEL_PIN");
        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["channelPinBody"];
        assert_eq!(body["channelId"], format!("0x{}", "33".repeat(32)));
        assert_eq!(body["castHash"], format!("0x{}", "44".repeat(20)));

        let parsed: MessageData =
            serde_json::from_value(serialized).expect("deserialize MessageData");
        let body = parsed
            .channel_pin_body
            .expect("channelPinBody survives round trip");
        assert_eq!(body.channel_id, vec![0x33; 32]);
        assert_eq!(body.cast_hash, vec![0x44; 20]);
    }

    #[test]
    fn channel_moderate_body_round_trips_to_json_message_data() {
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::ChannelModerateBody(proto::ChannelModerateBody {
                channel_id: vec![0x55; 32],
                cast_hash: vec![0x66; 20],
                action: proto::ChannelModerateAction::Unhide as i32,
            }),
        ))
        .expect("CHANNEL_MODERATE body must map cleanly");

        assert_eq!(json.message_type, "MESSAGE_TYPE_CHANNEL_MODERATE");
        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["channelModerateBody"];
        assert_eq!(body["channelId"], format!("0x{}", "55".repeat(32)));
        assert_eq!(body["castHash"], format!("0x{}", "66".repeat(20)));
        assert_eq!(body["action"], "CHANNEL_MODERATE_ACTION_UNHIDE");

        let parsed: MessageData =
            serde_json::from_value(serialized).expect("deserialize MessageData");
        let body = parsed
            .channel_moderate_body
            .expect("channelModerateBody survives round trip");
        assert_eq!(body.channel_id, vec![0x55; 32]);
        assert_eq!(body.cast_hash, vec![0x66; 20]);
        assert!(matches!(
            body.action,
            ChannelModerateAction::CHANNEL_MODERATE_ACTION_UNHIDE
        ));
    }

    #[test]
    fn channel_enums_map_every_variant_and_reject_unknown_ints() {
        // Each proto->JSON channel enum is a hand-written int->variant table, and the round-trip
        // tests above exercise exactly one variant apiece (13 of 17 were otherwise unpinned). A
        // transposition — ADD_MODERATOR rendering as ADD_MEMBER, say — is precisely the bug this
        // shape invites, and on a public read API it would ship green. Pin every arm and the
        // exact serialized string.
        //
        // Unknown ints ERROR here, unlike `ChannelOwnerChangeCause`, which deliberately degrades
        // to NONE. Freeze the difference: a later "simplification" to `unwrap_or_default()` would
        // otherwise silently render an unrecognized mode as NONE rather than failing the read.
        fn name_of<T: Serialize>(v: &T) -> String {
            serde_json::to_value(v)
                .expect("enum serializes")
                .as_str()
                .expect("enum is a string")
                .to_owned()
        }

        for (raw, expected) in [
            (0, "CASTING_MODE_NONE"),
            (1, "CASTING_MODE_EVERYONE"),
            (2, "CASTING_MODE_MEMBERS_ONLY"),
            (3, "CASTING_MODE_RECOMMENDED"),
        ] {
            let mapped = map_proto_casting_mode_to_json_casting_mode(raw).expect("known variant");
            assert_eq!(name_of(&mapped), expected, "casting mode {}", raw);
        }
        assert!(map_proto_casting_mode_to_json_casting_mode(99).is_err());

        for (raw, expected) in [
            (0, "MEMBERSHIP_MODE_NONE"),
            (1, "MEMBERSHIP_MODE_OPEN"),
            (2, "MEMBERSHIP_MODE_APPROVAL"),
        ] {
            let mapped =
                map_proto_membership_mode_to_json_membership_mode(raw).expect("known variant");
            assert_eq!(name_of(&mapped), expected, "membership mode {}", raw);
        }
        assert!(map_proto_membership_mode_to_json_membership_mode(99).is_err());

        for (raw, expected) in [
            (0, "CHANNEL_MEMBER_ACTION_NONE"),
            (1, "CHANNEL_MEMBER_ACTION_ADD_MEMBER"),
            (2, "CHANNEL_MEMBER_ACTION_REMOVE_MEMBER"),
            (3, "CHANNEL_MEMBER_ACTION_ADD_MODERATOR"),
            (4, "CHANNEL_MEMBER_ACTION_REMOVE_MODERATOR"),
            (5, "CHANNEL_MEMBER_ACTION_BAN"),
            (6, "CHANNEL_MEMBER_ACTION_UNBAN"),
        ] {
            let mapped = map_proto_channel_member_action_to_json_channel_member_action(raw)
                .expect("known variant");
            assert_eq!(name_of(&mapped), expected, "member action {}", raw);
        }
        assert!(map_proto_channel_member_action_to_json_channel_member_action(99).is_err());

        for (raw, expected) in [
            (0, "CHANNEL_MODERATE_ACTION_NONE"),
            (1, "CHANNEL_MODERATE_ACTION_HIDE"),
            (2, "CHANNEL_MODERATE_ACTION_UNHIDE"),
        ] {
            let mapped = map_proto_channel_moderate_action_to_json_channel_moderate_action(raw)
                .expect("known variant");
            assert_eq!(name_of(&mapped), expected, "moderate action {}", raw);
        }
        assert!(map_proto_channel_moderate_action_to_json_channel_moderate_action(99).is_err());
    }

    #[test]
    fn channel_update_body_json_keeps_empty_distinct_from_absent() {
        // The whole reason ChannelUpdateBody's fields carry proto3 `optional` presence is that
        // "set to empty" and "absent" are different intents (clear the field vs leave it alone),
        // and presence cannot be added back after the wire format freezes. The round-trip test
        // above only covers absent. Pin the other half: `skip_serializing_if = "Option::is_none"`
        // must skip only None — swapping it for a skip-if-empty predicate, a common instinct when
        // tidying JSON output, would collapse the two and erase the distinction on the read API.
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::ChannelUpdateBody(proto::ChannelUpdateBody {
                channel_id: vec![0x77; 32],
                name: Some(String::new()),
                description: None,
                ..Default::default()
            }),
        ))
        .expect("CHANNEL_UPDATE body must map cleanly");

        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["channelUpdateBody"];
        assert_eq!(body["name"], "", "set-to-empty must serialize, not vanish");
        assert!(body.get("description").is_none(), "absent must stay absent");

        let parsed: MessageData =
            serde_json::from_value(serialized).expect("deserialize MessageData");
        let body = parsed
            .channel_update_body
            .expect("body survives round trip");
        assert_eq!(body.name.as_deref(), Some(""));
        assert!(body.description.is_none());
    }

    #[test]
    fn key_add_body_round_trips_to_json_message_data() {
        let proto_body = proto::KeyAddBody {
            key: vec![0x11; 32],
            key_type: 1,
            custody_signature: vec![0x22; 65],
            deadline: 1_700_000_000,
            nonce: 4,
            metadata: vec![0x33, 0x44, 0x55],
            metadata_type: 1,
            registration_tx_hash: vec![0x66; 32],
            scopes: vec![MessageType::CastAdd as i32, MessageType::ReactionAdd as i32],
            ttl: 86_400,
        };
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::KeyAddBody(proto_body),
        ))
        .expect("KEY_ADD body must map cleanly");

        assert_eq!(json.message_type, "MESSAGE_TYPE_KEY_ADD");
        assert!(json.key_remove_body.is_none());
        let key_add = json.key_add_body.clone().expect("key_add_body present");
        assert_eq!(key_add.key, vec![0x11; 32]);
        assert_eq!(key_add.key_type, 1);
        assert_eq!(key_add.custody_signature, vec![0x22; 65]);
        assert_eq!(key_add.deadline, 1_700_000_000);
        assert_eq!(key_add.nonce, 4);
        assert_eq!(key_add.metadata, vec![0x33, 0x44, 0x55]);
        assert_eq!(key_add.metadata_type, 1);
        assert_eq!(key_add.registration_tx_hash, vec![0x66; 32]);
        assert_eq!(
            key_add.scopes,
            vec![
                "MESSAGE_TYPE_CAST_ADD".to_string(),
                "MESSAGE_TYPE_REACTION_ADD".to_string(),
            ]
        );
        assert_eq!(key_add.ttl, 86_400);

        // Confirm wire shape: bytes are emitted as 0x-prefixed hex and the
        // `keyAddBody` wrapper is present at the top level of the JSON object.
        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["keyAddBody"];
        assert_eq!(body["key"], format!("0x{}", "11".repeat(32)));
        assert_eq!(body["custodySignature"], format!("0x{}", "22".repeat(65)));
        assert_eq!(body["metadata"], "0x334455");
        assert_eq!(body["registrationTxHash"], format!("0x{}", "66".repeat(32)));
        assert_eq!(body["keyType"], 1);
        assert_eq!(body["metadataType"], 1);
        assert_eq!(body["ttl"], 86_400);
    }

    #[test]
    fn channel_register_event_round_trips_to_json_on_chain_event() {
        let proto_event = proto::OnChainEvent {
            r#type: 6, // EVENT_TYPE_CHANNEL_REGISTER
            chain_id: 8453,
            block_number: 100,
            block_hash: vec![0x0A; 32],
            block_timestamp: 1_800_000_000,
            transaction_hash: vec![0x0B; 32],
            log_index: 3,
            fid: 0,
            tx_index: 1,
            version: 0,
            body: Some(proto::on_chain_event::Body::ChannelRegisterEventBody(
                proto::ChannelRegisterBody {
                    channel_key: "pets".to_string(),
                    expiry: 1_900_000_000,
                    owner_address: vec![0xCC; 20],
                    event_type: 1, // CHANNEL_REGISTER_EVENT_TYPE_REGISTER
                    label: vec![0xDD; 32],
                },
            )),
        };
        let json = map_proto_on_chain_event_to_json_on_chain_event(proto_event)
            .expect("channel register event must map cleanly");

        assert!(matches!(
            json.r#type,
            OnChainEventType::EVENT_TYPE_CHANNEL_REGISTER
        ));
        assert!(json.signer_event_body.is_none());
        let body = json
            .channel_register_event_body
            .clone()
            .expect("channel_register_event_body present");
        assert_eq!(body.channel_key, "pets");
        assert_eq!(body.expiry, 1_900_000_000);
        assert_eq!(body.owner_address, vec![0xCC; 20]);
        assert!(matches!(
            body.event_type,
            ChannelRegisterEventType::CHANNEL_REGISTER_EVENT_TYPE_REGISTER
        ));
        assert_eq!(body.label, vec![0xDD; 32]);

        // Confirm wire shape: camelCase wrapper key, 0x-prefixed hex bytes, enum as
        // its variant name, and absent sibling bodies omitted via skip_serializing_if.
        let serialized = serde_json::to_value(&json).expect("serialize OnChainEvent");
        let body_json = &serialized["channelRegisterEventBody"];
        assert_eq!(body_json["channelKey"], "pets");
        assert_eq!(body_json["expiry"], 1_900_000_000u64);
        assert_eq!(body_json["ownerAddress"], format!("0x{}", "cc".repeat(20)));
        assert_eq!(
            body_json["eventType"],
            "CHANNEL_REGISTER_EVENT_TYPE_REGISTER"
        );
        assert_eq!(body_json["label"], format!("0x{}", "dd".repeat(32)));
        assert!(serialized.get("signerEventBody").is_none());

        // Deserialize leg: the emitted wire shape parses back into the same body,
        // so the Deserialize derives (serdehex included) stay symmetric.
        let parsed: OnChainEvent =
            serde_json::from_value(serialized).expect("deserialize OnChainEvent");
        let parsed_body = parsed
            .channel_register_event_body
            .expect("body survives round trip");
        assert_eq!(parsed_body.channel_key, "pets");
        assert_eq!(parsed_body.expiry, 1_900_000_000);
        assert_eq!(parsed_body.owner_address, vec![0xCC; 20]);
        assert_eq!(parsed_body.label, vec![0xDD; 32]);
    }

    #[test]
    fn channel_owner_change_hint_round_trips_to_json_hub_event() {
        let proto_event = proto::HubEvent {
            r#type: proto::HubEventType::ChannelOwnerChangeHint as i32,
            id: 42,
            body: Some(proto::hub_event::Body::ChannelOwnerChangeHintBody(
                proto::ChannelOwnerChangeHintBody {
                    channel_key: "pets".to_string(),
                    owner_address: vec![0xCC; 20],
                    cause: proto::ChannelOwnerChangeCause::Transfer as i32,
                },
            )),
            block_number: 100,
            shard_index: 2,
            timestamp: 1_800_000_000,
        };
        let json = map_proto_hub_event_to_json_hub_event(proto_event)
            .expect("channel owner change hint must map cleanly");

        assert_eq!(
            json.hub_event_type,
            "HUB_EVENT_TYPE_CHANNEL_OWNER_CHANGE_HINT"
        );
        assert!(json.merge_message_body.is_none());
        let body = json
            .channel_owner_change_hint_body
            .clone()
            .expect("channel_owner_change_hint_body present");
        assert_eq!(body.channel_key, "pets");
        assert_eq!(body.owner_address, vec![0xCC; 20]);
        assert!(matches!(
            body.cause,
            ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_TRANSFER
        ));

        // Confirm wire shape: camelCase wrapper key, 0x-prefixed hex bytes, enum as its variant
        // name, and absent sibling bodies omitted via skip_serializing_if.
        let serialized = serde_json::to_value(&json).expect("serialize HubEvent");
        assert_eq!(
            serialized["type"],
            "HUB_EVENT_TYPE_CHANNEL_OWNER_CHANGE_HINT"
        );
        let body_json = &serialized["channelOwnerChangeHintBody"];
        assert_eq!(body_json["channelKey"], "pets");
        assert_eq!(body_json["ownerAddress"], format!("0x{}", "cc".repeat(20)));
        assert_eq!(body_json["cause"], "CHANNEL_OWNER_CHANGE_CAUSE_TRANSFER");
        assert!(serialized.get("mergeMessageBody").is_none());

        // Deserialize leg: the emitted wire shape parses back into the same body, so the
        // Deserialize derives (serdehex included) stay symmetric with Serialize.
        let parsed: HubEvent = serde_json::from_value(serialized).expect("deserialize HubEvent");
        let parsed_body = parsed
            .channel_owner_change_hint_body
            .expect("body survives round trip");
        assert_eq!(parsed_body.channel_key, "pets");
        assert_eq!(parsed_body.owner_address, vec![0xCC; 20]);
        assert!(matches!(
            parsed_body.cause,
            ChannelOwnerChangeCause::CHANNEL_OWNER_CHANGE_CAUSE_TRANSFER
        ));
    }

    #[test]
    fn channel_owner_change_hint_cause_maps_every_variant() {
        // The proto->JSON cause conversion is a hand-written int->variant table; the round-trip
        // test above only exercises TRANSFER. Pin every arm (0..=4) plus the unknown-int
        // fallback: the ownership-hint feature emits REGISTER/VERIFICATION_* hints, so the
        // arms about to go live are otherwise untested, and a transposition or a wrong fallback
        // on this public wire contract would ship silently. The unknown case also freezes the
        // intended forward-compat behavior (a future proto cause degrades to NONE, not a panic).
        use ChannelOwnerChangeCause::*;
        let cases = [
            (0, CHANNEL_OWNER_CHANGE_CAUSE_NONE),
            (1, CHANNEL_OWNER_CHANGE_CAUSE_REGISTER),
            (2, CHANNEL_OWNER_CHANGE_CAUSE_TRANSFER),
            (3, CHANNEL_OWNER_CHANGE_CAUSE_VERIFICATION_ADD),
            (4, CHANNEL_OWNER_CHANGE_CAUSE_VERIFICATION_REMOVE),
            (99, CHANNEL_OWNER_CHANGE_CAUSE_NONE),
        ];
        for (proto_cause, expected) in cases {
            let proto_event = proto::HubEvent {
                r#type: proto::HubEventType::ChannelOwnerChangeHint as i32,
                id: 1,
                body: Some(proto::hub_event::Body::ChannelOwnerChangeHintBody(
                    proto::ChannelOwnerChangeHintBody {
                        channel_key: "pets".to_string(),
                        owner_address: vec![0xCC; 20],
                        cause: proto_cause,
                    },
                )),
                block_number: 1,
                shard_index: 2,
                timestamp: 0,
            };
            let json = map_proto_hub_event_to_json_hub_event(proto_event)
                .expect("cause mapping must not fail");
            let body = json
                .channel_owner_change_hint_body
                .expect("hint body present");
            assert_eq!(
                std::mem::discriminant(&body.cause),
                std::mem::discriminant(&expected),
                "proto cause {} must map to {:?}",
                proto_cause,
                expected
            );
        }
    }

    #[test]
    fn key_remove_body_round_trips_to_json_message_data() {
        let proto_body = proto::KeyRemoveBody {
            key: vec![0xAA; 32],
            signature: vec![0xBB; 65],
            signature_type: 2,
            deadline: 1_700_000_500,
            nonce: 7,
        };
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::KeyRemoveBody(proto_body),
        ))
        .expect("KEY_REMOVE body must map cleanly");

        assert_eq!(json.message_type, "MESSAGE_TYPE_KEY_REMOVE");
        assert!(json.key_add_body.is_none());
        let key_remove = json
            .key_remove_body
            .clone()
            .expect("key_remove_body present");
        assert_eq!(key_remove.key, vec![0xAA; 32]);
        assert_eq!(key_remove.signature, vec![0xBB; 65]);
        assert_eq!(key_remove.signature_type, 2);
        assert_eq!(key_remove.deadline, 1_700_000_500);
        assert_eq!(key_remove.nonce, 7);

        let serialized = serde_json::to_value(&json).expect("serialize MessageData");
        let body = &serialized["keyRemoveBody"];
        assert_eq!(body["key"], format!("0x{}", "aa".repeat(32)));
        assert_eq!(body["signature"], format!("0x{}", "bb".repeat(65)));
        assert_eq!(body["signatureType"], 2);
        assert_eq!(body["nonce"], 7);
    }

    #[test]
    fn key_add_body_drops_unknown_scope_ints() {
        // Forward-compat: if a future protobuf adds a MessageType variant, the
        // mapper should silently drop the unknown int rather than failing the
        // whole response. Validation rejects unknown scopes at merge time.
        let proto_body = proto::KeyAddBody {
            key: vec![0x01; 32],
            key_type: 1,
            custody_signature: vec![],
            deadline: 0,
            nonce: 0,
            metadata: vec![],
            metadata_type: 1,
            registration_tx_hash: vec![],
            scopes: vec![MessageType::CastAdd as i32, 9999],
            ttl: 1,
        };
        let json = map_proto_message_data_to_json_message_data(sample_message_data(
            Body::KeyAddBody(proto_body),
        ))
        .unwrap();
        let scopes = json.key_add_body.unwrap().scopes;
        assert_eq!(scopes, vec!["MESSAGE_TYPE_CAST_ADD".to_string()]);
    }
}

#[cfg(test)]
mod protobuf_cors_preflight_tests {
    use super::*;

    fn preflight(path: &str) -> Request<()> {
        Request::builder()
            .method(Method::OPTIONS)
            .uri(path)
            .header("Origin", "https://client.example")
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "content-type")
            .body(())
            .unwrap()
    }

    #[tokio::test]
    async fn protobuf_cors_preflight_supported_routes() {
        for path in [
            "/v1/submitMessage",
            "/v1/validateMessage",
            "/v1/submitBulkMessages",
        ] {
            let response =
                protobuf_cors_preflight(&preflight(path), &HeaderValue::from_static("*")).unwrap();

            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert_eq!(response.headers()["access-control-allow-origin"], "*");
            assert_eq!(response.headers()["access-control-allow-methods"], "POST");
            assert_eq!(
                response.headers()["access-control-allow-headers"],
                "Content-Type, Authorization"
            );
            assert!(!response
                .headers()
                .contains_key("access-control-allow-credentials"));
            assert!(response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty());
        }
    }

    #[test]
    fn protobuf_cors_preflight_preserves_configured_origin() {
        let cors_origin = HeaderValue::from_static("https://allowed.example");

        let response =
            protobuf_cors_preflight(&preflight("/v1/submitMessage"), &cors_origin).unwrap();

        assert_eq!(
            response.headers()["access-control-allow-origin"],
            "https://allowed.example"
        );
    }

    #[test]
    fn protobuf_cors_preflight_does_not_reflect_requested_headers() {
        let mut request = preflight("/v1/submitMessage");

        request.headers_mut().insert(
            "access-control-request-headers",
            HeaderValue::from_static("content-type,x-unexpected-header"),
        );

        let response = protobuf_cors_preflight(&request, &HeaderValue::from_static("*")).unwrap();

        assert_eq!(
            response.headers()["access-control-allow-headers"],
            "Content-Type, Authorization"
        );
    }

    #[test]
    fn protobuf_cors_preflight_ignores_unknown_routes() {
        for path in ["/", "/v1/info", "/admin", "/unknown"] {
            assert!(
                protobuf_cors_preflight(&preflight(path), &HeaderValue::from_static("*")).is_none()
            );
        }
    }

    #[test]
    fn protobuf_cors_preflight_never_intercepts_actual_post() {
        let mut request = preflight("/v1/submitMessage");
        *request.method_mut() = Method::POST;

        assert!(protobuf_cors_preflight(&request, &HeaderValue::from_static("*")).is_none());
    }

    #[test]
    fn protobuf_cors_preflight_requires_post_preflight() {
        let mut request = preflight("/v1/submitMessage");

        request.headers_mut().insert(
            "access-control-request-method",
            HeaderValue::from_static("DELETE"),
        );

        assert!(protobuf_cors_preflight(&request, &HeaderValue::from_static("*")).is_none());
    }

    #[test]
    fn protobuf_cors_preflight_requires_origin() {
        let mut request = preflight("/v1/submitMessage");
        request.headers_mut().remove("origin");

        assert!(protobuf_cors_preflight(&request, &HeaderValue::from_static("*")).is_none());
    }
}

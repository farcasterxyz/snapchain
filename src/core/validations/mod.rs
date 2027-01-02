use error::ValidationError;

use crate::proto::{self, message_data::Body, CastId};

pub mod cast;
pub mod contract_signature;
pub mod error;
pub mod key;
pub mod link;
pub mod message;
pub mod reaction;
pub mod verification;

#[cfg(test)]
mod message_tests;

#[cfg(test)]
mod validations_tests;

#[cfg(test)]
mod cast_tests;

#[cfg(test)]
mod reaction_tests;

#[cfg(test)]
mod link_tests;

pub fn validate_fid(fid: u64) -> Result<(), ValidationError> {
    match fid {
        0 => Err(ValidationError::FidIsMissing),
        _f => Ok(()),
    }
}

/// Storage keys hold 32-bit fids. Rejects a message whose author, or a fid that its body writes to
/// a storage key, does not fit.
pub fn validate_fids_fit_storage_keys(data: &proto::MessageData) -> Result<(), ValidationError> {
    let cast_fid = |cast_id: &Option<CastId>| cast_id.as_ref().map_or(0, |id| id.fid);
    let in_range = |fid: u64| u32::try_from(fid).is_ok();

    let body_in_range = match &data.body {
        Some(Body::LendStorageBody(body)) => in_range(body.to_fid),
        Some(Body::LinkBody(body)) => match &body.target {
            Some(proto::link_body::Target::TargetFid(fid)) => in_range(*fid),
            None => true,
        },
        Some(Body::LinkCompactStateBody(body)) => body.target_fids.iter().all(|f| in_range(*f)),
        Some(Body::ReactionBody(body)) => match &body.target {
            Some(proto::reaction_body::Target::TargetCastId(id)) => in_range(id.fid),
            _ => true,
        },
        Some(Body::CastAddBody(body)) => {
            let parent_in_range = match &body.parent {
                Some(proto::cast_add_body::Parent::ParentCastId(id)) => in_range(id.fid),
                _ => true,
            };
            let root = body.chain.as_ref().map_or(0, |chain| cast_fid(&chain.root));
            parent_in_range && in_range(root) && body.mentions.iter().all(|f| in_range(*f))
        }
        _ => true,
    };

    if in_range(data.fid) && body_in_range {
        Ok(())
    } else {
        Err(ValidationError::FidOutOfRange)
    }
}

pub fn validate_cast_id(cast_id: &CastId) -> Result<(), ValidationError> {
    validate_fid(cast_id.fid)?;

    if cast_id.hash.len() != 20 {
        return Err(ValidationError::HashIsMissing);
    }

    Ok(())
}

pub fn validate_url(url: &str) -> Result<(), ValidationError> {
    let url_bytes = url.as_bytes();

    if url_bytes.is_empty() {
        return Err(ValidationError::UrlTooShort);
    }

    if url_bytes.len() > 256 {
        return Err(ValidationError::UrlTooLong);
    }

    Ok(())
}

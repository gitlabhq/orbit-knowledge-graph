use crate::api::{ServerVersion, StoreError};

pub fn parse_server_version(raw: &str) -> Result<ServerVersion, StoreError> {
    let trimmed = raw.trim();
    let token = trimmed.split(['-', ' ', '+']).next().unwrap_or("");
    if token.is_empty() {
        return Err(StoreError::InvalidServerVersion(raw.to_owned()));
    }

    let parts: Vec<u32> = token
        .split('.')
        .map(|part| {
            part.parse::<u32>()
                .map_err(|_| StoreError::InvalidServerVersion(raw.to_owned()))
        })
        .collect::<Result<_, _>>()?;

    if parts.len() < 2 || parts.len() > 4 {
        return Err(StoreError::InvalidServerVersion(raw.to_owned()));
    }

    Ok(ServerVersion::new(
        parts[0],
        parts[1],
        parts.get(2).copied().unwrap_or(0),
        parts.get(3).copied().unwrap_or(0),
    ))
}

pub fn check_minimum_version(
    current: ServerVersion,
    minimum: ServerVersion,
) -> Result<(), StoreError> {
    if current < minimum {
        return Err(StoreError::ServerTooOld { current, minimum });
    }
    Ok(())
}

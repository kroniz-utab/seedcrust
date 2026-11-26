use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::MseedError;

/// Legacy fixed-width miniSEED v2 stream identifier fields (`NET[2]`, `STA[5]`, `LOC[2]`, `CHA[3]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct V2Nslc {
    pub network: [u8; 2],
    pub station: [u8; 5],
    pub location: [u8; 2],
    pub channel: [u8; 3],
}

/// Canonical FDSN Source Identifier (`FDSN:NN_SSSSS_LL_B_S_SS`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SourceId {
    network: String,
    station: String,
    location: String,
    band: String,
    source: String,
    subsource: String,
}

impl SourceId {
    /// Construct a validated [`SourceId`] from its 6 structured FDSN components.
    pub fn new(
        network: impl Into<String>,
        station: impl Into<String>,
        location: impl Into<String>,
        band: impl Into<String>,
        source: impl Into<String>,
        subsource: impl Into<String>,
    ) -> Result<Self, MseedError> {
        let sid = Self {
            network: network.into(),
            station: station.into(),
            location: location.into(),
            band: band.into(),
            source: source.into(),
            subsource: subsource.into(),
        };
        sid.validate()?;
        Ok(sid)
    }

    fn validate(&self) -> Result<(), MseedError> {
        for (name, val) in [
            ("network", &self.network),
            ("station", &self.station),
            ("location", &self.location),
            ("band", &self.band),
            ("source", &self.source),
            ("subsource", &self.subsource),
        ] {
            if val.contains(['_', ':', '\0', '/', '\\', '*', '?', '[', ']', '.'])
                || val.chars().any(|c| c.is_whitespace() || c.is_control())
            {
                return Err(MseedError::InvalidSourceId(format!(
                    "field '{name}' contains invalid character in {val:?}"
                )));
            }
        }
        // FDSN URN length: "FDSN:" (5) + 5 underscores + 6 components <= 255 (v3 uint8 sidlength)
        let total_len = 10
            + self.network.len()
            + self.station.len()
            + self.location.len()
            + self.band.len()
            + self.source.len()
            + self.subsource.len();
        if total_len > 255 {
            return Err(MseedError::InvalidSourceId(format!(
                "SourceId exceeds 255-byte limit ({total_len} bytes)"
            )));
        }
        Ok(())
    }

    /// Parse a canonical FDSN SourceId (`FDSN:...` or `XFDSN:...`, including optional sub-namespaces).
    pub fn parse(raw: &str) -> Result<Self, MseedError> {
        let rest = if let Some(r) = raw.strip_prefix("FDSN:") {
            r
        } else if let Some(r) = raw.strip_prefix("XFDSN:") {
            r
        } else {
            return Err(MseedError::InvalidSourceId(format!(
                "expected 'FDSN:' or 'XFDSN:' prefix, got {raw:?}"
            )));
        };

        // Match libmseed `ms_sid2nslc_n`: skip optional additional namespace prefixes up to last ':'
        let body = match rest.rsplit_once(':') {
            Some((_, tail)) => tail,
            None => rest,
        };

        let mut parts = body.split('_');
        let network = parts
            .next()
            .ok_or_else(|| MseedError::InvalidSourceId(raw.to_string()))?;
        let station = parts
            .next()
            .ok_or_else(|| MseedError::InvalidSourceId(raw.to_string()))?;
        let location = parts
            .next()
            .ok_or_else(|| MseedError::InvalidSourceId(raw.to_string()))?;
        let band = parts
            .next()
            .ok_or_else(|| MseedError::InvalidSourceId(raw.to_string()))?;
        let source = parts
            .next()
            .ok_or_else(|| MseedError::InvalidSourceId(raw.to_string()))?;
        let subsource = parts
            .next()
            .ok_or_else(|| MseedError::InvalidSourceId(raw.to_string()))?;

        if parts.next().is_some() {
            return Err(MseedError::InvalidSourceId(format!(
                "expected exactly 5 '_' delimiters in {raw:?}"
            )));
        }

        Self::new(network, station, location, band, source, subsource)
    }

    /// Construct from legacy SEED `(network, station, location, channel)` strings (v2 or SEED NSLC).
    pub fn from_nslc(
        network: &str,
        station: &str,
        location: &str,
        channel: &str,
    ) -> Result<Self, MseedError> {
        let net = clean_spaces(network);
        let sta = clean_spaces(station);
        let loc = clean_spaces(location);
        let cha = clean_spaces(channel);
        let mut chars = cha.chars();
        let (band, source, subsource) = if cha.chars().count() == 3 {
            let b = chars.next().map(|c| c.to_string()).unwrap_or_default();
            let s = chars.next().map(|c| c.to_string()).unwrap_or_default();
            let p = chars.next().map(|c| c.to_string()).unwrap_or_default();
            (b, s, p)
        } else {
            let mut segs = channel.split('_');
            let b = clean_spaces(segs.next().unwrap_or_default());
            let s = clean_spaces(segs.next().unwrap_or_default());
            let p = clean_spaces(segs.next().unwrap_or_default());
            if segs.next().is_some() {
                return Err(MseedError::InvalidSourceId(format!(
                    "invalid channel specification {channel:?}"
                )));
            }
            (b, s, p)
        };
        Self::new(net, sta, loc, band, source, subsource)
    }

    /// Construct from fixed-width miniSEED v2 header byte arrays (lossless `""` <-> `"  "`).
    pub fn from_v2_nslc(
        network: &[u8; 2],
        station: &[u8; 5],
        location: &[u8; 2],
        channel: &[u8; 3],
    ) -> Result<Self, MseedError> {
        let net = clean_v2_bytes(network)?;
        let sta = clean_v2_bytes(station)?;
        let loc = clean_v2_bytes(location)?;
        let band = clean_v2_byte(channel[0])?;
        let source = clean_v2_byte(channel[1])?;
        let subsource = clean_v2_byte(channel[2])?;
        Self::new(net, sta, loc, band, source, subsource)
    }

    /// Convert to fixed-width miniSEED v2 `(NET[2], STA[5], LOC[2], CHA[3])`,
    /// returning [`MseedError::SourceIdExceedsV2`] if any v3 field exceeds v2 limits.
    pub fn to_v2_nslc(&self) -> Result<V2Nslc, MseedError> {
        let net = encode_v2_field::<2>("network", &self.network)?;
        let sta = encode_v2_field::<5>("station", &self.station)?;
        let loc = encode_v2_field::<2>("location", &self.location)?;
        let cha = [
            encode_v2_char("band", &self.band)?,
            encode_v2_char("source", &self.source)?,
            encode_v2_char("subsource", &self.subsource)?,
        ];
        Ok(V2Nslc {
            network: net,
            station: sta,
            location: loc,
            channel: cha,
        })
    }

    pub fn network(&self) -> &str {
        &self.network
    }

    pub fn station(&self) -> &str {
        &self.station
    }

    pub fn location(&self) -> &str {
        &self.location
    }

    pub fn band(&self) -> &str {
        &self.band
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn subsource(&self) -> &str {
        &self.subsource
    }

    /// Return the channel string (`"BHZ"` if 1-char codes, otherwise `"B_S_SS"`).
    pub fn channel_code(&self) -> String {
        if self.band.len() == 1 && self.source.len() == 1 && self.subsource.len() == 1 {
            format!("{}{}{}", self.band, self.source, self.subsource)
        } else {
            format!("{}_{}_{}", self.band, self.source, self.subsource)
        }
    }

    /// Return legacy dot-separated SEED form `"NET.STA.LOC.CHA"`.
    pub fn to_seed_string(&self) -> String {
        format!(
            "{}.{}.{}.{}",
            self.network,
            self.station,
            self.location,
            self.channel_code()
        )
    }

    /// Return canonical `"FDSN:NN_SSSSS_LL_B_S_SS"` URN.
    pub fn as_urn(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FDSN:{}_{}_{}_{}_{}_{}",
            self.network, self.station, self.location, self.band, self.source, self.subsource
        )
    }
}

impl FromStr for SourceId {
    type Err = MseedError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for SourceId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for SourceId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

fn clean_spaces(s: &str) -> String {
    s.chars().filter(|&c| c != ' ' && c != '\0').collect()
}

fn clean_v2_bytes(bytes: &[u8]) -> Result<String, MseedError> {
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b == 0 || b == b' ' {
            continue;
        }
        if !b.is_ascii() || b.is_ascii_control() {
            return Err(MseedError::InvalidSourceId(format!(
                "non-ASCII or control byte 0x{b:02x} in v2 identifier"
            )));
        }
        out.push(b as char);
    }
    Ok(out)
}

fn clean_v2_byte(b: u8) -> Result<String, MseedError> {
    if b == 0 || b == b' ' {
        Ok(String::new())
    } else if !b.is_ascii() || b.is_ascii_control() {
        Err(MseedError::InvalidSourceId(format!(
            "non-ASCII or control byte 0x{b:02x} in v2 channel"
        )))
    } else {
        Ok((b as char).to_string())
    }
}

fn encode_v2_field<const N: usize>(
    field: &'static str,
    value: &str,
) -> Result<[u8; N], MseedError> {
    if !value.is_ascii() || value.len() > N {
        return Err(MseedError::SourceIdExceedsV2 {
            field,
            value: value.to_string(),
            max_len: N,
        });
    }
    let mut out = [b' '; N];
    out[..value.len()].copy_from_slice(value.as_bytes());
    Ok(out)
}

fn encode_v2_char(field: &'static str, value: &str) -> Result<u8, MseedError> {
    if !value.is_ascii() || value.len() != 1 {
        return Err(MseedError::SourceIdExceedsV2 {
            field,
            value: value.to_string(),
            max_len: 1,
        });
    }
    Ok(value.as_bytes()[0])
}

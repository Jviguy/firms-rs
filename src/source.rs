use serde::{Deserialize, Serialize};
use std::fmt;

/// The sensor/satellite data source to query.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Source {
    ModisNrt,
    ModisSp,
    ViirsSnppNrt,
    ViirsSnppSp,
    ViirsNoaa20Nrt,
    ViirsNoaa20Sp,
    ViirsNoaa21Nrt,
    /// Only available over US / Canada.
    LandsatNrt,
}

impl Source {
    pub const fn as_str(self) -> &'static str {
        match self {
            Source::ModisNrt => "MODIS_NRT",
            Source::ModisSp => "MODIS_SP",
            Source::ViirsSnppNrt => "VIIRS_SNPP_NRT",
            Source::ViirsSnppSp => "VIIRS_SNPP_SP",
            Source::ViirsNoaa20Nrt => "VIIRS_NOAA20_NRT",
            Source::ViirsNoaa20Sp => "VIIRS_NOAA20_SP",
            Source::ViirsNoaa21Nrt => "VIIRS_NOAA21_NRT",
            Source::LandsatNrt => "LANDSAT_NRT",
        }
    }

    pub const fn family(self) -> Family {
        match self {
            Source::ModisNrt | Source::ModisSp => Family::Modis,
            Source::ViirsSnppNrt
            | Source::ViirsSnppSp
            | Source::ViirsNoaa20Nrt
            | Source::ViirsNoaa20Sp
            | Source::ViirsNoaa21Nrt => Family::Viirs,
            Source::LandsatNrt => Family::Landsat,
        }
    }
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sensor family — determines the CSV schema shape.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Family {
    Modis,
    Viirs,
    Landsat,
}

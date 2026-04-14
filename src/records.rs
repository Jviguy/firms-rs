use serde::{Deserialize, Serialize};
use time::{Date, OffsetDateTime, Time};

/// Confidence classification. Differs by sensor: MODIS reports a 0–100
/// integer, VIIRS NRT reports a `l`/`n`/`h` category, VIIRS SP reports a
/// 0–100 integer, Landsat reports a category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Confidence {
    Numeric(u8),
    Category(ConfidenceCategory),
}

impl Confidence {
    /// Best-effort 0–100 normalization. Category mapping follows the
    /// convention used by the NASA FIRMS documentation: `low≈30`,
    /// `nominal≈50`, `high≈90`.
    pub fn percent(self) -> u8 {
        match self {
            Confidence::Numeric(n) => n.min(100),
            Confidence::Category(c) => c.percent(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConfidenceCategory {
    #[serde(alias = "l", alias = "L")]
    Low,
    #[serde(alias = "n", alias = "N")]
    Nominal,
    #[serde(alias = "h", alias = "H")]
    High,
}

impl ConfidenceCategory {
    pub fn percent(self) -> u8 {
        match self {
            ConfidenceCategory::Low => 30,
            ConfidenceCategory::Nominal => 50,
            ConfidenceCategory::High => 90,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DayNight {
    #[serde(alias = "D", alias = "d")]
    Day,
    #[serde(alias = "N", alias = "n")]
    Night,
}

/// Classification of a thermal anomaly source. Only present on the SP
/// (standard) product — not available in NRT feeds. Filter on this when
/// building vegetation-fire polygons to exclude volcanoes and industrial
/// flares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireType {
    /// Presumed vegetation fire.
    Vegetation,
    /// Active volcano.
    Volcano,
    /// Other static land source (typically a gas flare or industrial heat).
    StaticLand,
    /// Offshore / marine detection.
    Offshore,
    /// Future-proofing: unknown type code returned by FIRMS.
    Unknown(u8),
}

impl FireType {
    pub fn from_raw(code: u8) -> Self {
        match code {
            0 => FireType::Vegetation,
            1 => FireType::Volcano,
            2 => FireType::StaticLand,
            3 => FireType::Offshore,
            other => FireType::Unknown(other),
        }
    }

    pub fn is_wildfire(self) -> bool {
        matches!(self, FireType::Vegetation)
    }
}

mod date_fmt {
    use serde::{Deserialize, Deserializer, Serializer};
    use time::{Date, macros::format_description};
    const FMT: &[time::format_description::FormatItem<'static>] =
        format_description!("[year]-[month]-[day]");

    pub fn serialize<S: Serializer>(d: &Date, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&d.format(FMT).map_err(serde::ser::Error::custom)?)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Date, D::Error> {
        let s = <&str>::deserialize(d)?;
        Date::parse(s, FMT).map_err(serde::de::Error::custom)
    }
}

mod time_fmt {
    use serde::{Deserialize, Deserializer, Serializer};
    /// FIRMS `acq_time` is `HHMM` as an integer/string.
    pub fn serialize<S: Serializer>(t: &u16, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format!("{:04}", t))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
        let s = <&str>::deserialize(d)?;
        s.trim().parse().map_err(serde::de::Error::custom)
    }
}

/// A MODIS fire detection record (Aqua / Terra).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModisRecord {
    pub latitude: f64,
    pub longitude: f64,
    pub brightness: f32,
    pub scan: f32,
    pub track: f32,
    #[serde(with = "date_fmt")]
    pub acq_date: Date,
    #[serde(with = "time_fmt")]
    pub acq_time: u16,
    pub satellite: String,
    #[serde(default)]
    pub instrument: String,
    pub confidence: u8,
    pub version: String,
    pub bright_t31: f32,
    pub frp: f32,
    pub daynight: DayNight,
    /// Raw `type` code — only present in the SP (standard) product.
    /// Use [`ModisRecord::fire_type`] for a parsed enum.
    #[serde(rename = "type", default)]
    pub type_raw: Option<u8>,
}

impl ModisRecord {
    pub fn fire_type(&self) -> Option<FireType> {
        self.type_raw.map(FireType::from_raw)
    }
    pub fn acq_datetime(&self) -> OffsetDateTime {
        combine_datetime(self.acq_date, self.acq_time)
    }
    pub fn pixel_footprint(&self) -> [(f64, f64); 4] {
        pixel_quad(self.latitude, self.longitude, self.scan, self.track)
    }
    /// Brightness temperature difference `T4 - T11`. A classic
    /// false-alarm filter for MODIS fire detection (positive values →
    /// likely real fire).
    pub fn bt_difference(&self) -> f32 {
        self.brightness - self.bright_t31
    }
}

/// A VIIRS fire detection record (SNPP / NOAA-20 / NOAA-21).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViirsRecord {
    pub latitude: f64,
    pub longitude: f64,
    pub bright_ti4: f32,
    pub scan: f32,
    pub track: f32,
    #[serde(with = "date_fmt")]
    pub acq_date: Date,
    #[serde(with = "time_fmt")]
    pub acq_time: u16,
    pub satellite: String,
    #[serde(default)]
    pub instrument: String,
    pub confidence: Confidence,
    pub version: String,
    pub bright_ti5: f32,
    pub frp: f32,
    pub daynight: DayNight,
    /// Raw `type` code — only present in the SP (standard) product.
    /// Use [`ViirsRecord::fire_type`] for a parsed enum.
    #[serde(rename = "type", default)]
    pub type_raw: Option<u8>,
}

impl ViirsRecord {
    pub fn fire_type(&self) -> Option<FireType> {
        self.type_raw.map(FireType::from_raw)
    }
    pub fn acq_datetime(&self) -> OffsetDateTime {
        combine_datetime(self.acq_date, self.acq_time)
    }
    pub fn pixel_footprint(&self) -> [(f64, f64); 4] {
        pixel_quad(self.latitude, self.longitude, self.scan, self.track)
    }
    /// Brightness temperature difference `Ti4 - Ti5`. Analog of the MODIS
    /// T4 − T11 false-alarm test.
    pub fn bt_difference(&self) -> f32 {
        self.bright_ti4 - self.bright_ti5
    }
}

/// A Landsat fire detection record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LandsatRecord {
    pub latitude: f64,
    pub longitude: f64,
    #[serde(default)]
    pub path: Option<u32>,
    #[serde(default)]
    pub row: Option<u32>,
    #[serde(default)]
    pub scan: Option<f32>,
    #[serde(default)]
    pub track: Option<f32>,
    #[serde(with = "date_fmt")]
    pub acq_date: Date,
    #[serde(with = "time_fmt")]
    pub acq_time: u16,
    pub satellite: String,
    pub confidence: ConfidenceCategory,
    pub daynight: DayNight,
}

impl LandsatRecord {
    pub fn acq_datetime(&self) -> OffsetDateTime {
        combine_datetime(self.acq_date, self.acq_time)
    }
    /// Returns `None` when FIRMS omits `scan`/`track` for this row.
    pub fn pixel_footprint(&self) -> Option<[(f64, f64); 4]> {
        match (self.scan, self.track) {
            (Some(s), Some(t)) => Some(pixel_quad(self.latitude, self.longitude, s, t)),
            _ => None,
        }
    }
}

/// Unified record — dispatched on [`Source::family`](crate::Source::family).
#[derive(Debug, Clone)]
pub enum FireRecord {
    Modis(ModisRecord),
    Viirs(ViirsRecord),
    Landsat(LandsatRecord),
}

impl FireRecord {
    pub fn latitude(&self) -> f64 {
        match self {
            FireRecord::Modis(r) => r.latitude,
            FireRecord::Viirs(r) => r.latitude,
            FireRecord::Landsat(r) => r.latitude,
        }
    }
    pub fn longitude(&self) -> f64 {
        match self {
            FireRecord::Modis(r) => r.longitude,
            FireRecord::Viirs(r) => r.longitude,
            FireRecord::Landsat(r) => r.longitude,
        }
    }
    pub fn acq_date(&self) -> Date {
        match self {
            FireRecord::Modis(r) => r.acq_date,
            FireRecord::Viirs(r) => r.acq_date,
            FireRecord::Landsat(r) => r.acq_date,
        }
    }
    pub fn acq_time_hhmm(&self) -> u16 {
        match self {
            FireRecord::Modis(r) => r.acq_time,
            FireRecord::Viirs(r) => r.acq_time,
            FireRecord::Landsat(r) => r.acq_time,
        }
    }
    /// Combined UTC acquisition timestamp. Seconds are always zero
    /// (FIRMS reports to the minute).
    pub fn acq_datetime(&self) -> OffsetDateTime {
        match self {
            FireRecord::Modis(r) => r.acq_datetime(),
            FireRecord::Viirs(r) => r.acq_datetime(),
            FireRecord::Landsat(r) => r.acq_datetime(),
        }
    }
    /// Unified 0–100 confidence. Categorical values are mapped via the
    /// standard `low=30 / nominal=50 / high=90` convention.
    pub fn confidence_percent(&self) -> u8 {
        match self {
            FireRecord::Modis(r) => r.confidence.min(100),
            FireRecord::Viirs(r) => r.confidence.percent(),
            FireRecord::Landsat(r) => r.confidence.percent(),
        }
    }
    pub fn daynight(&self) -> DayNight {
        match self {
            FireRecord::Modis(r) => r.daynight,
            FireRecord::Viirs(r) => r.daynight,
            FireRecord::Landsat(r) => r.daynight,
        }
    }
    /// Fire radiative power in MW. `None` for Landsat (not reported).
    pub fn frp(&self) -> Option<f32> {
        match self {
            FireRecord::Modis(r) => Some(r.frp),
            FireRecord::Viirs(r) => Some(r.frp),
            FireRecord::Landsat(_) => None,
        }
    }
    /// Parsed fire type. `None` for NRT products (only SP reports it).
    pub fn fire_type(&self) -> Option<FireType> {
        match self {
            FireRecord::Modis(r) => r.fire_type(),
            FireRecord::Viirs(r) => r.fire_type(),
            FireRecord::Landsat(_) => None,
        }
    }
    /// Approximate quadrilateral pixel footprint in `(lat, lng)` pairs,
    /// ordered SW, SE, NE, NW. `None` when scan/track are unavailable
    /// (Landsat rows that omit them). The approximation assumes the
    /// pixel axes align with geographic axes — adequate for clustering
    /// seed geometry but not survey-grade.
    pub fn pixel_footprint(&self) -> Option<[(f64, f64); 4]> {
        match self {
            FireRecord::Modis(r) => Some(r.pixel_footprint()),
            FireRecord::Viirs(r) => Some(r.pixel_footprint()),
            FireRecord::Landsat(r) => r.pixel_footprint(),
        }
    }
}

/// Row returned by the `data_availability` endpoint.
#[derive(Debug, Clone, Deserialize)]
pub struct DataAvailability {
    pub data_id: String,
    pub min_date: String,
    pub max_date: String,
}

// ---- helpers --------------------------------------------------------------

fn combine_datetime(date: Date, hhmm: u16) -> OffsetDateTime {
    let hh = (hhmm / 100).min(23) as u8;
    let mm = (hhmm % 100).min(59) as u8;
    let t = Time::from_hms(hh, mm, 0).unwrap_or(Time::MIDNIGHT);
    date.with_time(t).assume_utc()
}

/// 1 degree of latitude in km (spherical mean radius approximation).
const KM_PER_DEG_LAT: f64 = 111.32;

fn pixel_quad(lat: f64, lng: f64, scan_km: f32, track_km: f32) -> [(f64, f64); 4] {
    let half_lat = (track_km as f64 / 2.0) / KM_PER_DEG_LAT;
    // Longitude degrees shrink with latitude.
    let cos_lat = lat.to_radians().cos().max(1e-6);
    let half_lng = (scan_km as f64 / 2.0) / (KM_PER_DEG_LAT * cos_lat);
    [
        (lat - half_lat, lng - half_lng), // SW
        (lat - half_lat, lng + half_lng), // SE
        (lat + half_lat, lng + half_lng), // NE
        (lat + half_lat, lng - half_lng), // NW
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::date;

    #[test]
    fn fire_type_from_raw() {
        assert_eq!(FireType::from_raw(0), FireType::Vegetation);
        assert_eq!(FireType::from_raw(1), FireType::Volcano);
        assert_eq!(FireType::from_raw(2), FireType::StaticLand);
        assert_eq!(FireType::from_raw(3), FireType::Offshore);
        assert_eq!(FireType::from_raw(9), FireType::Unknown(9));
        assert!(FireType::Vegetation.is_wildfire());
        assert!(!FireType::Volcano.is_wildfire());
    }

    #[test]
    fn confidence_category_percent() {
        assert_eq!(ConfidenceCategory::Low.percent(), 30);
        assert_eq!(ConfidenceCategory::Nominal.percent(), 50);
        assert_eq!(ConfidenceCategory::High.percent(), 90);
        assert_eq!(Confidence::Numeric(73).percent(), 73);
        assert_eq!(Confidence::Numeric(250).percent(), 100);
        assert_eq!(Confidence::Category(ConfidenceCategory::High).percent(), 90);
    }

    #[test]
    fn combine_datetime_basic() {
        let dt = combine_datetime(date!(2024 - 07 - 04), 1337);
        assert_eq!(dt.hour(), 13);
        assert_eq!(dt.minute(), 37);
        assert_eq!(dt.second(), 0);
        assert_eq!(dt.date(), date!(2024 - 07 - 04));
    }

    #[test]
    fn combine_datetime_clamps_bad_values() {
        // Shouldn't panic even if upstream ever hands us garbage.
        let dt = combine_datetime(date!(2024 - 01 - 01), 9999);
        assert!(dt.hour() <= 23);
        assert!(dt.minute() <= 59);
    }

    #[test]
    fn pixel_quad_contains_center() {
        let quad = pixel_quad(37.0, -122.0, 0.75, 0.75);
        let (s_lat, w_lng) = quad[0];
        let (n_lat, e_lng) = quad[2];
        assert!(s_lat < 37.0 && 37.0 < n_lat);
        assert!(w_lng < -122.0 && -122.0 < e_lng);
    }

    #[test]
    fn pixel_quad_longitude_stretches_near_pole() {
        // At 60°N one degree of longitude is ~half of one degree at equator,
        // so the same scan_km should span ~twice as many longitude degrees.
        let eq = pixel_quad(0.0, 0.0, 1.0, 1.0);
        let polar = pixel_quad(60.0, 0.0, 1.0, 1.0);
        let eq_lng_span = eq[1].1 - eq[0].1;
        let polar_lng_span = polar[1].1 - polar[0].1;
        assert!(polar_lng_span > eq_lng_span * 1.9);
        assert!(polar_lng_span < eq_lng_span * 2.1);
    }

    // ---- CSV deserialization from fixtures --------------------------------

    fn parse_one<T: for<'de> serde::Deserialize<'de>>(csv: &str) -> T {
        let mut rdr = csv::Reader::from_reader(csv.as_bytes());
        rdr.deserialize::<T>()
            .next()
            .expect("one row")
            .expect("decodes")
    }

    #[test]
    fn decode_modis_nrt_row() {
        let csv = "latitude,longitude,brightness,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_t31,frp,daynight\n\
                   34.81246,-118.45693,304.87,1,1,2026-04-14,0427,Terra,MODIS,62,6.1NRT,280.69,10.18,N\n";
        let r: ModisRecord = parse_one(csv);
        assert_eq!(r.latitude, 34.81246);
        assert_eq!(r.acq_date, date!(2026 - 04 - 14));
        assert_eq!(r.acq_time, 427);
        assert_eq!(r.confidence, 62);
        assert_eq!(r.daynight, DayNight::Night);
        assert!(r.fire_type().is_none());
        let dt = r.acq_datetime();
        assert_eq!(dt.hour(), 4);
        assert_eq!(dt.minute(), 27);
        assert!((r.bt_difference() - (304.87 - 280.69)).abs() < 1e-3);
    }

    #[test]
    fn decode_modis_sp_row_with_type() {
        let csv = "latitude,longitude,brightness,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_t31,frp,daynight,type\n\
                   -3.5,120.1,330.2,1.2,1.1,2020-08-20,1402,Aqua,MODIS,88,6.1,295.0,45.3,D,1\n";
        let r: ModisRecord = parse_one(csv);
        assert_eq!(r.fire_type(), Some(FireType::Volcano));
        assert_eq!(r.daynight, DayNight::Day);
    }

    #[test]
    fn decode_viirs_nrt_categorical_confidence() {
        let csv = "latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_ti5,frp,daynight\n\
                   33.7771,-118.23979,296.35,0.63,0.72,2026-04-14,0850,N,VIIRS,n,2.0NRT,284.83,0.8,N\n";
        let r: ViirsRecord = parse_one(csv);
        assert_eq!(
            r.confidence,
            Confidence::Category(ConfidenceCategory::Nominal)
        );
        assert_eq!(r.confidence.percent(), 50);
    }

    #[test]
    fn decode_viirs_sp_numeric_confidence_and_type() {
        let csv = "latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_ti5,frp,daynight,type\n\
                   33.7,-118.2,301.1,0.5,0.5,2024-08-01,1230,N,VIIRS,77,2.0,285.0,12.5,D,0\n";
        let r: ViirsRecord = parse_one(csv);
        assert_eq!(r.confidence, Confidence::Numeric(77));
        assert_eq!(r.fire_type(), Some(FireType::Vegetation));
    }

    #[test]
    fn decode_landsat_row() {
        let csv = "latitude,longitude,path,row,scan,track,acq_date,acq_time,satellite,confidence,daynight\n\
                   45.0,-120.0,44,30,0.03,0.03,2024-07-01,1830,LANDSAT_8,H,D\n";
        let r: LandsatRecord = parse_one(csv);
        assert_eq!(r.path, Some(44));
        assert_eq!(r.row, Some(30));
        assert_eq!(r.confidence, ConfidenceCategory::High);
        assert!(r.pixel_footprint().is_some());
    }
}

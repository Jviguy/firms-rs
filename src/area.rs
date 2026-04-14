use crate::error::{Error, Result};
use std::fmt;

/// Geographic bounding box in WGS84 degrees.
///
/// The FIRMS API expects `west,south,east,north`. `west < east` and
/// `south < north`. Longitude wrap-around across the antimeridian is
/// not supported by the upstream API.
#[derive(Debug, Copy, Clone, PartialEq)]
pub struct BoundingBox {
    pub west: f64,
    pub south: f64,
    pub east: f64,
    pub north: f64,
}

impl BoundingBox {
    pub fn new(west: f64, south: f64, east: f64, north: f64) -> Result<Self> {
        if !(-180.0..=180.0).contains(&west) || !(-180.0..=180.0).contains(&east) {
            return Err(Error::InvalidBoundingBox("longitude out of [-180, 180]"));
        }
        if !(-90.0..=90.0).contains(&south) || !(-90.0..=90.0).contains(&north) {
            return Err(Error::InvalidBoundingBox("latitude out of [-90, 90]"));
        }
        if west >= east {
            return Err(Error::InvalidBoundingBox("west must be < east"));
        }
        if south >= north {
            return Err(Error::InvalidBoundingBox("south must be < north"));
        }
        Ok(Self {
            west,
            south,
            east,
            north,
        })
    }

    /// Whole-world bounding box. Serializes to the literal `world`.
    pub const WORLD: Area = Area::World;

    pub fn area(self) -> Area {
        Area::Box(self)
    }

    /// Split this bounding box into an axis-aligned grid of sub-boxes,
    /// each no wider than `max_width_deg` and no taller than
    /// `max_height_deg`. Useful for fanning large queries across a
    /// [`Pool`](crate::Pool) of map keys with `buffer_unordered`.
    ///
    /// The last column / row may be slightly narrower if the span
    /// doesn't divide evenly. Panics if either dimension is <= 0.
    pub fn tile(self, max_width_deg: f64, max_height_deg: f64) -> Vec<BoundingBox> {
        assert!(
            max_width_deg > 0.0 && max_height_deg > 0.0,
            "tile dimensions must be positive"
        );
        let w_span = self.east - self.west;
        let h_span = self.north - self.south;
        let nx = ((w_span / max_width_deg).ceil() as usize).max(1);
        let ny = ((h_span / max_height_deg).ceil() as usize).max(1);
        let dx = w_span / nx as f64;
        let dy = h_span / ny as f64;
        let mut tiles = Vec::with_capacity(nx * ny);
        for j in 0..ny {
            for i in 0..nx {
                let w = self.west + dx * i as f64;
                let s = self.south + dy * j as f64;
                tiles.push(BoundingBox {
                    west: w,
                    south: s,
                    east: w + dx,
                    north: s + dy,
                });
            }
        }
        tiles
    }
}

/// Area target — either a bounding box or the keyword `world`.
#[derive(Debug, Copy, Clone, PartialEq)]
pub enum Area {
    Box(BoundingBox),
    World,
}

impl fmt::Display for Area {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Area::World => f.write_str("world"),
            Area::Box(b) => write!(f, "{},{},{},{}", b.west, b.south, b.east, b.north),
        }
    }
}

impl From<BoundingBox> for Area {
    fn from(b: BoundingBox) -> Self {
        Area::Box(b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid() {
        let b = BoundingBox::new(-10.0, -5.0, 10.0, 5.0).unwrap();
        assert_eq!(b.west, -10.0);
        assert_eq!(b.north, 5.0);
    }

    #[test]
    fn rejects_inverted_longitude() {
        assert!(BoundingBox::new(10.0, 0.0, -10.0, 5.0).is_err());
        assert!(BoundingBox::new(5.0, 0.0, 5.0, 5.0).is_err());
    }

    #[test]
    fn rejects_inverted_latitude() {
        assert!(BoundingBox::new(-1.0, 10.0, 1.0, -10.0).is_err());
    }

    #[test]
    fn rejects_out_of_range() {
        assert!(BoundingBox::new(-181.0, 0.0, 0.0, 10.0).is_err());
        assert!(BoundingBox::new(0.0, -91.0, 10.0, 10.0).is_err());
        assert!(BoundingBox::new(0.0, 0.0, 181.0, 10.0).is_err());
        assert!(BoundingBox::new(0.0, 0.0, 10.0, 91.0).is_err());
    }

    #[test]
    fn area_display_formats() {
        let bb = BoundingBox::new(-10.5, -5.25, 10.5, 5.25).unwrap().area();
        assert_eq!(bb.to_string(), "-10.5,-5.25,10.5,5.25");
        assert_eq!(Area::World.to_string(), "world");
    }

    #[test]
    fn tile_single_returns_one() {
        let bb = BoundingBox::new(-10.0, -10.0, 10.0, 10.0).unwrap();
        let tiles = bb.tile(100.0, 100.0);
        assert_eq!(tiles.len(), 1);
        assert_eq!(tiles[0], bb);
    }

    #[test]
    fn tile_exact_grid() {
        let bb = BoundingBox::new(0.0, 0.0, 10.0, 10.0).unwrap();
        let tiles = bb.tile(5.0, 5.0);
        assert_eq!(tiles.len(), 4);
        // Tiles must cover the full span with no gaps and no overlap.
        let mut xs: Vec<(f64, f64)> = tiles.iter().map(|t| (t.west, t.east)).collect();
        xs.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
        xs.dedup();
        assert_eq!(xs, vec![(0.0, 5.0), (5.0, 10.0)]);
    }

    #[test]
    fn tile_uneven_div_still_covers() {
        let bb = BoundingBox::new(0.0, 0.0, 10.0, 10.0).unwrap();
        let tiles = bb.tile(3.0, 3.0);
        // ceil(10/3) = 4 per axis → 16 tiles, each 2.5 deg wide.
        assert_eq!(tiles.len(), 16);
        // Extents must match the original bbox exactly.
        let min_w = tiles.iter().map(|t| t.west).fold(f64::INFINITY, f64::min);
        let max_e = tiles
            .iter()
            .map(|t| t.east)
            .fold(f64::NEG_INFINITY, f64::max);
        let min_s = tiles.iter().map(|t| t.south).fold(f64::INFINITY, f64::min);
        let max_n = tiles
            .iter()
            .map(|t| t.north)
            .fold(f64::NEG_INFINITY, f64::max);
        assert!((min_w - 0.0).abs() < 1e-9);
        assert!((max_e - 10.0).abs() < 1e-9);
        assert!((min_s - 0.0).abs() < 1e-9);
        assert!((max_n - 10.0).abs() < 1e-9);
    }
}

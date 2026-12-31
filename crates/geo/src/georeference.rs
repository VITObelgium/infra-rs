use crate::{
    ArrayDataType, ArrayNum, Cell, Error, GeoTransform, LatLonBounds, Point, RasterScale, RasterSize, Rect, Result, Tile,
    array::{ArrayMetadata, Columns, Rows},
    crs::{self, Epsg},
    raster::{self},
    srs::{projection_from_epsg, projection_to_epsg, projection_to_geo_epsg},
};
use approx::{AbsDiffEq, RelativeEq};
use num::{NumCast, ToPrimitive};
use std::ops::Div;

#[derive(Clone, Copy, Debug, PartialEq, Default)]
pub struct CellSize {
    x: f64,
    y: f64,
}

impl AbsDiffEq for CellSize {
    type Epsilon = <f64 as AbsDiffEq>::Epsilon;

    fn default_epsilon() -> <f64 as AbsDiffEq>::Epsilon {
        f64::default_epsilon()
    }

    fn abs_diff_eq(&self, other: &Self, epsilon: <f64 as AbsDiffEq>::Epsilon) -> bool {
        f64::abs_diff_eq(&self.x, &other.x, epsilon) && f64::abs_diff_eq(&self.y, &other.y, epsilon)
    }
}

impl RelativeEq for CellSize {
    fn default_relative_epsilon() -> Self::Epsilon {
        f64::default_relative_epsilon()
    }

    fn default_max_relative() -> <f64 as AbsDiffEq>::Epsilon {
        f64::default_max_relative()
    }

    fn relative_eq(&self, other: &Self, epsilon: <f64 as AbsDiffEq>::Epsilon, max_relative: <f64 as AbsDiffEq>::Epsilon) -> bool {
        f64::relative_eq(&self.x, &other.x, epsilon, max_relative) && f64::relative_eq(&self.y, &other.y, epsilon, max_relative)
    }
}

impl CellSize {
    pub const fn new(x: f64, y: f64) -> Self {
        CellSize { x, y }
    }

    pub const fn square(size: f64) -> Self {
        CellSize::new(size, -size)
    }

    pub const fn is_valid(&self) -> bool {
        self.x != 0.0 && self.y != 0.0
    }

    pub const fn multiply(&mut self, factor: f64) {
        self.x *= factor;
        self.y *= factor;
    }

    pub const fn divide(&mut self, factor: f64) {
        self.x /= factor;
        self.y /= factor;
    }

    pub const fn x(&self) -> f64 {
        self.x
    }

    pub const fn y(&self) -> f64 {
        self.y
    }
}

impl Div<f64> for CellSize {
    type Output = CellSize;

    fn div(self, rhs: f64) -> Self::Output {
        CellSize {
            x: self.x / rhs,
            y: self.y / rhs,
        }
    }
}

/// Represents the metadata associated with a raster so it can be georeferenced.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct GeoReference {
    /// The proj projection string
    projection: String,
    /// The size of the image in pixels (width, height)
    size: RasterSize,
    /// The affine transformation.
    geo_transform: GeoTransform,
    /// The nodata value.
    nodata: Option<f64>,
    /// The scale and offset of the raster values. The value of a pixel can be calculated as `value * scale + offset`.
    scale: Option<RasterScale>,
}

impl GeoReference {
    pub fn new<S: Into<String>>(
        projection: S,
        size: RasterSize,
        geo_transform: GeoTransform,
        nodata: Option<f64>,
        scale: Option<RasterScale>,
    ) -> Self {
        GeoReference {
            projection: projection.into(),
            size,
            geo_transform,
            nodata,
            scale,
        }
    }

    pub fn from_file(path: &std::path::Path) -> Result<Self> {
        raster::io::read_raster_georeference(path, 1)
    }

    pub fn raster_size(&self) -> RasterSize {
        self.size
    }

    pub const fn without_spatial_reference(size: RasterSize, nodata: Option<f64>) -> Self {
        GeoReference {
            projection: String::new(),
            size,
            geo_transform: GeoTransform::new([0.0; 6]),
            nodata,
            scale: None,
        }
    }

    pub fn with_top_left_origin<S: Into<String>, T: NumCast>(
        projection: S,
        size: RasterSize,
        top_left_coordintate: Point,
        cell_size: CellSize,
        nodata: Option<T>,
    ) -> Self {
        let geo_transform = GeoTransform::from_top_left_and_cell_size(top_left_coordintate, cell_size);

        let nodata = match nodata {
            Some(nodata) => nodata.to_f64(),
            None => None,
        };

        GeoReference {
            projection: projection.into(),
            size,
            geo_transform,
            nodata,
            scale: None,
        }
    }

    pub fn with_bottom_left_origin<S: Into<String>, T: NumCast>(
        projection: S,
        size: RasterSize,
        lower_left_coordintate: Point,
        cell_size: CellSize,
        nodata: Option<T>,
    ) -> Self {
        Self::with_top_left_origin(
            projection,
            size,
            Point::new(
                lower_left_coordintate.x(),
                lower_left_coordintate.y() - (cell_size.y() * size.rows.count() as f64),
            ),
            cell_size,
            nodata,
        )
    }

    pub fn from_tile(tile: &Tile, tile_size: usize, dpi_ratio: u8) -> Self {
        let tile_size = tile_size * dpi_ratio as usize;
        let raster_size = RasterSize::with_rows_cols(Rows(tile_size as i32), Columns(tile_size as i32));
        let pixel_size = Tile::pixel_size_at_zoom_level(tile.z, tile_size as u32) / dpi_ratio as f64;

        GeoReference::with_bottom_left_origin(
            "EPSG:3857",
            raster_size,
            crs::lat_lon_to_web_mercator(tile.bounds().southwest()),
            CellSize::square(pixel_size),
            Some(f64::NAN),
        )
    }

    pub fn set_extent(&mut self, lower_left_coordintate: Point, size: RasterSize, cell_size: CellSize) {
        self.size = size;
        self.geo_transform = GeoTransform::from_top_left_and_cell_size(
            Point::new(
                lower_left_coordintate.x(),
                lower_left_coordintate.y() - (cell_size.y() * size.rows.count() as f64),
            ),
            cell_size,
        );
    }

    pub fn copy_with_nodata<T: ToPrimitive>(&self, nodata: Option<T>) -> Self {
        GeoReference {
            projection: self.projection.clone(),
            size: self.size,
            geo_transform: self.geo_transform,
            nodata: nodata.and_then(|x| x.to_f64()),
            scale: self.scale,
        }
    }

    /// The verical cell size of the image.
    pub fn cell_size(&self) -> CellSize {
        CellSize::new(self.cell_size_x(), self.cell_size_y())
    }

    /// The horizontal cell size of the image.
    pub fn cell_size_x(&self) -> f64 {
        self.geo_transform.cell_size_x()
    }

    pub fn set_cell_size_x(&mut self, size: f64) {
        self.geo_transform.set_cell_size_x(size);
    }

    pub fn set_cell_size(&mut self, size: CellSize) {
        self.set_cell_size_x(size.x);
        self.set_cell_size_y(size.y);
    }

    /// The verical cell size of the image.
    pub fn cell_size_y(&self) -> f64 {
        self.geo_transform.cell_size_y()
    }

    pub fn is_north_up(&self) -> bool {
        self.cell_size_y() < 0.0
    }

    pub fn set_cell_size_y(&mut self, size: f64) {
        self.geo_transform.set_cell_size_y(size);
    }

    pub fn set_square_cell_size_north_up(&mut self, size: f64) {
        self.set_cell_size_x(size);
        self.set_cell_size_y(-size);
    }

    pub fn cell_at_index(&self, index: usize) -> Cell {
        let col_count = self.columns().count() as usize;
        Cell::from_row_col((index / col_count) as i32, (index % col_count) as i32)
    }

    pub fn rows(&self) -> Rows {
        self.size.rows
    }

    pub fn set_rows(&mut self, rows: Rows) {
        self.size.rows = rows;
    }

    pub fn columns(&self) -> Columns {
        self.size.cols
    }

    pub fn set_columns(&mut self, cols: Columns) {
        self.size.cols = cols;
    }

    pub fn coordinate_for_cell(&self, cell: Cell) -> Point<f64> {
        self.coordinate_for_cell_fraction(cell.col as f64, cell.row as f64)
    }

    /// Translates a cell to a point in the raster.
    /// Cell (0, 0) is the top left corner of the raster.
    fn coordinate_for_cell_fraction(&self, col: f64, row: f64) -> Point {
        self.geo_transform.apply(col, row)
    }

    pub fn cell_lower_left(&self, cell: Cell) -> Point<f64> {
        self.coordinate_for_cell_fraction(cell.col as f64, cell.row as f64 + 1.0)
    }

    pub fn cell_center(&self, cell: Cell) -> Point<f64> {
        self.coordinate_for_cell_fraction(cell.col as f64 + 0.5, cell.row as f64 + 0.5)
    }

    pub fn cell_bounding_box(&self, cell: Cell) -> Rect<f64> {
        let col = cell.col as f64;
        let row = cell.row as f64;
        self.envelope(col, row, col + 1., row + 1.)
    }

    fn envelope(&self, left: f64, top: f64, right: f64, bottom: f64) -> Rect<f64> {
        let corners =
            [(left, top), (right, top), (left, bottom), (right, bottom)].map(|(col, row)| self.coordinate_for_cell_fraction(col, row));
        let xs = corners.map(|p| p.x());
        let ys = corners.map(|p| p.y());
        Rect::from_nw_se(
            Point::new(
                xs.into_iter().fold(f64::INFINITY, f64::min),
                ys.into_iter().fold(f64::NEG_INFINITY, f64::max),
            ),
            Point::new(
                xs.into_iter().fold(f64::NEG_INFINITY, f64::max),
                ys.into_iter().fold(f64::INFINITY, f64::min),
            ),
        )
    }

    pub fn center(&self) -> Point<f64> {
        self.coordinate_for_cell_fraction(self.columns().count() as f64 / 2.0, self.rows().count() as f64 / 2.0)
    }

    pub fn top_left(&self) -> Point<f64> {
        self.coordinate_for_cell_fraction(0.0, 0.0)
    }

    pub fn top_left_center(&self) -> Point<f64> {
        self.coordinate_for_cell_fraction(0.5, 0.5)
    }

    pub fn bottom_right(&self) -> Point<f64> {
        self.coordinate_for_cell_fraction(self.columns().count() as f64, self.rows().count() as f64)
    }

    pub fn top_right(&self) -> Point<f64> {
        self.coordinate_for_cell_fraction(self.columns().count() as f64, 0.0)
    }

    pub fn bottom_left(&self) -> Point<f64> {
        self.coordinate_for_cell_fraction(0.0, self.rows().count() as f64)
    }

    fn is_axis_aligned(&self) -> bool {
        let c = self.geo_transform.coefficients();
        c[2] == 0. && c[4] == 0.
    }

    fn require_axis_aligned(&self) -> Result<()> {
        if !self.is_axis_aligned() {
            return Err(Error::InvalidArgument("Operation requires an axis-aligned grid".into()));
        }
        Ok(())
    }

    fn convert_x_to_col_fraction(&self, x: f64) -> f64 {
        (x - self.top_left().x()) / self.cell_size_x()
    }

    fn convert_y_to_row_fraction(&self, y: f64) -> f64 {
        (y - self.top_left().y()) / self.cell_size_y()
    }

    /// Converts a single coordinate on an axis-aligned grid.
    ///
    /// # Errors
    /// Returns an error for rotated or skewed grids; use [`Self::point_to_cell`] instead.
    pub fn x_to_col(&self, x: f64) -> Result<i32> {
        self.require_axis_aligned()?;
        Ok(self.convert_x_to_col_fraction(x).floor() as i32)
    }

    /// Converts a single coordinate on an axis-aligned grid.
    ///
    /// # Errors
    /// Returns an error for rotated or skewed grids; use [`Self::point_to_nearest_cell`] instead.
    pub fn x_to_nearest_col(&self, x: f64) -> Result<i32> {
        self.require_axis_aligned()?;
        Ok(self.convert_x_to_col_fraction(x).round() as i32)
    }

    /// Converts a single coordinate on an axis-aligned grid.
    ///
    /// # Errors
    /// Returns an error for rotated or skewed grids; use [`Self::point_to_cell`] instead.
    pub fn y_to_row(&self, y: f64) -> Result<i32> {
        self.require_axis_aligned()?;
        Ok(self.convert_y_to_row_fraction(y).floor() as i32)
    }

    /// Converts a single coordinate on an axis-aligned grid.
    ///
    /// # Errors
    /// Returns an error for rotated or skewed grids; use [`Self::point_to_nearest_cell`] instead.
    pub fn y_to_nearest_row(&self, y: f64) -> Result<i32> {
        self.require_axis_aligned()?;
        Ok(self.convert_y_to_row_fraction(y).round() as i32)
    }

    fn pixel_coordinates(&self, p: Point) -> Option<Point> {
        let pixel = if self.is_axis_aligned() {
            // Subtract the origin before scaling to retain precision at pixel boundaries.
            Point::new(self.convert_x_to_col_fraction(p.x()), self.convert_y_to_row_fraction(p.y()))
        } else {
            self.geo_transform.invert().ok()?.apply(p.x(), p.y())
        };
        (pixel.x().is_finite() && pixel.y().is_finite()).then_some(pixel)
    }

    /// Returns the containing cell, or [`Cell::invalid`] if the point cannot be mapped.
    pub fn point_to_cell(&self, p: Point<f64>) -> Cell {
        let Some(pixel) = self.pixel_coordinates(p) else {
            return Cell::invalid();
        };
        Cell::from_row_col(pixel.y().floor() as i32, pixel.x().floor() as i32)
    }

    /// Rounds pixel coordinates to the nearest grid indices, or returns [`Cell::invalid`] if unmappable.
    pub fn point_to_nearest_cell(&self, p: Point<f64>) -> Cell {
        let Some(pixel) = self.pixel_coordinates(p) else {
            return Cell::invalid();
        };
        Cell::from_row_col(pixel.y().round() as i32, pixel.x().round() as i32)
    }

    pub fn is_point_on_map(&self, p: Point<f64>) -> bool {
        self.is_cell_on_map(self.point_to_cell(p))
    }

    pub fn is_cell_on_map(&self, cell: Cell) -> bool {
        self.is_on_map(cell.row, cell.col)
    }

    pub fn is_on_map(&self, r: i32, c: i32) -> bool {
        r < self.rows().count() && c < self.columns().count() && r >= 0 && c >= 0
    }

    pub fn bounding_box(&self) -> Rect<f64> {
        self.envelope(0., 0., self.columns().count() as f64, self.rows().count() as f64)
    }

    pub fn latlonbounds(&self) -> LatLonBounds {
        let bounds = self.bounding_box();
        LatLonBounds::hull(bounds.top_left().into(), bounds.bottom_right().into())
    }

    pub fn geo_transform(&self) -> GeoTransform {
        self.geo_transform
    }

    pub fn projection(&self) -> &str {
        &self.projection
    }

    pub fn set_projection(&mut self, projection: String) {
        self.projection = projection;
    }

    pub fn set_nodata(&mut self, nodata: Option<f64>) {
        self.nodata = nodata;
    }

    pub fn nodata(&self) -> Option<f64> {
        self.nodata
    }

    pub fn nodata_as<T: num::NumCast>(&self) -> Result<Option<T>> {
        match self.nodata {
            None => Ok(None),
            Some(nodata) => match num::NumCast::from(nodata) {
                Some(nodata) => Ok(Some(nodata)),
                None => Err(Error::InvalidArgument("Failed to convert nodata value".to_string())),
            },
        }
    }

    pub fn with_nodata(mut self, nodata: Option<f64>) -> Self {
        self.set_nodata(nodata);
        self
    }

    pub fn epsg(&self) -> Option<Epsg> {
        if self.projection.is_empty() {
            return None;
        }

        #[cfg(any(feature = "gdal", feature = "proj4rs"))]
        {
            let srs = crate::srs::SpatialReference::from_definition(&self.projection).ok()?;
            if srs.is_projected() { srs.epsg_cs() } else { srs.epsg_geog_cs() }
        }

        #[cfg(not(any(feature = "gdal", feature = "proj4rs")))]
        {
            None
        }
    }

    pub fn set_scale(&mut self, scale: Option<RasterScale>) {
        self.scale = scale;
    }

    pub fn scale(&self) -> Option<RasterScale> {
        self.scale
    }

    pub fn geographic_epsg(&self) -> Option<Epsg> {
        if !self.projection.is_empty() {
            return projection_to_geo_epsg(self.projection.as_str());
        }

        None
    }

    pub fn projected_epsg(&self) -> Option<Epsg> {
        if !self.projection.is_empty() {
            return projection_to_epsg(self.projection.as_str());
        }

        None
    }

    pub fn projection_frienly_name(&self) -> String {
        if let Some(epsg) = self.projected_epsg() {
            format!("{epsg}")
        } else {
            String::new()
        }
    }

    pub fn set_projection_from_epsg(&mut self, #[allow(unused)] epsg: Epsg) -> Result<()> {
        self.projection = projection_from_epsg(epsg)?;
        Ok(())
    }

    pub fn intersects(&self, other: &GeoReference) -> Result<bool> {
        self.require_axis_aligned()?;
        other.require_axis_aligned()?;

        if self.projection != other.projection {
            return Err(Error::InvalidArgument(
                "Cannot intersect metadata with different projections".to_string(),
            ));
        }

        if self.cell_size() != other.cell_size() && !self.is_aligned_with(other) {
            return Err(Error::InvalidArgument(format!(
                "Extents cellsize does not match {:?} <-> {:?}",
                self.cell_size(),
                other.cell_size()
            )));
        }

        if self.cell_size().x == 0.0 {
            panic!("Extents cellsize is zero");
        }

        Ok(self.bounding_box().intersects(&other.bounding_box()))
    }

    pub fn is_aligned_with(&self, other: &GeoReference) -> bool {
        if !self.is_axis_aligned() || !other.is_axis_aligned() {
            return false;
        }

        let cell_size_x1 = self.cell_size_x();
        let cell_size_x2 = other.cell_size_x();

        let cell_size_y1 = self.cell_size_y().abs();
        let cell_size_y2 = other.cell_size_y().abs();

        if cell_size_x1 != cell_size_x2 {
            let (larger, smaller) = if cell_size_x1 < cell_size_x2 {
                (cell_size_x2, cell_size_x1)
            } else {
                (cell_size_x1, cell_size_x2)
            };

            if larger % smaller != 0.0 {
                return false;
            }
        }

        if cell_size_y1 != cell_size_y2 {
            let (larger, smaller) = if cell_size_y1 < cell_size_y2 {
                (cell_size_y2, cell_size_y1)
            } else {
                (cell_size_y1, cell_size_y2)
            };

            if larger % smaller != 0.0 {
                return false;
            }
        }

        let top_left = self.top_left();
        let other_top_left = other.top_left();

        let x_aligned = is_aligned(top_left.x(), other_top_left.x(), self.cell_size_x());
        let y_aligned = is_aligned(top_left.y(), other_top_left.y(), self.cell_size_y());

        x_aligned && y_aligned
    }

    #[cfg(any(feature = "proj", feature = "proj4rs"))]
    pub fn warped(&self, opts: &crate::raster::algo::WarpOptions) -> Result<Self> {
        crate::raster::algo::warp_georeference(self, opts)
    }

    #[cfg(any(feature = "proj", feature = "proj4rs"))]
    pub fn warped_to_epsg(&self, epsg: Epsg) -> Result<Self> {
        use crate::raster::algo::WarpOptions;

        let opts = WarpOptions {
            target_srs: crate::raster::algo::TargetSrs::Epsg(epsg),
            ..Default::default()
        };
        self.warped(&opts)
    }

    #[cfg(feature = "gdal")]
    pub fn aligned_to_xyz_tiles_for_zoom_level(&self, zoom_level: i32, tile_size: u32) -> Result<GeoReference> {
        /// Create a new `GeoReference` that is aligned to the XYZ tile grid used for serving tiles.
        /// Such an aligned grid is used as a warping target for rasters from which tiles can be extracted
        /// and served as XYZ tiles.
        use crate::crs;

        if self.projection.is_empty() {
            return Err(Error::InvalidArgument(
                "Cannot align metadata without projection information".to_string(),
            ));
        }

        let wgs84_meta = self.warped_to_epsg(crs::epsg::WGS84_WEB_MERCATOR)?;

        let top_left = crs::web_mercator_to_lat_lon(wgs84_meta.top_left());
        let bottom_right = crs::web_mercator_to_lat_lon(wgs84_meta.bottom_right());

        let top_left_tile = crate::Tile::for_coordinate(top_left, zoom_level).web_mercator_bounds();
        let bottom_right_tile = crate::Tile::for_coordinate(bottom_right, zoom_level).web_mercator_bounds();

        let cell_size = (top_left_tile.bottom_right().x() - top_left_tile.top_left().x()) / tile_size as f64;
        let raster_size = RasterSize {
            rows: Rows(((top_left_tile.top_left().y() - bottom_right_tile.bottom_right().y()) / cell_size).ceil() as i32),
            cols: Columns(((bottom_right_tile.bottom_right().x() - top_left_tile.top_left().x()) / cell_size).ceil() as i32),
        };

        let mut result = GeoReference::default();
        result.set_extent(top_left_tile.bottom_left(), raster_size, CellSize::square(cell_size));
        result.set_projection_from_epsg(crs::epsg::WGS84_WEB_MERCATOR)?;
        result.set_nodata(self.nodata);
        Ok(result)
    }

    #[cfg(feature = "gdal")]
    /// Create a new `GeoReference` that is aligned to the XYZ tile grid used for serving tiles.
    /// Such an aligned grid is used as a warping target for rasters from which tiles can be extracted
    /// and served as XYZ tiles.
    pub fn aligned_to_xyz_tiles_auto_detect_zoom_level(
        &self,
        strategy: crate::tile::ZoomLevelStrategy,
        tile_size: u32,
    ) -> Result<GeoReference> {
        self.require_axis_aligned()?;

        let zoom = Tile::zoom_level_for_pixel_size(self.cell_size_x(), strategy, tile_size);
        self.aligned_to_xyz_tiles_for_zoom_level(zoom, tile_size)
    }

    pub fn intersection(&self, other: &GeoReference) -> Result<GeoReference> {
        self.require_axis_aligned()?;
        other.require_axis_aligned()?;

        if self.projection() != other.projection() {
            return Err(Error::InvalidArgument(
                "Cannot intersect georeferences with different projections".to_string(),
            ));
        }

        if self.cell_size() != other.cell_size() {
            return Err(Error::InvalidArgument(
                "Cannot intersect georeferences with different cell sizes".to_string(),
            ));
        }

        if !self.is_aligned_with(other) {
            return Err(Error::InvalidArgument(
                "Cannot intersect georeferences that are not aligned".to_string(),
            ));
        }

        let intersection = self.bounding_box().intersection(&other.bounding_box());
        if !intersection.is_empty() {
            let raster_size = RasterSize {
                rows: Rows((intersection.height() / self.cell_size_y().abs()).round() as i32),
                cols: Columns((intersection.width() / self.cell_size_x().abs()).round() as i32),
            };

            Ok(GeoReference::with_bottom_left_origin(
                self.projection(),
                raster_size,
                intersection.bottom_left(),
                self.cell_size(),
                self.nodata,
            ))
        } else {
            Ok(GeoReference::default())
        }
    }
}

impl ArrayMetadata for GeoReference {
    fn size(&self) -> RasterSize {
        self.size
    }

    fn nodata(&self) -> Option<f64> {
        self.nodata
    }

    fn sized(size: RasterSize, dtype: ArrayDataType) -> Self {
        self::GeoReference::without_spatial_reference(size, Some(dtype.default_nodata_value()))
    }

    fn sized_for_type<T: ArrayNum>(size: RasterSize) -> Self {
        Self::sized(size, T::TYPE)
    }

    fn sized_with_nodata(raster_size: RasterSize, nodata: Option<f64>) -> Self {
        self::GeoReference::without_spatial_reference(raster_size, nodata)
    }

    fn with_geo_reference(georef: GeoReference) -> Self {
        georef
    }

    fn with_scale(self, scale: RasterScale) -> Self {
        GeoReference {
            scale: Some(scale),
            ..self
        }
    }

    fn geo_reference(&self) -> GeoReference {
        self.clone()
    }
}

impl std::fmt::Display for GeoReference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Rows: {} Cols: {} Xll: {:.3} Yll: {:.3} Cellsize: {},{}",
            self.size.rows,
            self.size.cols,
            self.bottom_left().x(),
            self.bottom_left().y(),
            self.cell_size_x(),
            self.cell_size_y()
        )?;

        if let Some(nodata) = self.nodata {
            write!(f, " NoData: {nodata}")?;
        }

        if !self.projection.is_empty() {
            write!(f, " Projection: {}", self.projection)?;
        }

        Ok(())
    }
}

fn is_aligned(val1: f64, val2: f64, cellsize: f64) -> bool {
    let cellsizeabs = cellsize.abs();
    let diff = (val1 - val2).abs();
    let modulo = diff % cellsizeabs;

    if modulo < 1e-6 { true } else { (modulo - cellsizeabs).abs() < 1e-6 }
}

#[cfg(test)]
mod tests {

    use crate::CellSize;

    use super::*;

    fn grid(coefficients: [f64; 6]) -> GeoReference {
        GeoReference::new("", RasterSize::with_rows_cols(Rows(2), Columns(3)), coefficients.into(), None, None)
    }

    #[test]
    fn affine_point_lookups_use_both_coordinates() {
        for meta in [
            grid([10., 0., -2., 20., 2., 0.]),
            grid([10., 2., -1., 20., 1., -2.]),
            grid([10., 2., 0., 20., 0., -3.]),
        ] {
            for row in 0..2 {
                for col in 0..3 {
                    let cell = Cell::from_row_col(row, col);
                    assert_eq!(meta.point_to_cell(meta.cell_center(cell)), cell);
                }
            }
            let p = meta.geo_transform().apply(1.75, 0.25);
            assert_eq!(meta.point_to_nearest_cell(p), Cell::from_row_col(0, 2));
            assert!(!meta.is_point_on_map(meta.geo_transform().apply(-0.25, 1.)));
        }
    }

    #[test]
    fn affine_bounds_include_off_diagonal_corners() {
        let meta = grid([10., 2., -1., 20., 1., -2.]);
        assert_eq!(meta.bounding_box(), Rect::from_nw_se(Point::new(8., 23.), Point::new(16., 16.)));
        let bounds = meta.latlonbounds();
        assert_eq!((bounds.west(), bounds.north(), bounds.east(), bounds.south()), (8., 23., 16., 16.));
        assert_eq!(
            meta.cell_bounding_box(Cell::from_row_col(1, 1)),
            Rect::from_nw_se(Point::new(10., 20.), Point::new(13., 17.))
        );
    }

    #[test]
    fn skew_is_rejected_by_axis_aligned_operations() {
        let meta = grid([10., 2., 1., 20., 0., -2.]);
        assert!(meta.x_to_col(10.).is_err());
        assert!(meta.y_to_row(20.).is_err());
        assert!(meta.x_to_nearest_col(10.).is_err());
        assert!(meta.y_to_nearest_row(20.).is_err());
        assert!(!meta.is_aligned_with(&meta));
        assert!(meta.intersection(&meta).is_err());
        assert!(meta.intersects(&meta).is_err());
    }

    #[test]
    fn singular_grid_has_no_mappable_points() {
        let meta = grid([0., 1., 2., 0., 2., 4.]);
        assert_eq!(meta.point_to_cell(meta.top_left()), Cell::invalid());
        assert_eq!(meta.point_to_nearest_cell(meta.top_left()), Cell::invalid());
        assert!(!meta.is_point_on_map(meta.top_left()));
    }

    #[test]
    fn bounding_box_zero_origin() {
        let meta = GeoReference::with_bottom_left_origin(
            String::new(),
            RasterSize::with_rows_cols(Rows(10), Columns(5)),
            Point::new(0.0, 0.0),
            CellSize::square(5.0),
            Option::<f64>::None,
        );

        let bbox = meta.bounding_box();
        assert_eq!(bbox.top_left(), Point::new(0.0, 50.0));
        assert_eq!(bbox.bottom_right(), Point::new(25.0, 0.0));
    }

    #[test]
    fn bounding_box_negative_y_origin() {
        let meta = GeoReference::with_bottom_left_origin(
            String::new(),
            RasterSize::with_rows_cols(Rows(2), Columns(2)),
            Point::new(9.0, -10.0),
            CellSize::square(4.0),
            Option::<f64>::None,
        );

        let bbox = meta.bounding_box();
        assert_eq!(bbox.top_left(), Point::new(9.0, -2.0));
        assert_eq!(bbox.bottom_right(), Point::new(17.0, -10.0));
    }

    #[test]
    fn bounding_box_epsg_4326() {
        const TRANS: [f64; 6] = [-30.0, 0.100, 0.0, 30.0, 0.0, -0.05];

        let meta = GeoReference::new(
            "EPSG:4326".to_string(),
            RasterSize::with_rows_cols(Rows(840), Columns(900)),
            TRANS.into(),
            None,
            None,
        );
        let bbox = meta.bounding_box();

        assert_eq!(meta.top_left(), Point::new(-30.0, 30.0));
        assert_eq!(meta.bottom_right(), Point::new(60.0, -12.0));

        assert_eq!(bbox.top_left(), meta.top_left());
        assert_eq!(bbox.bottom_right(), meta.bottom_right());
    }

    #[test]
    fn point_calculations_zero_origin() {
        let meta = GeoReference::with_bottom_left_origin(
            String::new(),
            RasterSize::with_rows_cols(Rows(2), Columns(2)),
            Point::new(0.0, 0.0),
            CellSize::square(1.0),
            Option::<f64>::None,
        );

        assert_eq!(meta.cell_center(Cell::from_row_col(0, 0)), Point::new(0.5, 1.5));
        assert_eq!(meta.cell_center(Cell::from_row_col(1, 1)), Point::new(1.5, 0.5));

        assert_eq!(meta.cell_lower_left(Cell::from_row_col(0, 0)), Point::new(0.0, 1.0));
        assert_eq!(meta.cell_lower_left(Cell::from_row_col(2, 2)), Point::new(2.0, -1.0));

        assert_eq!(meta.top_left(), Point::new(0.0, 2.0));
        assert_eq!(meta.center(), Point::new(1.0, 1.0));
        assert_eq!(meta.bottom_right(), Point::new(2.0, 0.0));

        assert_eq!(meta.convert_x_to_col_fraction(-1.0), -1.0);
        assert_eq!(meta.convert_x_to_col_fraction(0.0), 0.0);
        assert_eq!(meta.convert_x_to_col_fraction(2.0), 2.0);
        assert_eq!(meta.convert_x_to_col_fraction(3.0), 3.0);

        assert_eq!(meta.convert_y_to_row_fraction(-1.0), 3.0);
        assert_eq!(meta.convert_y_to_row_fraction(0.0), 2.0);
        assert_eq!(meta.convert_y_to_row_fraction(2.0), 0.0);
        assert_eq!(meta.convert_y_to_row_fraction(3.0), -1.0);
    }

    #[test]
    fn point_calculations_non_negative_origin() {
        let meta = GeoReference::with_bottom_left_origin(
            String::new(),
            RasterSize::with_rows_cols(Rows(2), Columns(2)),
            Point::new(-1.0, -1.0),
            CellSize::square(1.0),
            Option::<f64>::None,
        );

        assert_eq!(meta.cell_center(Cell::from_row_col(0, 0)), Point::new(-0.5, 0.5));
        assert_eq!(meta.cell_center(Cell::from_row_col(1, 1)), Point::new(0.5, -0.5));

        assert_eq!(meta.cell_lower_left(Cell::from_row_col(0, 0)), Point::new(-1.0, 0.0));
        assert_eq!(meta.cell_lower_left(Cell::from_row_col(2, 2)), Point::new(1.0, -2.0));

        assert_eq!(meta.top_left(), Point::new(-1.0, 1.0));
        assert_eq!(meta.center(), Point::new(0.0, 0.0));
        assert_eq!(meta.bottom_right(), Point::new(1.0, -1.0));

        assert_eq!(meta.convert_x_to_col_fraction(0.0), 1.0);
        assert_eq!(meta.convert_y_to_row_fraction(0.0), 1.0);
        assert_eq!(meta.convert_x_to_col_fraction(2.0), 3.0);
        assert_eq!(meta.convert_y_to_row_fraction(2.0), -1.0);
    }

    #[test]
    fn point_calculations_non_positive_origin() {
        let meta = GeoReference::with_bottom_left_origin(
            String::new(),
            RasterSize::with_rows_cols(Rows(2), Columns(2)),
            Point::new(1.0, 1.0),
            CellSize::square(1.0),
            Option::<f64>::None,
        );

        assert_eq!(meta.cell_center(Cell::from_row_col(0, 0)), Point::new(1.5, 2.5));
        assert_eq!(meta.cell_center(Cell::from_row_col(1, 1)), Point::new(2.5, 1.5));

        assert_eq!(meta.top_left(), Point::new(1.0, 3.0));
        assert_eq!(meta.center(), Point::new(2.0, 2.0));
        assert_eq!(meta.bottom_right(), Point::new(3.0, 1.0));
    }

    #[test]
    fn test_metadata_intersects() {
        let meta_with_origin = |orig| {
            GeoReference::with_bottom_left_origin(
                String::new(),
                RasterSize::with_rows_cols(Rows(3), Columns(3)),
                orig,
                CellSize::square(5.0),
                Option::<f64>::None,
            )
        };

        let meta = meta_with_origin(Point::new(0.0, 0.0));

        assert!(meta.intersects(&meta_with_origin(Point::new(10.0, 10.0))).unwrap());
        assert!(meta.intersects(&meta_with_origin(Point::new(-10.0, -10.0))).unwrap());
        assert!(meta.intersects(&meta_with_origin(Point::new(-10.0, 10.0))).unwrap());
        assert!(meta.intersects(&meta_with_origin(Point::new(10.0, -10.0))).unwrap());

        assert!(!meta.intersects(&meta_with_origin(Point::new(15.0, 15.0))).unwrap());
        assert!(!meta.intersects(&meta_with_origin(Point::new(0.0, 15.0))).unwrap());
        assert!(!meta.intersects(&meta_with_origin(Point::new(15.0, 0.0))).unwrap());
        assert!(!meta.intersects(&meta_with_origin(Point::new(0.0, -15.0))).unwrap());
    }

    #[test]
    fn metadata_intersects_only_y_overlap() {
        let meta1 = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(133), Columns(121)),
            Point::new(461_144.591_644_468_2, 6_609_204.087_706_049),
            CellSize::square(76.437_028_285_176_21),
            Option::<f64>::None,
        );

        let meta2 = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(195), Columns(122)),
            Point::new(475_361.878_905_511, 6_607_216.724_970_634),
            CellSize::square(76.437_028_285_176_21),
            Option::<f64>::None,
        );

        assert!(!meta1.intersects(&meta2).unwrap());
    }

    #[test]
    fn metadata_intersects_only_x_overlap() {
        let meta1 = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(133), Columns(121)),
            Point::new(461_144.591_644_468_2, 6_609_204.087_706_049),
            CellSize::square(76.437_028_285_176_21),
            Option::<f64>::None,
        );

        let meta2 = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(195), Columns(122)),
            Point::new(461_144.591_644_468_2, 6_807_216.724_970_634),
            CellSize::square(76.437_028_285_176_21),
            Option::<f64>::None,
        );

        assert!(!meta1.intersects(&meta2).unwrap());
    }

    #[test]
    fn metadata_intersects_different_but_aligned_cellsize() {
        let meta1 = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(3), Columns(3)),
            Point::new(0.0, 0.0),
            CellSize::square(10.0),
            Option::<f64>::None,
        );

        assert!(
            meta1
                .intersects(&GeoReference::with_bottom_left_origin(
                    "",
                    RasterSize::with_rows_cols(Rows(4), Columns(4)),
                    Point::new(10.0, 10.0),
                    CellSize::square(5.0),
                    Option::<f64>::None,
                ))
                .unwrap()
        );

        assert!(
            !&meta1
                .intersects(&GeoReference::with_bottom_left_origin(
                    "",
                    RasterSize::with_rows_cols(Rows(4), Columns(4)),
                    Point::new(30.0, 30.0),
                    CellSize::square(5.0),
                    Option::<f64>::None
                ))
                .unwrap()
        );

        assert!(
            meta1
                .intersects(&GeoReference::with_bottom_left_origin(
                    String::new(),
                    RasterSize::with_rows_cols(Rows(4), Columns(4)),
                    Point::new(11.0, 10.0),
                    CellSize::square(5.0),
                    Option::<f64>::None
                ))
                .is_err_and(|e| {
                    assert_eq!(
                        e.to_string(),
                        "Invalid argument: Extents cellsize does not match CellSize { x: 10.0, y: -10.0 } <-> CellSize { x: 5.0, y: -5.0 }"
                    );
                    true
                })
        );

        assert!(
            meta1
                .intersects(&GeoReference::with_bottom_left_origin(
                    String::new(),
                    RasterSize::with_rows_cols(Rows(4), Columns(4)),
                    Point::new(10.0, 11.0),
                    CellSize::square(5.0),
                    Option::<f64>::None
                ))
                .is_err_and(|e| {
                    assert_eq!(
                        e.to_string(),
                        "Invalid argument: Extents cellsize does not match CellSize { x: 10.0, y: -10.0 } <-> CellSize { x: 5.0, y: -5.0 }"
                    );
                    true
                })
        );

        assert!(
            GeoReference::with_bottom_left_origin(
                "",
                RasterSize::with_rows_cols(Rows(4), Columns(4)),
                Point::new(11.0, 10.0),
                CellSize::square(5.0),
                Option::<f64>::None
            )
            .intersects(&meta1)
            .is_err_and(|e| e.to_string()
                == "Invalid argument: Extents cellsize does not match CellSize { x: 5.0, y: -5.0 } <-> CellSize { x: 10.0, y: -10.0 }")
        );

        assert!(
            GeoReference::with_bottom_left_origin(
                "",
                RasterSize::with_rows_cols(Rows(4), Columns(4)),
                Point::new(10.0, 11.0),
                CellSize::square(5.0),
                Option::<f64>::None
            )
            .intersects(&meta1)
            .is_err_and(|e| e.to_string()
                == "Invalid argument: Extents cellsize does not match CellSize { x: 5.0, y: -5.0 } <-> CellSize { x: 10.0, y: -10.0 }")
        );
    }

    #[test]
    fn metadata_set_bottom_left_coordinate() {
        let coord = Point::new(160000.0, 195000.0);

        let mut meta = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(920), Columns(2370)),
            Point::new(22000.0, 153000.0),
            CellSize::square(100.0),
            Option::<f64>::None,
        );

        meta.set_extent(coord, RasterSize::with_rows_cols(Rows(1), Columns(1)), CellSize::square(100.0));

        assert_eq!(meta.bottom_left(), coord);
    }

    #[test]
    #[cfg(any(feature = "gdal", feature = "proj4rs"))]
    fn warp_metadata() {
        use approx::assert_relative_eq;

        let meta = GeoReference::with_bottom_left_origin(
            "EPSG:31370",
            RasterSize::with_rows_cols(Rows(120), Columns(144)),
            Point::new(-219000.0, -100000.0),
            CellSize::square(5000.0),
            Option::<f64>::None,
        );

        let warped = meta.warped_to_epsg(crs::epsg::WGS84).unwrap();
        assert_eq!(warped.projected_epsg(), Some(crs::epsg::WGS84_WEB_MERCATOR));
        assert_eq!(warped.geographic_epsg(), Some(crs::epsg::WGS84));
        assert_eq!(warped.raster_size(), RasterSize::with_rows_cols(Rows(89), Columns(176)),);
        assert_relative_eq!(warped.cell_size(), CellSize::square(0.062023851850733745), epsilon = 1e-10);
    }

    #[test]
    fn cellsize_div_operation() {
        let cell_size = CellSize::new(10.0, 20.0);
        let result = cell_size / 2.0;

        assert_eq!(result.x(), 5.0);
        assert_eq!(result.y(), 10.0);

        // Test with negative values
        let cell_size_neg = CellSize::new(-8.0, 4.0);
        let result_neg = cell_size_neg / 4.0;

        assert_eq!(result_neg.x(), -2.0);
        assert_eq!(result_neg.y(), 1.0);
    }
}

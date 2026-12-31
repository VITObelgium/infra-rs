use approx::relative_eq;

use crate::{Error, GeoReference, Result};

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct CutOut {
    pub src_col_offset: i32,
    pub src_row_offset: i32,
    pub dst_col_offset: i32,
    pub dst_row_offset: i32,
    pub rows: i32,
    pub cols: i32,
}

pub fn intersect_georeference(src_meta: &GeoReference, dst_meta: &GeoReference) -> Result<CutOut> {
    // src_meta: the metadata of the raster that we are going to read as it ison disk
    // dst_meta: the metadata of the raster that will be returned to the user

    let src_cellsize = src_meta.cell_size();
    let dst_cellsize = dst_meta.cell_size();

    if !relative_eq!(src_cellsize, dst_cellsize, epsilon = 1e-10) {
        return Err(Error::InvalidArgument("Cell sizes do not match".to_string()));
    }

    if !src_cellsize.is_valid() {
        return Err(Error::InvalidArgument("Extent cellsize is zero".to_string()));
    }

    for grid in [src_meta, dst_meta] {
        let coefficients = grid.geo_transform().coefficients();
        if !coefficients.iter().all(|v| v.is_finite()) || coefficients[2] != 0.0 || coefficients[4] != 0.0 {
            return Err(Error::InvalidArgument("Window reads require finite, axis-aligned grids".into()));
        }
    }

    // Round the grid translation once. Rounding the intersection size separately
    // can make offset + size exceed the destination by one pixel.
    let delta = dst_meta.top_left() - src_meta.top_left();
    let (src_col_offset, dst_col_offset, cols) =
        intersect_axis(src_meta.columns().count(), dst_meta.columns().count(), delta.x() / src_cellsize.x())?;
    let (src_row_offset, dst_row_offset, rows) =
        intersect_axis(src_meta.rows().count(), dst_meta.rows().count(), delta.y() / src_cellsize.y())?;
    if rows == 0 || cols == 0 {
        return Ok(CutOut::default());
    }
    Ok(CutOut {
        src_col_offset,
        dst_col_offset,
        src_row_offset,
        dst_row_offset,
        rows,
        cols,
    })
}

fn intersect_axis(src: i32, dst: i32, shift: f64) -> Result<(i32, i32, i32)> {
    if src < 0 || dst < 0 || !shift.is_finite() {
        return Err(Error::InvalidArgument("Invalid raster window dimensions or origin".into()));
    }
    if (shift - shift.round()).abs() > 1e-6 {
        return Err(Error::InvalidArgument(
            "Raster origins differ by a fractional pixel; resampling required".into(),
        ));
    }
    let src_offset = shift.round().clamp(0.0, f64::from(src)) as i32;
    let dst_offset = (-shift).round().clamp(0.0, f64::from(dst)) as i32;
    Ok((src_offset, dst_offset, (src - src_offset).min(dst - dst_offset)))
}

#[cfg(test)]
mod tests {
    use approx::assert_relative_eq;

    use crate::{Cell, CellSize, Columns, GeoTransform, Point, RasterSize, Rows};

    use super::*;

    #[test]
    fn windows_reject_half_cells_and_allow_roundoff_and_touching_edges() {
        let grid =
            |x, y| GeoReference::with_top_left_origin("", RasterSize::square(2), Point::new(x, y), CellSize::square(1.), None::<f64>);
        let src = grid(0., 0.);
        for dst in [grid(-0.5, 0.), grid(0., 0.5), grid(0.5, 0.), grid(0., -0.5)] {
            assert!(intersect_georeference(&src, &dst).is_err());
        }
        assert_eq!(intersect_georeference(&src, &grid(2., 0.)).unwrap(), CutOut::default());
        let cut = intersect_georeference(&src, &grid(-1. + 1e-10, 0.)).unwrap();
        assert_eq!((cut.dst_col_offset, cut.cols, cut.rows), (1, 1, 2));
    }

    #[test]
    fn test_intersect_metadata() {
        let meta1 = GeoReference::with_bottom_left_origin(
            String::default(),
            RasterSize::with_rows_cols(Rows(3), Columns(5)),
            Point::new(1.0, -10.0),
            CellSize::square(4.0),
            Some(-10.0),
        );
        let meta2 = GeoReference::with_bottom_left_origin(
            String::default(),
            RasterSize::with_rows_cols(Rows(3), Columns(4)),
            Point::new(-3.0, -6.0),
            CellSize::square(4.0),
            Some(-6.0),
        );

        assert_eq!(meta2.cell_center(Cell::from_row_col(0, 0)), Point::new(-1.0, 4.0));
        assert_eq!(meta1.point_to_cell(Point::new(0.0, 4.0)), Cell::from_row_col(-1, -1));

        let cutout = intersect_georeference(&meta1, &meta2).unwrap();

        assert_eq!(cutout.rows, 2);
        assert_eq!(cutout.cols, 3);
        assert_eq!(cutout.src_col_offset, 0);
        assert_eq!(cutout.src_row_offset, 0);
        assert_eq!(cutout.dst_col_offset, 1);
        assert_eq!(cutout.dst_row_offset, 1);
    }

    #[test]
    fn intersect_meta_epsg_4326() {
        const TRANS: GeoTransform = GeoTransform::new([
            -30.000_000_763_788_11,
            0.100_000_001_697_306_9,
            0.0,
            29.999999619212282,
            0.0,
            -0.049_999_998_635_984_29,
        ]);

        let meta = GeoReference::new(
            "EPSG:4326".to_string(),
            RasterSize::with_rows_cols(Rows(840), Columns(900)),
            TRANS,
            None,
            None,
        );
        assert_relative_eq!(
            meta.cell_center(Cell::from_row_col(0, 0)).x_y(),
            (
                TRANS.top_left().x() + (TRANS.cell_size_x() / 2.0),
                TRANS.top_left().y() + (TRANS.cell_size_y() / 2.0)
            ),
            epsilon = (1e-6, 1e-6)
        );

        // Cell to point and back
        let cell = Cell::from_row_col(0, 0);
        assert_eq!(meta.point_to_cell(meta.cell_center(cell)), cell);
        assert_eq!(meta.point_to_cell(meta.top_left()), Cell::from_row_col(0, 0));

        let cutout = intersect_georeference(&meta, &meta).unwrap();
        assert_eq!(cutout.cols, 900);
        assert_eq!(cutout.rows, 840);

        assert_eq!(cutout.src_col_offset, 0);
        assert_eq!(cutout.dst_col_offset, 0);

        assert_eq!(cutout.src_row_offset, 0);
        assert_eq!(cutout.dst_row_offset, 0);
    }

    #[test]
    fn intersect_meta_epsg_3857() {
        let meta1 = GeoReference::new(
            "EPSG:3857".to_string(),
            RasterSize::with_rows_cols(Rows(256), Columns(256)),
            [547900.6187481433, 611.49622628141, 0.0, 6731350.45890576, 0.0, -611.49622628141].into(),
            None,
            None,
        );

        let meta2 = GeoReference::new(
            "EPSG:3857".to_string(),
            RasterSize::with_rows_cols(Rows(256), Columns(256)),
            [626172.1357121639, 611.49622628141, 0.0, 6731350.45890576, 0.0, -611.49622628141].into(),
            None,
            None,
        );

        assert!(meta1.intersects(&meta2).unwrap());

        let cutout = intersect_georeference(&meta1, &meta2).unwrap();
        assert_eq!(cutout.cols, 128);
        assert_eq!(cutout.rows, 256);

        assert_eq!(cutout.src_col_offset, 128);
        assert_eq!(cutout.dst_col_offset, 0);

        assert_eq!(cutout.src_row_offset, 0);
        assert_eq!(cutout.dst_row_offset, 0);
    }
}

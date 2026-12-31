use crate::geotiff::utils;
use crate::raster::intersection::{CutOut, intersect_georeference};
use crate::{
    ArrayInterop, ArrayMetadata, ArrayNum, DenseArray, GeoReference, RasterSize, Rows,
    geotiff::{BandIndex, FIRST_BAND, GeoTiffMetadata, io},
};

use inf::{allocate, cast};
use num::NumCast;

use crate::{Error, Result, raster};
use std::{fs::File, mem::MaybeUninit, ops::Range, path::Path};

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub struct TiffChunkLocation {
    pub offset: u64,
    pub size: u64,
}

impl TiffChunkLocation {
    pub fn is_sparse(&self) -> bool {
        self.offset == 0 && self.size == 0
    }

    pub fn range_to_fetch(&self) -> Range<u64> {
        if self.size == 0 {
            return Range { start: 0, end: 0 };
        }

        Range {
            start: self.offset,
            end: self.offset + self.size,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TiffOverview {
    pub raster_size: RasterSize,
    pub chunk_locations: Vec<TiffChunkLocation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkDataLayout {
    Tiled(u32),   // Tile size in pixels
    Striped(u32), // Rows per strip
}

#[derive(Debug)]
pub struct GeoTiffReader {
    meta: GeoTiffMetadata,
    tiff_file: File,
}

impl TiffOverview {
    pub(super) fn geo_reference(&self, full: &GeoReference) -> Result<GeoReference> {
        let size = self.raster_size;
        if size.cols.count() <= 0 || size.rows.count() <= 0 {
            return Err(Error::InvalidArgument("Invalid GeoTIFF overview dimensions".into()));
        }
        // Preserve the outer corners, including for rounded dimensions and rotated grids.
        let x = full.columns().count() as f64 / size.cols.count() as f64;
        let y = full.rows().count() as f64 / size.rows.count() as f64;
        let [x0, a, b, y0, c, d] = full.geo_transform().coefficients();
        Ok(GeoReference::new(
            full.projection(),
            size,
            [x0, a * x, b * y, y0, c * x, d * y].into(),
            full.nodata(),
            full.scale(),
        ))
    }

    fn band_chunks(&self, meta: &GeoTiffMetadata, band: BandIndex) -> Result<&[TiffChunkLocation]> {
        if meta.interleave == crate::geotiff::metadata::Interleave::Pixel {
            return Err(Error::InvalidArgument("Pixel-interleaved GeoTIFF reads are unsupported".into()));
        }
        if band.get() > meta.band_count as usize {
            return Err(Error::InvalidArgument(format!(
                "Band {} exceeds band count {}",
                band.get(),
                meta.band_count
            )));
        }
        let cols = self.raster_size.cols.count();
        let rows = self.raster_size.rows.count();
        let (width, height) = match meta.data_layout {
            ChunkDataLayout::Tiled(n) => (n, n),
            ChunkDataLayout::Striped(n) => (cols as u32, n),
        };
        if cols <= 0 || rows <= 0 || width == 0 || height == 0 {
            return Err(Error::InvalidArgument("Invalid GeoTIFF raster or chunk dimensions".into()));
        }
        let across = (cols as usize).div_ceil(width as usize);
        let down = (rows as usize).div_ceil(height as usize);
        let per_band = across
            .checked_mul(down)
            .ok_or_else(|| Error::InvalidArgument("Chunk count overflow".into()))?;
        if per_band.checked_mul(meta.band_count as usize) != Some(self.chunk_locations.len()) {
            return Err(Error::InvalidArgument(format!(
                "Expected {per_band} chunks per band for {} bands, got {}",
                meta.band_count,
                self.chunk_locations.len()
            )));
        }
        // Both BAND and TILE store the offset table in band order, regardless of physical layout.
        let start = (band.get() - 1) * per_band;
        Ok(&self.chunk_locations[start..start + per_band])
    }
}

impl GeoTiffReader {
    pub fn from_file(path: &Path) -> Result<Self> {
        Ok(GeoTiffReader {
            meta: GeoTiffMetadata::from_file(path)?,
            tiff_file: File::open(path)?,
        })
    }

    pub fn metadata(&self) -> &GeoTiffMetadata {
        &self.meta
    }

    pub fn overview_info(&self, index: usize) -> Option<&TiffOverview> {
        self.meta.overviews.get(index)
    }

    fn geo_ref(&self) -> &GeoReference {
        &self.meta.geo_reference
    }

    fn read_tiled_raster_band_as<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        overview: &TiffOverview,
        band_index: BandIndex,
        tile_size: u32,
    ) -> Result<DenseArray<T, M>> {
        let nodata = cast::option::<T>(self.geo_ref().nodata()).unwrap_or(T::NODATA);
        let cells = io::overview_cells::<T>(overview, band_index, tile_size, Some(self.tiff_file.metadata()?.len()))?;
        let mut data = allocate::aligned_vec_filled_with(nodata, cells);
        let georef = Self::read_tiled_raster_band_into_buffer(&self.meta, overview, band_index, tile_size, &mut self.tiff_file, &mut data)?;
        DenseArray::new_init_nodata(M::with_geo_reference(georef), data)
    }

    fn read_tiled_raster_band_into_buffer<T: ArrayNum, M: ArrayMetadata>(
        meta: &GeoTiffMetadata,
        overview: &TiffOverview,
        band_index: BandIndex,
        tile_size: u32,
        tiff_file: &mut File,
        buffer: &mut [T],
    ) -> Result<M> {
        io::merge_overview_into_buffer(meta, overview, band_index, tile_size, buffer, |chunk| {
            io::read_payload(&chunk, tiff_file)
        })
    }

    fn read_striped_raster_band_as<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        band_index: BandIndex,
        overview: &TiffOverview,
        rows_per_strip: u32,
    ) -> Result<DenseArray<T, M>> {
        let chunks = overview.band_chunks(&self.meta, band_index)?;
        let cells = io::raster_cells::<T>(overview.raster_size, 0)?;
        let length = self.tiff_file.metadata()?.len();
        for chunk in chunks {
            io::check_end(io::chunk_end(chunk)?, length)?;
        }
        let mut data = allocate::AlignedVecUnderConstruction::new(cells);
        let georef =
            self.read_striped_raster_band_into_buffer::<T, M>(band_index, overview, rows_per_strip, unsafe { data.as_slice_mut() })?;
        DenseArray::new_init_nodata(georef, unsafe { data.assume_init() })
    }

    fn read_striped_raster_band_into_buffer<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        band_index: BandIndex,
        overview: &TiffOverview,
        rows_per_strip: u32,
        buffer: &mut [T],
    ) -> Result<M> {
        let chunks = overview.band_chunks(&self.meta, band_index)?;
        let geo_ref = overview.geo_reference(&self.meta.geo_reference)?;
        if buffer.len() != io::raster_cells::<T>(overview.raster_size, 0)? {
            return Err(Error::InvalidArgument("TIFF strip buffer size mismatch".into()));
        }
        let rows = (rows_per_strip as usize).min(geo_ref.rows().count() as usize);
        let strip_size = io::decoded_cells(rows, geo_ref.columns().count() as usize, size_of::<T>(), 1, 0)?;
        for (stripe_offset, stripe_buf) in chunks.iter().zip(buffer.chunks_mut(strip_size)) {
            Self::read_chunk_data_into_buffer_as(
                &self.meta,
                geo_ref.columns().count() as u32,
                stripe_offset,
                &mut self.tiff_file,
                stripe_buf,
            )?;
        }

        Ok(M::with_geo_reference(geo_ref))
    }

    pub fn read_raster_as<T: ArrayNum, M: ArrayMetadata>(&mut self) -> Result<DenseArray<T, M>> {
        self.read_overview_band_as(0, FIRST_BAND)
    }

    pub fn read_raster_band_as<T: ArrayNum, M: ArrayMetadata>(&mut self, band_index: BandIndex) -> Result<DenseArray<T, M>> {
        self.read_overview_band_as(0, band_index)
    }

    pub fn read_raster_into_buffer<T: ArrayNum, M: ArrayMetadata>(&mut self, dst_data: &mut [std::mem::MaybeUninit<T>]) -> Result<M> {
        self.read_overview_band_into_buffer::<T, M>(0, FIRST_BAND, dst_data)
    }

    /// Reads a band from an overview raster at the specified index
    /// overview 0 is the full resolution raster, and each subsequent overview is a downsampled version.
    /// `band_index` is 1 based.
    pub fn read_overview_band_as<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        overview_index: usize,
        band_index: BandIndex,
    ) -> Result<DenseArray<T, M>> {
        if let Some(overview) = self.meta.overviews.get(overview_index).cloned() {
            if overview.chunk_locations.is_empty() {
                return Err(Error::Runtime("No tiles available in the geotiff".into()));
            }

            match self.meta.data_layout {
                ChunkDataLayout::Tiled(tile_size) => {
                    return self.read_tiled_raster_band_as::<T, M>(&overview, band_index, tile_size);
                }
                ChunkDataLayout::Striped(rows_per_strip) => {
                    return self.read_striped_raster_band_as::<T, M>(band_index, &overview, rows_per_strip);
                }
            }
        }

        Err(Error::Runtime(format!("No overview available with index {overview_index}")))
    }

    /// Reads an overview raster at the specified index
    /// overview 0 is the full resolution raster, and each subsequent overview is a downsampled version.
    pub fn read_band_region_into_buffer<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        band_index: BandIndex,
        region: &GeoReference,
        buffer: &mut [MaybeUninit<T>],
    ) -> Result<M> {
        self.read_overview_region_into_buffer(0, band_index, region, buffer)
    }

    /// Reads an overview raster at the specified index
    /// overview 0 is the full resolution raster, and each subsequent overview is a downsampled version.
    pub fn read_overview_band_into_buffer<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        overview_index: usize,
        band_index: BandIndex,
        buffer: &mut [MaybeUninit<T>],
    ) -> Result<M> {
        if let Some(overview) = self.meta.overviews.get(overview_index).cloned() {
            if overview.chunk_locations.is_empty() {
                return Err(Error::Runtime("No tiles available in the geotiff".into()));
            }

            // Cast away the maybe uninit - we will fill the entire buffer
            let buffer = raster::utils::cast_away_uninit_mut(buffer);

            match self.meta.data_layout {
                ChunkDataLayout::Tiled(tile_size) => {
                    return Self::read_tiled_raster_band_into_buffer(
                        &self.meta,
                        &overview,
                        band_index,
                        tile_size,
                        &mut self.tiff_file,
                        buffer,
                    );
                }
                ChunkDataLayout::Striped(rows_per_strip) => {
                    return self.read_striped_raster_band_into_buffer(band_index, &overview, rows_per_strip, buffer);
                }
            }
        }

        Err(Error::Runtime(format!("No overview available with index {overview_index}")))
    }

    /// Reads an overview raster at the specified index
    /// overview 0 is the full resolution raster, and each subsequent overview is a downsampled version.
    pub fn read_overview_region_into_buffer<T: ArrayNum, M: ArrayMetadata>(
        &mut self,
        overview_index: usize,
        band_index: BandIndex,
        extent: &crate::GeoReference,
        buffer: &mut [MaybeUninit<T>],
    ) -> Result<M> {
        Self::read_region(&self.meta, &mut self.tiff_file, overview_index, band_index, extent, buffer)
    }

    fn read_region<T: ArrayNum, M: ArrayMetadata>(
        meta: &GeoTiffMetadata,
        reader: &mut (impl std::io::Read + std::io::Seek),
        overview_index: usize,
        band_index: BandIndex,
        extent: &GeoReference,
        buffer: &mut [MaybeUninit<T>],
    ) -> Result<M> {
        let nodata = MaybeUninit::new(meta.geo_reference.nodata().and_then(NumCast::from).unwrap_or(T::NODATA));

        if let Some(overview) = meta.overviews.get(overview_index) {
            if buffer.len() != io::raster_cells::<T>(extent.raster_size(), 0)? {
                return Err(Error::InvalidArgument("TIFF window buffer size mismatch".into()));
            }
            let chunks = overview.band_chunks(meta, band_index)?;
            let grid = overview.geo_reference(&meta.geo_reference)?;
            let intersection = intersect_georeference(&grid, extent)?;
            if intersection.rows == 0 || intersection.cols == 0 {
                buffer.fill(nodata);
                return Ok(M::with_geo_reference(extent.clone()));
            }
            if intersection.dst_col_offset > 0
                || intersection.dst_row_offset > 0
                || intersection.cols + intersection.dst_col_offset < extent.columns().count()
                || intersection.rows + intersection.dst_row_offset < extent.rows().count()
            {
                // The requested extent is partially outside the raster bounds, fill with nodata first
                buffer.fill(nodata);
            }

            // Cast away the maybe uninit - we will fill the entire buffer
            let buffer = raster::utils::cast_away_uninit_mut(buffer);
            match meta.data_layout {
                ChunkDataLayout::Tiled(tile_size) => {
                    let chunk_tiles = Self::calculate_chunk_tiles_for_extent(chunks, overview.raster_size, &intersection, tile_size);
                    utils::merge_tile_chunks_into_buffer(meta, extent, tile_size, &chunk_tiles, reader, buffer)?;
                    return Ok(M::with_geo_reference(extent.clone()));
                }
                ChunkDataLayout::Striped(rows_per_strip) => {
                    let strips = Self::chunk_range(intersection.src_row_offset, intersection.rows, rows_per_strip).map(|index| {
                        let row = index as i32 * rows_per_strip as i32;
                        let height = (grid.rows().count() - row).min(rows_per_strip as i32);
                        let start = row.max(intersection.src_row_offset);
                        let end = (row + height).min(intersection.src_row_offset + intersection.rows);
                        let cut = CutOut {
                            src_row_offset: start - row,
                            dst_row_offset: intersection.dst_row_offset + (start - intersection.src_row_offset),
                            rows: end - start,
                            ..intersection
                        };
                        (chunks[index], RasterSize::with_rows_cols(Rows(height), grid.columns()), cut)
                    });
                    utils::merge_strip_chunks_into_buffer(meta, extent, strips, reader, buffer)?;
                    return Ok(M::with_geo_reference(extent.clone()));
                }
            }
        }

        Err(Error::Runtime(format!("No overview available with index {overview_index}")))
    }

    fn read_chunk_data_into_buffer_as<T: ArrayNum>(
        meta: &GeoTiffMetadata,
        row_length: u32,
        chunk: &TiffChunkLocation,
        tiff_file: &mut File,
        chunk_data: &mut [T],
    ) -> Result<()> {
        if T::TYPE != meta.data_type {
            return Err(Error::InvalidArgument(format!(
                "Tile data type mismatch: expected {:?}, got {:?}",
                meta.data_type,
                T::TYPE
            )));
        }

        // io function handles the sparse check
        io::read_chunk_data_into_buffer(
            chunk,
            row_length,
            meta.geo_reference.nodata(),
            meta.compression,
            meta.predictor,
            tiff_file,
            chunk_data,
        )?;

        Ok(())
    }

    fn chunk_range(offset: i32, length: i32, size: u32) -> Range<usize> {
        offset as usize / size as usize..((offset + length) as usize).div_ceil(size as usize)
    }

    fn calculate_chunk_tiles_for_extent(
        chunks: &[TiffChunkLocation],
        size: RasterSize,
        window: &CutOut,
        block_size: u32,
    ) -> Vec<(TiffChunkLocation, CutOut)> {
        let tiles_wide = (size.cols.count() as u32).div_ceil(block_size) as usize;
        let mut tiles = Vec::new();
        for ty in Self::chunk_range(window.src_row_offset, window.rows, block_size) {
            let y = ty as i32 * block_size as i32;
            let start_y = y.max(window.src_row_offset);
            for tx in Self::chunk_range(window.src_col_offset, window.cols, block_size) {
                let x = tx as i32 * block_size as i32;
                let start_x = x.max(window.src_col_offset);
                let cut = CutOut {
                    src_col_offset: start_x - x,
                    src_row_offset: start_y - y,
                    dst_col_offset: window.dst_col_offset + (start_x - window.src_col_offset),
                    dst_row_offset: window.dst_row_offset + (start_y - window.src_row_offset),
                    cols: (window.src_col_offset + window.cols).min(x.saturating_add_unsigned(block_size)) - start_x,
                    rows: (window.src_row_offset + window.rows).min(y.saturating_add_unsigned(block_size)) - start_y,
                };
                let index = ty * tiles_wide + tx;
                tiles.push((chunks[index], cut));
            }
        }
        tiles
    }
}

#[cfg(test)]
mod region_tests {
    use super::*;
    use crate::{CellSize, Point, geotiff::metadata::Interleave};
    use std::io::{self, Cursor, Read, Seek, SeekFrom};

    struct CountingReader(Cursor<Vec<u8>>, usize);
    impl Read for CountingReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.1 += 1;
            self.0.read(buf)
        }
    }
    impl Seek for CountingReader {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.0.seek(pos)
        }
    }

    fn grid(x: f64, y: f64, size: i32) -> GeoReference {
        GeoReference::with_top_left_origin("", RasterSize::square(size), Point::new(x, y), CellSize::square(1.), Some(99.))
    }

    fn metadata(layout: ChunkDataLayout) -> GeoTiffMetadata {
        let size = match layout {
            ChunkDataLayout::Tiled(_) => 4,
            ChunkDataLayout::Striped(_) => 8,
        };
        GeoTiffMetadata {
            geo_reference: grid(0., 4., 4),
            data_layout: layout,
            band_count: 1,
            interleave: Interleave::Band,
            data_type: crate::ArrayDataType::Uint8,
            compression: None,
            predictor: None,
            statistics: None,
            gdal_ghost_data: None,
            band_metadata: vec![],
            data_bounds: None,
            overviews: vec![TiffOverview {
                raster_size: RasterSize::square(4),
                chunk_locations: (0..16 / size)
                    .map(|i| TiffChunkLocation {
                        offset: 1 + i * size,
                        size,
                    })
                    .collect(),
            }],
        }
    }

    #[test]
    fn overview_scales_both_affine_basis_vectors() -> Result<()> {
        let full = GeoReference::new(
            "",
            RasterSize::with_rows_cols(Rows(12), crate::Columns(8)),
            [10., 2., 0.5, 20., 0.25, -3.].into(),
            None,
            None,
        );
        let level = TiffOverview {
            raster_size: RasterSize::square(4),
            chunk_locations: vec![],
        };
        let grid = level.geo_reference(&full)?;
        assert_eq!(grid.geo_transform().coefficients(), [10., 4., 1.5, 20., 0.5, -9.]);
        assert_eq!(grid.bottom_right(), full.bottom_right());
        Ok(())
    }

    #[test]
    fn second_band_window_matches_full_band_across_chunk_boundaries() -> Result<()> {
        use crate::Array;
        let band = BandIndex::new(2).unwrap();
        for (layout, interleave) in [
            (ChunkDataLayout::Tiled(2), Interleave::Band),
            (ChunkDataLayout::Tiled(2), Interleave::Tile),
            (ChunkDataLayout::Striped(2), Interleave::Band),
        ] {
            let mut meta = metadata(layout);
            meta.band_count = 2;
            meta.interleave = interleave;
            let chunks = &mut meta.overviews[0].chunk_locations;
            let count = chunks.len();
            chunks.extend_from_within(..);
            for (i, chunk) in chunks.iter_mut().enumerate() {
                let physical = if interleave == Interleave::Tile {
                    (i % count) * 2 + i / count
                } else {
                    i
                };
                chunk.offset = 1 + physical as u64 * chunk.size;
            }
            let mut data = vec![0; 33];
            for (i, chunk) in chunks[count..].iter().enumerate() {
                for j in 0..chunk.size as usize {
                    data[chunk.offset as usize + j] = (1 + i * chunk.size as usize + j) as u8;
                }
            }
            let file = tempfile::NamedTempFile::new()?;
            std::fs::write(file.path(), &data)?;
            let mut reader = GeoTiffReader {
                meta,
                tiff_file: File::open(file.path())?,
            };
            let mut buf = [MaybeUninit::new(0u8); 4];
            reader.read_band_region_into_buffer::<u8, GeoReference>(band, &grid(1., 3., 2), &mut buf)?;
            // SAFETY: The buffer was initialized before the read.
            let actual = buf.map(|v| unsafe { v.assume_init() });
            let full = reader.read_raster_band_as::<u8, GeoReference>(band)?;
            assert_eq!(actual, [5, 6, 9, 10].map(|i| full.as_slice()[i]));
            assert!(actual.iter().all(|v| *v != 0));
        }
        Ok(())
    }

    #[test]
    fn invalid_band_layout_or_chunk_table_fails_before_io() {
        let mut meta = metadata(ChunkDataLayout::Tiled(2));
        let check = |meta: &GeoTiffMetadata, band| {
            let mut reader = CountingReader(Cursor::new(vec![]), 0);
            assert!(
                GeoTiffReader::read_region::<u8, GeoReference>(
                    meta,
                    &mut reader,
                    0,
                    band,
                    &grid(0., 4., 2),
                    &mut [MaybeUninit::uninit(); 4]
                )
                .is_err()
            );
            assert_eq!(reader.1, 0);
        };
        check(&meta, BandIndex::new(2).unwrap());
        meta.interleave = Interleave::Pixel;
        check(&meta, FIRST_BAND);
        meta.interleave = Interleave::Band;
        meta.overviews[0].chunk_locations.pop();
        check(&meta, FIRST_BAND);
    }

    #[test]
    fn aligned_and_disjoint_windows_read_only_intersecting_chunks() -> Result<()> {
        for layout in [ChunkDataLayout::Tiled(2), ChunkDataLayout::Striped(2)] {
            let meta = metadata(layout);
            let mut reader = CountingReader(Cursor::new(vec![7; 17]), 0);
            for (window, expected) in [(grid(0., 4., 2), 7), (grid(4., 4., 2), 99), (grid(0., 0., 2), 99)] {
                let mut buf = [MaybeUninit::new(0u8); 4];
                GeoTiffReader::read_region::<u8, GeoReference>(&meta, &mut reader, 0, FIRST_BAND, &window, &mut buf)?;
                assert_eq!(reader.1, 1);
                // SAFETY: The buffer was initialized before the read.
                assert_eq!(buf.map(|v| unsafe { v.assume_init() }), [expected; 4]);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod strip_tests {
    use std::io::Cursor;

    use tiff::{encoder::TiffEncoder, tags::Tag};

    use crate::array::Array;

    use super::*;

    #[cfg(feature = "gdal")]
    #[test]
    fn overview_grids_and_edge_windows_match_gdal() -> Result<()> {
        use crate::{CellSize, Point};
        for (width, height) in [(64u32, 48u32), (67, 53)] {
            for tiled in [false, true] {
                let file = tempfile::NamedTempFile::new()?;
                {
                    let mut encoder = TiffEncoder::new(file.reopen()?)?;
                    for factor in [1, 2, 4] {
                        let (w, h) = (width.div_ceil(factor), height.div_ceil(factor));
                        let mut dir = encoder.image_directory()?;
                        dir.write_tag(Tag::ImageWidth, w)?;
                        dir.write_tag(Tag::ImageLength, h)?;
                        dir.write_tag(Tag::BitsPerSample, 8u16)?;
                        dir.write_tag(Tag::SamplesPerPixel, 1u16)?;
                        dir.write_tag(Tag::PhotometricInterpretation, 1u16)?;
                        dir.write_tag(Tag::Compression, 1u16)?;
                        if factor == 1 {
                            dir.write_tag(Tag::ModelPixelScaleTag, [2., 3., 0.])?;
                            dir.write_tag(Tag::ModelTiepointTag, [0., 0., 0., 10., 200., 0.])?;
                        } else {
                            dir.write_tag(Tag::Unknown(254), 1u32)?;
                        }
                        let (bw, bh, offset_tag, count_tag) = if tiled {
                            dir.write_tag(Tag::TileWidth, 16u32)?;
                            dir.write_tag(Tag::TileLength, 16u32)?;
                            (16, 16, Tag::TileOffsets, Tag::TileByteCounts)
                        } else {
                            dir.write_tag(Tag::RowsPerStrip, 8u32)?;
                            (w, 8, Tag::StripOffsets, Tag::StripByteCounts)
                        };
                        let mut offsets = Vec::new();
                        let mut counts = Vec::new();
                        for y in (0..h).step_by(bh as usize) {
                            for x in (0..w).step_by(bw as usize) {
                                let rows = if tiled { bh } else { bh.min(h - y) };
                                let pixels: Vec<_> = (0..bw * rows)
                                    .map(|i| (1 + ((y + i / bw) * w + x + i % bw + factor) % 250) as u8)
                                    .collect();
                                offsets.push(dir.write_data(pixels.as_slice())? as u32);
                                counts.push(bw * rows);
                            }
                        }
                        dir.write_tag(offset_tag, offsets.as_slice())?;
                        dir.write_tag(count_tag, counts.as_slice())?;
                        dir.finish()?;
                    }
                }
                let dataset = gdal::Dataset::open(file.path())?;
                let band = dataset.rasterband(1)?;
                let mut reader = GeoTiffReader::from_file(file.path())?;
                for level in [1, 2] {
                    let expected = band.overview(level - 1)?.read_band_as::<u8>()?;
                    let (w, h) = expected.shape();
                    let [x, dx, _, y, _, dy] = dataset.geo_transform()?;
                    let dx = dx * width as f64 / w as f64;
                    let dy = dy * height as f64 / h as f64;
                    let full = reader.read_overview_band_as::<u8, GeoReference>(level, FIRST_BAND)?;
                    assert_eq!(full.as_slice(), expected.data());
                    assert_eq!(full.metadata().geo_transform().coefficients(), [x, dx, 0., y, 0., dy]);
                    // The last two rows can be only part of a short final strip.
                    let window = GeoReference::with_top_left_origin(
                        "",
                        RasterSize::square(2),
                        Point::new(x + (w - 2) as f64 * dx, y + (h - 2) as f64 * dy),
                        CellSize::new(dx, dy),
                        None::<f64>,
                    );
                    let mut buf = [MaybeUninit::new(0u8); 4];
                    let result = reader.read_overview_region_into_buffer::<u8, GeoReference>(level, FIRST_BAND, &window, &mut buf)?;
                    assert_eq!(result, window);
                    let end = w * h;
                    // SAFETY: The buffer was initialized before the read.
                    assert_eq!(
                        buf.map(|v| unsafe { v.assume_init() }),
                        [end - w - 2, end - w - 1, end - 2, end - 1].map(|i| expected.data()[i])
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn striped_layout_defaults_and_clamps_to_height_for_full_and_region_reads() -> Result<()> {
        const WIDTH: u32 = 8;
        const HEIGHT: u32 = 3;
        let pixels: Vec<u8> = (1..=24).collect();
        for rows_per_strip in [None, Some(1_u32), Some(2), Some(HEIGHT), Some(100), Some(u32::MAX)] {
            let mut stream = Cursor::new(Vec::new());
            {
                let mut encoder = TiffEncoder::new(&mut stream)?;
                let mut directory = encoder.image_directory()?;
                directory.write_tag(Tag::ImageWidth, WIDTH)?;
                directory.write_tag(Tag::ImageLength, HEIGHT)?;
                directory.write_tag(Tag::SamplesPerPixel, 1_u16)?;
                directory.write_tag(Tag::BitsPerSample, 8_u16)?;
                directory.write_tag(Tag::SampleFormat, 1_u16)?;
                directory.write_tag(Tag::Compression, 1_u16)?;
                directory.write_tag(Tag::PhotometricInterpretation, 1_u16)?;
                directory.write_tag(Tag::ModelPixelScaleTag, [1.0_f64, 1.0, 0.0])?;
                directory.write_tag(Tag::ModelTiepointTag, [0.0_f64, 0.0, 0.0, 0.0, HEIGHT as f64, 0.0])?;
                if let Some(rows) = rows_per_strip {
                    directory.write_tag(Tag::RowsPerStrip, rows)?;
                }
                let effective_rows = rows_per_strip.unwrap_or(HEIGHT).min(HEIGHT);
                let mut offsets = Vec::new();
                let mut counts = Vec::new();
                for strip in pixels.chunks((WIDTH * effective_rows) as usize) {
                    offsets.push(u32::try_from(directory.write_data(strip)?).expect("small test strip offset"));
                    counts.push(strip.len() as u32);
                }
                directory.write_tag(Tag::StripOffsets, offsets.as_slice())?;
                directory.write_tag(Tag::StripByteCounts, counts.as_slice())?;
                directory.finish()?;
            }
            let file = tempfile::NamedTempFile::new()?;
            std::fs::write(file.path(), stream.into_inner())?;
            let mut reader = GeoTiffReader::from_file(file.path())?;
            assert_eq!(
                reader.metadata().data_layout,
                ChunkDataLayout::Striped(rows_per_strip.unwrap_or(HEIGHT).min(HEIGHT))
            );
            let full = reader.read_raster_as::<u8, GeoReference>()?;
            assert_eq!(full.as_slice(), pixels, "Full read, RowsPerStrip={rows_per_strip:?}");

            let region = reader.metadata().geo_reference.clone();
            let mut buffer = vec![MaybeUninit::new(255_u8); pixels.len()];
            reader.read_band_region_into_buffer::<u8, GeoReference>(FIRST_BAND, &region, &mut buffer)?;
            // SAFETY: Every element was initialized before the region read.
            let actual: Vec<_> = buffer.into_iter().map(|value| unsafe { value.assume_init() }).collect();
            assert_eq!(actual, pixels, "Region read, RowsPerStrip={rows_per_strip:?}");
        }
        Ok(())
    }
}

#[cfg(feature = "gdal")]
#[cfg(test)]
mod tests {
    use crate::{
        ArrayDataType, GeoReference, RasterMetadata, RasterScale, ZoomLevelStrategy,
        array::Array,
        cog::{CogCreationOptions, PredictorSelection, create_cog_tiles},
        geotiff::gdalghostdata::Interleave,
        raster::{Compression, DenseRaster, GeoTiffWriteOptions, Predictor, RasterReadWrite, TiffChunkType, WriteRasterOptions},
        testutils,
    };

    use super::*;

    const COG_TILE_SIZE: u32 = 256;

    fn create_test_cog(
        input_tif: &Path,
        output_tif: &Path,
        tile_size: u32,
        compression: Option<Compression>,
        predictor: Option<PredictorSelection>,
        output_type: Option<ArrayDataType>,
        allow_sparse: bool,
    ) -> Result<()> {
        let opts = CogCreationOptions {
            min_zoom: Some(7),
            zoom_level_strategy: ZoomLevelStrategy::Closest,
            tile_size,
            allow_sparse,
            compression,
            predictor,
            output_data_type: output_type,
            aligned_levels: None,
            scale: false,
        };
        create_cog_tiles(input_tif, output_tif, opts)?;

        Ok(())
    }

    #[test_log::test]
    fn read_striped_raster() -> Result<()> {
        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let mut geotiff = GeoTiffReader::from_file(&input)?;

        let raster = geotiff.read_raster_as::<u8, GeoReference>()?;
        let gdal_raster = DenseRaster::<u8>::read(input)?;

        assert_eq!(raster, gdal_raster);

        Ok(())
    }

    #[test_log::test]
    fn read_striped_raster_with_predictor() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");
        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let striped_geotiff = tmp.path().join("tiled_striped.tif");

        {
            // Create a copy of the landuse raster (striped) as a tiled GeoTIFF
            let mut ras = DenseRaster::<u8>::read(&input)?;
            let geo_tiff_options = GeoTiffWriteOptions {
                chunk_type: TiffChunkType::Striped,
                compression: Some(Compression::Lzw),
                predictor: Some(Predictor::Horizontal),
                ..Default::default()
            };

            ras.write_with_options(&striped_geotiff, WriteRasterOptions::GeoTiff(geo_tiff_options))?;
        }

        let mut geotiff = GeoTiffReader::from_file(&striped_geotiff)?;
        assert_eq!(geotiff.metadata().compression, Some(Compression::Lzw));
        assert_eq!(geotiff.metadata().predictor, Some(Predictor::Horizontal));

        let raster = geotiff.read_raster_as::<u8, GeoReference>()?;
        let gdal_raster = DenseRaster::<u8>::read(input)?;

        assert_eq!(raster, gdal_raster);

        Ok(())
    }

    #[test_log::test]
    fn read_tiled_raster() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");
        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let tiled_geotiff = tmp.path().join("tiled_geotiff.tif");

        {
            // Create a copy of the landuse raster (striped) as a tiled GeoTIFF
            let mut ras = DenseRaster::<u8>::read(&input)?;
            let geo_tiff_options = GeoTiffWriteOptions {
                chunk_type: TiffChunkType::Tiled,
                ..Default::default()
            };

            ras.write_with_options(&tiled_geotiff, WriteRasterOptions::GeoTiff(geo_tiff_options))?;
        }

        let mut geotiff = GeoTiffReader::from_file(&tiled_geotiff)?;
        assert_eq!(geotiff.metadata().data_layout, ChunkDataLayout::Tiled(256));

        let raster = geotiff.read_raster_as::<u8, GeoReference>()?;
        let gdal_raster = DenseRaster::<u8>::read(input)?;

        assert_eq!(raster, gdal_raster);

        Ok(())
    }

    #[test_log::test]
    fn read_multiband_raster_tiled_interleave_band() -> Result<()> {
        let input = testutils::workspace_test_data_dir().join("multiband_cog_interleave_band.tif");

        let mut geotiff = GeoTiffReader::from_file(&input)?;
        assert_eq!(5, geotiff.metadata().band_count);
        assert_eq!(geotiff.metadata().data_layout, ChunkDataLayout::Tiled(512));
        assert_eq!(geotiff.metadata().interleave, Interleave::Band);

        for band_index in 1..=5 {
            let band = BandIndex::new(band_index).expect("band indices are 1-based");
            let raster_band = geotiff.read_raster_band_as::<u8, GeoReference>(band)?;
            let gdal_band = DenseRaster::<u8>::read_band(&input, band_index)?;
            assert_eq!(raster_band, gdal_band);
        }

        Ok(())
    }

    #[test_log::test]
    fn read_multiband_raster_tiled_interleave_tile() -> Result<()> {
        let input = testutils::workspace_test_data_dir().join("multiband_cog_interleave_tile.tif");

        let mut geotiff = GeoTiffReader::from_file(&input)?;
        assert_eq!(5, geotiff.metadata().band_count);
        assert_eq!(geotiff.metadata().data_layout, ChunkDataLayout::Tiled(512));
        assert_eq!(geotiff.metadata().interleave, Interleave::Tile);

        for band_index in 1..=5 {
            let band = BandIndex::new(band_index).expect("band indices are 1-based");
            let raster_band = geotiff.read_raster_band_as::<u8, GeoReference>(band)?;
            let gdal_band = DenseRaster::<u8>::read_band(&input, band_index)?;
            assert_eq!(raster_band, gdal_band);
        }

        Ok(())
    }

    #[test_log::test]
    fn compare_compression_results() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");

        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let no_compression_output = tmp.path().join("cog_no_compression.tif");
        create_test_cog(&input, &no_compression_output, COG_TILE_SIZE, None, None, None, true)?;

        let lzw_compression_output = tmp.path().join("cog_lzw_compression.tif");
        create_test_cog(
            &input,
            &lzw_compression_output,
            COG_TILE_SIZE,
            Some(Compression::Lzw),
            None,
            None,
            true,
        )?;

        let zstd_compression_output = tmp.path().join("cog_zstd_compression.tif");
        create_test_cog(
            &input,
            &zstd_compression_output,
            COG_TILE_SIZE,
            Some(Compression::Zstd),
            None,
            None,
            true,
        )?;

        #[cfg(feature = "deflate")]
        let deflate_compression_output = tmp.path().join("cog_deflate_compression.tif");
        #[cfg(feature = "deflate")]
        create_test_cog(
            &input,
            &deflate_compression_output,
            COG_TILE_SIZE,
            Some(Compression::Deflate),
            None,
            None,
            true,
        )?;

        let mut cog_no_compression = GeoTiffReader::from_file(&no_compression_output)?;
        let mut cog_lzw_compression = GeoTiffReader::from_file(&lzw_compression_output)?;
        let mut cog_zstd_compression = GeoTiffReader::from_file(&zstd_compression_output)?;
        #[cfg(feature = "deflate")]
        let mut cog_deflate_compression = GeoTiffReader::from_file(&deflate_compression_output)?;

        let band_index = FIRST_BAND;
        for overview_index in 0..cog_no_compression.metadata().overviews.len() {
            let overview_no_compression = cog_no_compression.read_overview_band_as::<u8, RasterMetadata>(overview_index, band_index)?;
            let overview_lzw = cog_lzw_compression.read_overview_band_as::<u8, RasterMetadata>(overview_index, band_index)?;
            let overview_zstd = cog_zstd_compression.read_overview_band_as::<u8, RasterMetadata>(overview_index, band_index)?;

            assert_eq!(overview_no_compression, overview_lzw);
            assert_eq!(overview_no_compression, overview_zstd);

            #[cfg(feature = "deflate")]
            {
                let overview_deflate = cog_deflate_compression.read_overview_band_as::<u8, RasterMetadata>(overview_index, band_index)?;
                assert_eq!(overview_no_compression, overview_deflate);
            }
        }

        Ok(())
    }

    #[test_log::test]
    fn read_scaled_cog_metadata() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");
        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let scaled_tif = tmp.path().join("scaled_landuse.tif");
        let cog_output = tmp.path().join("scaled_landuse_cog.tif");

        let expected_scale = RasterScale { scale: 0.5, offset: 10.0 };

        {
            let raster = DenseRaster::<u8>::read(&input)?;
            let georef = raster.metadata().clone().with_scale(expected_scale);
            let mut scaled_raster = raster.with_metadata(georef)?;

            scaled_raster.write(&scaled_tif)?;
        }

        create_test_cog(&scaled_tif, &cog_output, COG_TILE_SIZE, None, None, None, true)?;

        let mut cog_reader = GeoTiffReader::from_file(&cog_output)?;
        let cog_metadata = cog_reader.metadata();

        assert!(
            cog_metadata.geo_reference.scale().is_some(),
            "GeoTiffReader should read scale metadata from COG"
        );
        let actual_scale = cog_metadata.geo_reference.scale().unwrap();
        assert_eq!(
            actual_scale.scale, expected_scale.scale,
            "GeoTiffReader should read correct scale value"
        );
        assert_eq!(
            actual_scale.offset, expected_scale.offset,
            "GeoTiffReader should read correct offset value"
        );

        // Also test that reading the raster data preserves the scale metadata
        let cog_raster = cog_reader.read_raster_as::<u8, GeoReference>()?;
        assert!(
            cog_raster.metadata().scale().is_some(),
            "Raster read by GeoTiffReader should contain scale metadata"
        );
        let raster_scale = cog_raster.metadata().scale().unwrap();
        assert_eq!(raster_scale.scale, expected_scale.scale, "Raster scale value should match");
        assert_eq!(raster_scale.offset, expected_scale.offset, "Raster offset value should match");

        Ok(())
    }
}

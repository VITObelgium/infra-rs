use crate::Cell;
use crate::gdalinterop;
use gdal::vector::Feature;
use gdal::vector::LayerAccess;

use crate::Error;
use crate::Result;

use super::algo;
use super::gdalio;

pub struct VectorBuilder {
    layer: gdal::vector::OwnedLayer,
}

impl VectorBuilder {
    pub fn with_layer(name: &str, projection: &str) -> Result<Self> {
        let mut ds = gdalio::dataset::create_in_memory()?;
        let srs = gdal::spatial_ref::SpatialRef::from_definition(projection)?;
        ds.create_layer(gdal::vector::LayerOptions {
            name,
            ty: gdal::vector::OGRwkbGeometryType::wkbPolygon,
            srs: Some(&srs),
            ..Default::default()
        })?;

        Ok(Self { layer: ds.into_layer(0)? })
    }

    /// Add a field to the layer and return the index of the field
    pub fn add_field(&mut self, name: &str, field_type: gdal::vector::OGRFieldType::Type) -> Result<usize> {
        self.layer.create_defn_fields(&[(name, field_type)])?;
        Ok(self.layer.defn().field_index(name)?)
    }

    // pub fn add_cell_geometry(&mut self, cell: Cell, geom: gdal::vector::Geometry) -> Result<()> {
    //     use gdal::vector::FieldValue;

    //     self.layer.create_feature_fields(
    //         geom,
    //         &["row", "col"],
    //         &[FieldValue::IntegerValue(cell.row), FieldValue::IntegerValue(cell.col)],
    //     )?;

    //     Ok(())
    // }

    // pub fn add_cell_geometry_with_coverage(
    //     &mut self,
    //     cell: Cell,
    //     coverage: f64,
    //     geom: gdal::vector::Geometry,
    // ) -> Result<()> {
    //     use gdal::vector::FieldValue;

    //     self.layer.create_feature_fields(
    //         geom,
    //         &["row", "col", "coverage"],
    //         &[
    //             FieldValue::IntegerValue(cell.row),
    //             FieldValue::IntegerValue(cell.col),
    //             FieldValue::RealValue(coverage),
    //         ],
    //     )?;

    //     Ok(())
    // }

    pub fn add_named_cell_geometry_with_coverage(
        &mut self,
        cell: Cell,
        coverage: f64,
        cell_coverage: f64,
        name: &str,
        geom: gdal::vector::Geometry,
    ) -> Result<()> {
        let defn = self.layer.defn();
        let mut ft = Feature::new(defn)?;
        ft.set_geometry(geom)?;
        ft.set_field_integer(defn.field_index("row")?, cell.row)?;
        ft.set_field_integer(defn.field_index("col")?, cell.col)?;
        ft.set_field_double(defn.field_index("coverage")?, coverage)?;
        ft.set_field_double(defn.field_index("cellcoverage")?, cell_coverage)?;
        ft.set_field_string(defn.field_index("name")?, name)?;

        ft.create(&self.layer)?;

        Ok(())
    }

    pub fn store(self, path: &std::path::Path) -> Result<()> {
        let ds = self.layer.into_dataset();
        algo::translate_ds_to_disk(&ds, path, &[])?;
        Ok(())
    }

    pub fn into_geojson(self) -> Result<String> {
        let ds = self.layer.into_dataset();
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_EXPORT: AtomicU64 = AtomicU64::new(0);
        let path = format!("/vsimem/infra-coverage-{}.geojson", NEXT_EXPORT.fetch_add(1, Ordering::Relaxed));
        let mem_file = gdalinterop::MemoryFile::for_output(std::path::Path::new(&path))?;

        algo::translate_ds_to_disk(&ds, mem_file.path(), &[])?;

        String::from_utf8(mem_file.read()?).map_err(|e| Error::Runtime(format!("Failed to convert json data to utf8 ({e})")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_exports_keep_separate_files() {
        std::thread::scope(|scope| {
            for i in 0..8 {
                scope.spawn(move || {
                    let name = format!("coverage_{i}");
                    let json = VectorBuilder::with_layer(&name, "EPSG:4326").unwrap().into_geojson().unwrap();
                    assert!(json.contains(&name), "{json}");
                });
            }
        });
    }
}

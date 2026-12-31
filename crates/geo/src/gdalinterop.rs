//! GDAL library integration and configuration utilities.

use std::{
    ffi::CString,
    path::{Path, PathBuf},
};

use crate::{ArrayDataType, Error, Result};
use gdal::{
    cpl::CslStringList,
    errors::GdalError,
    raster::{GdalDataType, GdalType},
};
use inf::fs;

pub const FALSE: std::ffi::c_int = 0;
pub const TRUE: std::ffi::c_int = 1;

impl From<ArrayDataType> for GdalDataType {
    fn from(value: ArrayDataType) -> Self {
        match value {
            ArrayDataType::Int8 => GdalDataType::Int8,
            ArrayDataType::Int16 => GdalDataType::Int16,
            ArrayDataType::Int32 => GdalDataType::Int32,
            ArrayDataType::Int64 => GdalDataType::Int64,
            ArrayDataType::Uint16 => GdalDataType::UInt16,
            ArrayDataType::Uint8 => GdalDataType::UInt8,
            ArrayDataType::Uint32 => GdalDataType::UInt32,
            ArrayDataType::Uint64 => GdalDataType::UInt64,
            ArrayDataType::Float32 => GdalDataType::Float32,
            ArrayDataType::Float64 => GdalDataType::Float64,
        }
    }
}

impl TryFrom<gdal::raster::GdalDataType> for ArrayDataType {
    type Error = Error;

    fn try_from(value: gdal::raster::GdalDataType) -> std::result::Result<Self, Self::Error> {
        match value {
            gdal::raster::GdalDataType::UInt8 => Ok(ArrayDataType::Uint8),
            gdal::raster::GdalDataType::UInt16 => Ok(ArrayDataType::Uint16),
            gdal::raster::GdalDataType::UInt32 => Ok(ArrayDataType::Uint32),
            gdal::raster::GdalDataType::UInt64 => Ok(ArrayDataType::Uint64),
            gdal::raster::GdalDataType::Int8 => Ok(ArrayDataType::Int8),
            gdal::raster::GdalDataType::Int16 => Ok(ArrayDataType::Int16),
            gdal::raster::GdalDataType::Int32 => Ok(ArrayDataType::Int32),
            gdal::raster::GdalDataType::Int64 => Ok(ArrayDataType::Int64),
            gdal::raster::GdalDataType::Float32 => Ok(ArrayDataType::Float32),
            gdal::raster::GdalDataType::Float64 => Ok(ArrayDataType::Float64),
            gdal::raster::GdalDataType::Unknown => Err(Error::Runtime(format!("Unknown GDAL data type: {:?}", value))),
        }
    }
}

pub fn gdal_ordinal_for_data_type(data_type: ArrayDataType) -> u32 {
    match data_type {
        ArrayDataType::Int8 => <i8 as GdalType>::gdal_ordinal(),
        ArrayDataType::Int16 => <i16 as GdalType>::gdal_ordinal(),
        ArrayDataType::Int32 => <i32 as GdalType>::gdal_ordinal(),
        ArrayDataType::Int64 => <i64 as GdalType>::gdal_ordinal(),
        ArrayDataType::Uint8 => <u8 as GdalType>::gdal_ordinal(),
        ArrayDataType::Uint16 => <u16 as GdalType>::gdal_ordinal(),
        ArrayDataType::Uint32 => <u32 as GdalType>::gdal_ordinal(),
        ArrayDataType::Uint64 => <u64 as GdalType>::gdal_ordinal(),
        ArrayDataType::Float32 => <f32 as GdalType>::gdal_ordinal(),
        ArrayDataType::Float64 => <f64 as GdalType>::gdal_ordinal(),
    }
}

pub struct Config {
    pub debug_logging: bool,
    pub proj_db_search_location: Option<PathBuf>,
    pub config_options: Vec<(String, String)>,
}

impl Config {
    pub fn apply(&self) -> Result<()> {
        setup_logging(self.debug_logging);
        if let Some(search_location) = &self.proj_db_search_location {
            let proj_db_path = search_location.to_string_lossy().to_string();
            if !proj_db_path.is_empty() {
                gdal::config::set_config_option("PROJ_DATA", proj_db_path.as_str())?;

                // Also set the environment variable unless it is already set by the user
                // e.g. Spatialite library does not use gdal settings
                if std::env::var_os("PROJ_DATA").is_none() {
                    // # Safety
                    // The config is applied at te beginning of the program
                    // so not race conditions should occur
                    unsafe {
                        std::env::set_var("PROJ_DATA", proj_db_path.as_str());
                    }
                }
            }
        }

        for (key, value) in &self.config_options {
            gdal::config::set_config_option(key, value)?;
        }

        Ok(())
    }
}

pub fn setup_logging(debug: bool) {
    if debug && gdal::config::set_config_option("CPL_DEBUG", "ON").is_err() {
        log::debug!("Failed to set GDAL debug level");
    }

    gdal::config::set_config_option("CPL_LOG_ERRORS", "ON").unwrap_or_else(|_| {
        log::warn!("Failed to set CPL_LOG_ERRORS, GDAL error logging may not work as expected");
    });

    gdal::config::set_error_handler(|sev, _ec, msg| {
        use gdal::errors::CplErrType;
        match sev {
            CplErrType::Debug => log::debug!("GDAL: {msg}"),
            CplErrType::Warning => log::warn!("GDAL: {msg}"),
            CplErrType::Failure | CplErrType::Fatal => log::error!("GDAL: {msg}"),
            CplErrType::None => {}
        }
    });
}

pub fn create_string_list(options: &[String]) -> Result<CslStringList> {
    let mut result = CslStringList::new();
    for opt in options {
        result.add_string(opt)?;
    }

    Ok(result)
}

pub fn create_output_directory_if_needed(p: impl AsRef<Path>) -> Result<()> {
    let p = p.as_ref();
    if p.to_string_lossy().starts_with("/vsi") {
        // VSI handlers are prefixes such as /vsimem and /vsizip, not a /vsi path component.
        return Ok(());
    }

    Ok(fs::create_directory_for_file(p)?)
}

pub fn check_rc(rc: gdal_sys::CPLErr::Type) -> std::result::Result<(), GdalError> {
    if rc != gdal_sys::CPLErr::CE_None {
        let msg = last_error_message();
        let last_err_no = unsafe { gdal_sys::CPLGetLastErrorNo() };
        Err(GdalError::CplError {
            class: rc,
            number: last_err_no,
            msg,
        })
    } else {
        Ok(())
    }
}

pub fn check_pointer<T>(ptr: *mut T, method_name: &'static str) -> std::result::Result<*mut T, GdalError> {
    if ptr.is_null() {
        let msg = last_error_message();
        unsafe { gdal_sys::CPLErrorReset() };
        Err(GdalError::NullPointer { method_name, msg })
    } else {
        Ok(ptr)
    }
}

fn raw_string_to_string(raw_ptr: *const std::ffi::c_char) -> String {
    let c_str = unsafe { std::ffi::CStr::from_ptr(raw_ptr) };
    c_str.to_string_lossy().into_owned()
}

pub fn last_error_message() -> String {
    raw_string_to_string(unsafe { gdal_sys::CPLGetLastErrorMsg() })
}

/// An owned GDAL `/vsimem` file, unlinked on drop. A caller supplying a
/// path must reserve it exclusively for the lifetime of the file.
pub struct MemoryFile {
    path: std::path::PathBuf,
    name: CString,
}

impl MemoryFile {
    /// Copy the bytes into GDAL-owned storage.
    pub fn with_data(path: &Path, data: &[u8]) -> Result<Self> {
        let mut file = Self::empty(path)?;
        file.write(data)?;
        Ok(file)
    }

    // Some GDAL output drivers require a path that does not exist yet.
    pub(crate) fn for_output(path: &Path) -> Result<Self> {
        let name = path
            .to_str()
            .filter(|s| s.starts_with("/vsimem/") && s.len() > "/vsimem/".len())
            .ok_or_else(|| Error::InvalidPath(path.to_owned()))?;
        let name = CString::new(name)?;
        if VsiHandle::open(&name, c"rb").is_ok() {
            return Err(Error::InvalidArgument(format!("Memory file already exists: {}", path.display())));
        }
        Ok(Self {
            path: path.to_owned(),
            name,
        })
    }

    pub fn empty(path: &Path) -> Result<Self> {
        let file = Self::for_output(path)?;
        VsiHandle::open(&file.name, c"wb")?;
        Ok(file)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Read a snapshot that remains valid after writes, replacement or unlink.
    pub fn read(&self) -> Result<Vec<u8>> {
        let reader = VsiHandle::open(&self.name, c"rb")?;
        let mut data = Vec::new();
        let mut chunk = [0_u8; 8192];
        loop {
            // SAFETY: the live read handle writes at most chunk.len() bytes.
            let count = unsafe { gdal_sys::VSIFReadL(chunk.as_mut_ptr().cast(), 1, chunk.len(), reader.0) };
            data.extend_from_slice(&chunk[..count]);
            if count < chunk.len() {
                if unsafe { gdal_sys::VSIFEofL(reader.0) } == 0 {
                    return Err(Error::Runtime("Failed to read memory file".into()));
                }
                return Ok(data);
            }
        }
    }

    /// Append data to the file.
    pub fn write(&mut self, data: &[u8]) -> Result<()> {
        let writer = VsiHandle::open(&self.name, c"ab")?;
        // SAFETY: GDAL copies these bytes during the call, retaining no Rust pointer.
        let bytes_written = unsafe { gdal_sys::VSIFWriteL(data.as_ptr().cast(), 1, data.len(), writer.0) };
        if bytes_written != data.len() {
            Err(Error::Runtime("Failed to write to memory file".to_string()))
        } else {
            Ok(())
        }
    }
}

impl Drop for MemoryFile {
    fn drop(&mut self) {
        // SAFETY: name is a valid /vsimem path owned by this guard.
        unsafe {
            gdal_sys::VSIUnlink(self.name.as_ptr());
        }
    }
}

struct VsiHandle(*mut gdal_sys::VSILFILE);

impl VsiHandle {
    fn open(name: &std::ffi::CStr, mode: &std::ffi::CStr) -> Result<Self> {
        // SAFETY: both C strings live through the call.
        let handle = unsafe { gdal_sys::VSIFOpenL(name.as_ptr(), mode.as_ptr()) };
        Ok(Self(check_pointer(handle, "Open memory file")?))
    }
}

impl Drop for VsiHandle {
    fn drop(&mut self) {
        // SAFETY: open returned a non-null handle exclusively owned by this guard.
        unsafe { gdal_sys::VSIFCloseL(self.0) };
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryFile;

    #[test]
    fn virtual_output_paths_do_not_create_disk_directories() {
        for path in [
            "/vsimem/geo-output-test/features.geojson",
            "/vsizip/geo-output-test.zip/features.geojson",
        ] {
            super::create_output_directory_if_needed(path).unwrap();
            assert!(!std::path::Path::new(path).parent().unwrap().exists());
        }
    }

    #[test]
    fn empty_memory_file() {
        let path = std::path::Path::new("/vsimem/test");

        let mut mem_file = MemoryFile::empty(path).unwrap();
        assert_eq!(mem_file.path(), path);
        assert!(mem_file.read().unwrap().is_empty());
        assert!(MemoryFile::empty(path).is_err());

        let test_data = b"test data";
        mem_file.write(test_data).unwrap();

        assert_eq!(mem_file.read().unwrap(), test_data);
    }

    #[test]
    fn filled_memory_file() {
        let path = std::path::Path::new("/vsimem/test_filled");

        let mut mem_file = MemoryFile::with_data(path, &vec![7; 8192]).unwrap();
        assert_eq!(mem_file.path(), path);
        let snapshot = mem_file.read().unwrap();
        mem_file.write(b"more").unwrap();
        assert_eq!(mem_file.read().unwrap().len(), 8196);
        drop(mem_file);
        assert_eq!(snapshot, vec![7; 8192]);
        assert!(gdal::vsi::unlink_mem_file(path).is_err());
    }

    #[test]
    fn rejects_disk_paths_before_opening() {
        assert!(MemoryFile::empty(std::path::Path::new("test.geojson")).is_err());
    }
}

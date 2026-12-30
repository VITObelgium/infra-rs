use std::{env, fs, io, path::Path};

fn prepare_gdal_scratch_dir() -> io::Result<()> {
    let Some(workspace) = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(2) else {
        return Ok(());
    };
    let scratch = workspace.join("target/tmp/gdal");
    if env::var_os("CPL_TMPDIR").as_deref().map(Path::new) == Some(scratch.as_path()) {
        // Cargo's library-only tests don't create target/tmp. Watch a marker rather
        // than the directory so GDAL's writes don't trigger a rebuild.
        let marker = scratch.join(".ready");
        fs::create_dir_all(&scratch)?;
        if !marker.try_exists()? {
            fs::write(&marker, [])?;
        }
        println!("cargo:rerun-if-changed={}", marker.display());
    }
    Ok(())
}

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=build.rs");
    if cfg!(feature = "gdal") {
        println!("cargo:rerun-if-env-changed=CPL_TMPDIR");
        prepare_gdal_scratch_dir()?;
    }
    if cfg!(feature = "gdal-static") {
        if cfg!(target_os = "macos") {
            println!("cargo:rustc-link-search=/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk/System/Library/Frameworks/");
            println!("cargo:rustc-link-lib=framework=Security");
            println!("cargo:rustc-link-lib=framework=SystemConfiguration");
        } else if cfg!(target_os = "windows") {
            println!("cargo:rustc-link-lib=Wbemuuid");
            println!("cargo:rustc-link-lib=Crypt32");
            println!("cargo:rustc-link-lib=Wldap32");
            println!("cargo:rustc-link-lib=Secur32");
            println!("cargo:rustc-link-lib=Ole32");
            println!("cargo:rustc-link-lib=Shell32");
            println!("cargo:rustc-link-lib=Shlwapi");
        }
    }
    Ok(())
}

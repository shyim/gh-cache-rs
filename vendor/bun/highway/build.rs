use std::env;
use std::path::Path;

fn main() {
    let highway = Path::new("../../highway");
    println!("cargo:rerun-if-changed=cpp");
    println!("cargo:rerun-if-changed={}", highway.display());

    let target = env::var("TARGET").unwrap();
    let mut build = cc::Build::new();
    // The kernels use Clang's vector extensions, so cl.exe and GCC cannot build them.
    // cargo-zigbuild sets the one with the target in its name.
    let names = ["CXX".to_owned(), format!("CXX_{}", target.replace('-', "_"))];
    if names.iter().all(|it| env::var_os(it).is_none()) {
        if target.contains("msvc") {
            build.compiler("clang-cl");
        } else if target.contains("linux") && target == env::var("HOST").unwrap() {
            build.compiler("clang++");
        }
    }
    build
        .cpp(true)
        // The kernels refuse to be built without optimization.
        .opt_level(3)
        .debug(false)
        .warnings(false)
        // clang-cl does not know 23 by its number.
        .std(if target.contains("msvc") { "c++latest" } else { "c++23" })
        .include(highway)
        .include(highway.join("hwy"))
        .include("cpp")
        .define("HWY_STATIC_DEFINE", None)
        .define("HWY_DISABLED_TARGETS", "(HWY_ALL_SVE-HWY_SVE2_128)")
        .files(["zstd", "zstd_ladder", "zstd_stages"].map(|it| format!("cpp/highway_{it}.cpp")))
        .files(["abort", "per_target", "targets"].map(|it| highway.join(format!("hwy/{it}.cc"))));
    if target.contains("msvc") {
        build.define("_HAS_EXCEPTIONS", "0");
        // The headers of Visual Studio ask for a newer Clang than the one it may come with. They work with it.
        build.define("_ALLOW_COMPILER_AND_STL_VERSION_MISMATCH", None);
        if target.starts_with("aarch64") {
            // clang-cl has the intrinsics but does not say so.
            build.define("__ARM_NEON", "1");
        }
    } else {
        build
            .flag("-fno-exceptions")
            .flag("-fno-rtti")
            .flag("-fno-threadsafe-statics");
    }
    build.compile("bun_highway_zstd");
}

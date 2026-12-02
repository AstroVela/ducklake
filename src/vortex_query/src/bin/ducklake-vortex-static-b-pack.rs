use std::path::PathBuf;

fn main() {
    let args = std::env::args_os()
        .skip(1)
        .map(PathBuf::from)
        .collect::<Vec<_>>();
    let [binding, source, output] = args.as_slice() else {
        eprintln!("usage: ducklake-vortex-static-b-pack BINDING.json SOURCE.vortex BUNDLE");
        std::process::exit(2);
    };
    if let Err(error) = ducklake_vortex_query::pack_static_b(binding, source, output) {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

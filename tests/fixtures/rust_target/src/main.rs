// tests/fixtures/rust_target/src/main.rs
// Build: cargo build
// Debug with codelldb:
//   codelldb --port 5680
// Then attach with dap-cli --port 5680

fn add(a: i32, b: i32) -> i32 {
    let result = a + b;  // line 8
    result               // line 9
}

fn main() {
    let x = 10_i32;              // line 13
    let y = 20_i32;              // line 14
    let z = add(x, y);           // line 15
    println!("result={}", z);    // line 16
}

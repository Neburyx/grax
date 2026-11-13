use grax_testkit::RetainedTemporaryProduct;

fn main() {
    let _forged = RetainedTemporaryProduct::<i32> { product: 42 };
}

use grax_testkit::RetainedTemporaryProduct;

fn main() {
    fn swap_in_an_unrelated_value(mut retained: RetainedTemporaryProduct<i32>) {
        *retained.get_mut() = 99;
    }
    let _ = swap_in_an_unrelated_value;
}

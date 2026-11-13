fn main() {
    // `NodeId` and `EdgeId` are distinct newtypes — assigning one to the other must NOT compile.
    let _n: grax_core::NodeId = grax_core::EdgeId(1);
}

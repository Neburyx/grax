use grax_server::{resolve_and_validate_bootstrap, BootstrapOverride, BootstrapResolutionContext};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn validated_plan_is_the_public_launcher_projection_boundary() {
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("s3a-f-api").unwrap());
    let root = cleanup.path().unwrap().parent().unwrap().to_path_buf();

    let overrides = [BootstrapOverride::new("server.listen", "127.0.0.1:8585")];
    let plan = resolve_and_validate_bootstrap(
        BootstrapResolutionContext::InvocationDirectory(&root),
        &[],
        &overrides,
    )
    .unwrap();

    assert_eq!(plan.http_config().bind_addr.port(), 8585);
    let _ = plan.server_config();
    let _ = plan.tracing_config();
    let _ = plan.database_path();

    drop(plan);
    cleanup.checked_cleanup().unwrap();
}

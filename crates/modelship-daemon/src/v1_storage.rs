use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

use modelship_core::v1::registry::{RegistryError, StagingReservation};
use nix::sys::statvfs::statvfs;

const MIN_FREE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Copy)]
struct FilesystemSpace {
    device: u64,
    available: u64,
}

struct FilesystemBudget {
    available: u64,
    remaining: u64,
    resource: &'static str,
}

pub(crate) fn check_capacity(
    home: &Path,
    claims: &[StagingReservation],
) -> Result<(), RegistryError> {
    check_capacity_with(home, claims, inspect_filesystem)
}

fn inspect_filesystem(
    path: &Path,
    resource: &'static str,
) -> Result<FilesystemSpace, RegistryError> {
    let device = fs::metadata(path)
        .map(|metadata| metadata.dev())
        .map_err(|_| RegistryError::StorageLimit {
            resource,
            required: MIN_FREE_BYTES,
            available: 0,
        })?;
    let test_root = std::env::var_os("MODELSHIP_V1_TEST_TRANSFER_SPACE_DIR").map(PathBuf::from);
    let test_value = |suffix: &str| {
        test_root
            .as_ref()
            .and_then(|root| fs::read_to_string(root.join(format!("{resource}.{suffix}"))).ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
    };
    let available = test_value("available")
        .or_else(|| {
            statvfs(path).ok().map(|statistics| {
                statistics
                    .blocks_available()
                    .saturating_mul(statistics.fragment_size())
            })
        })
        .unwrap_or(0);
    Ok(FilesystemSpace {
        device: test_value("device").unwrap_or(device),
        available,
    })
}

fn check_capacity_with(
    home: &Path,
    claims: &[StagingReservation],
    inspect: impl Fn(&Path, &'static str) -> Result<FilesystemSpace, RegistryError>,
) -> Result<(), RegistryError> {
    let mut budgets = BTreeMap::<u64, FilesystemBudget>::new();
    let metadata = claims.iter().try_fold(0_u64, |total, claim| {
        total
            .checked_add(claim.metadata_bytes)
            .ok_or_else(|| overflow("metadata"))
    })?;
    add_budget(
        &mut budgets,
        inspect(home, "metadata")?,
        metadata,
        "metadata",
    )?;
    for claim in claims {
        let remaining = claim
            .payload_bytes
            .checked_sub(claim.written_bytes)
            .ok_or_else(|| {
                RegistryError::InvalidData("staging written bytes exceed reservation".to_owned())
            })?;
        add_budget(
            &mut budgets,
            inspect(claim.storage_root.as_path(), "payload")?,
            remaining,
            "payload",
        )?;
    }
    for budget in budgets.into_values() {
        let required = budget
            .remaining
            .checked_add(MIN_FREE_BYTES)
            .ok_or_else(|| overflow(budget.resource))?;
        if budget.available < required {
            return Err(RegistryError::StorageLimit {
                resource: budget.resource,
                required,
                available: budget.available,
            });
        }
    }
    Ok(())
}

fn add_budget(
    budgets: &mut BTreeMap<u64, FilesystemBudget>,
    space: FilesystemSpace,
    remaining: u64,
    resource: &'static str,
) -> Result<(), RegistryError> {
    let budget = budgets.entry(space.device).or_insert(FilesystemBudget {
        available: space.available,
        remaining: 0,
        resource,
    });
    if space.available < budget.available {
        budget.available = space.available;
        budget.resource = resource;
    }
    budget.remaining = budget
        .remaining
        .checked_add(remaining)
        .ok_or_else(|| overflow(resource))?;
    Ok(())
}

fn overflow(resource: &'static str) -> RegistryError {
    RegistryError::StorageLimit {
        resource,
        required: u64::MAX,
        available: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use modelship_core::v1::domain::CanonicalPath;

    fn claim(root: &str, payload: u64, written: u64, metadata: u64) -> StagingReservation {
        StagingReservation {
            storage_root: CanonicalPath::new(PathBuf::from(root)).unwrap(),
            payload_bytes: payload,
            written_bytes: written,
            metadata_bytes: metadata,
        }
    }

    #[test]
    fn p36_capacity_merges_filesystems_and_subtracts_written_bytes() {
        let claims = [claim("/one", 800, 300, 100), claim("/two", 400, 200, 100)];
        let check = |available| {
            check_capacity_with(Path::new("/home"), &claims, |_, _| {
                Ok(FilesystemSpace {
                    device: 1,
                    available,
                })
            })
        };
        assert!(check(MIN_FREE_BYTES + 900).is_ok());
        assert!(check(MIN_FREE_BYTES + 899).is_err());
        // Distinct payload devices do not consume each other's remaining reservation.
        assert!(
            check_capacity_with(Path::new("/home"), &claims, |path, _| {
                let (device, remaining) = match path.to_str().unwrap() {
                    "/home" => (1, 200),
                    "/one" => (2, 500),
                    _ => (3, 200),
                };
                Ok(FilesystemSpace {
                    device,
                    available: MIN_FREE_BYTES + remaining,
                })
            })
            .is_ok()
        );
        for failed in ["/home", "/one", "/two"] {
            assert!(
                check_capacity_with(Path::new("/home"), &claims, |path, _| {
                    Ok(FilesystemSpace {
                        device: if path == Path::new("/home") { 1 } else { 2 },
                        available: if path == Path::new(failed) {
                            MIN_FREE_BYTES - 1
                        } else {
                            u64::MAX
                        },
                    })
                })
                .is_err()
            );
        }
    }
}

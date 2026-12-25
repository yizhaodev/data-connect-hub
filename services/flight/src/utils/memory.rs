//! The memory available to this process, used to size the read buffer budget
//! when it is not configured.

const CGROUP_V2_MAX: &str = "/sys/fs/cgroup/memory.max";
const CGROUP_V1_LIMIT: &str = "/sys/fs/cgroup/memory/memory.limit_in_bytes";
const MEMINFO: &str = "/proc/meminfo";

/// cgroup v1 reports "no limit" as a page-aligned `i64::MAX`, not a keyword.
const CGROUP_V1_UNLIMITED: u64 = 1 << 62;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryLimit {
    Container(u64),
    /// The host's total memory, read when the container has no limit. The
    /// host's other tenants share it, so it overstates what this process gets.
    Host(u64),
}

impl MemoryLimit {
    pub fn bytes(self) -> u64 {
        match self {
            Self::Container(bytes) | Self::Host(bytes) => bytes,
        }
    }
}

/// `None` where neither a container limit nor host memory is readable, such
/// as outside Linux.
pub fn memory_limit() -> Option<MemoryLimit> {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    read(CGROUP_V2_MAX)
        .and_then(|s| parse_cgroup_v2(&s))
        .or_else(|| read(CGROUP_V1_LIMIT).and_then(|s| parse_cgroup_v1(&s)))
        .map(MemoryLimit::Container)
        .or_else(|| read(MEMINFO).and_then(|s| parse_meminfo(&s)).map(MemoryLimit::Host))
}

fn parse_cgroup_v2(content: &str) -> Option<u64> {
    content.trim().parse().ok()
}

fn parse_cgroup_v1(content: &str) -> Option<u64> {
    content.trim().parse().ok().filter(|limit| *limit < CGROUP_V1_UNLIMITED)
}

fn parse_meminfo(content: &str) -> Option<u64> {
    let line = content.lines().find(|line| line.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cgroup_v2_reads_a_limit_and_treats_max_as_none() {
        assert_eq!(parse_cgroup_v2("536870912\n"), Some(536_870_912));
        assert_eq!(parse_cgroup_v2("max\n"), None);
        assert_eq!(parse_cgroup_v2(""), None);
    }

    #[test]
    fn cgroup_v1_treats_the_unlimited_sentinel_as_none() {
        assert_eq!(parse_cgroup_v1("536870912\n"), Some(536_870_912));
        assert_eq!(parse_cgroup_v1("9223372036854771712\n"), None);
    }

    #[test]
    fn meminfo_reads_mem_total() {
        let meminfo = "MemTotal:       16010388 kB\nMemFree:         1234567 kB\n";
        assert_eq!(parse_meminfo(meminfo), Some(16_010_388 * 1024));
        assert_eq!(parse_meminfo("MemFree: 1 kB\n"), None);
    }
}

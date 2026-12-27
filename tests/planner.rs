use indexed_tar::{TarEntry, read::RangePlanner};

fn member(offset: u64, size: u64) -> Option<TarEntry> {
    Some(TarEntry {
        ordinal: 0,
        path: "member".into(),
        header_offset: 0,
        data_offset: offset,
        size,
        entry_type: tar::EntryType::Regular,
    })
}

#[test]
fn coalesces_without_losing_request_positions() -> indexed_tar::Result<()> {
    let planner = RangePlanner {
        max_gap_bytes: 2,
        max_range_bytes: 10.try_into().unwrap(),
    };
    let entries = [
        member(8, 4),
        None,
        member(2, 4),
        member(8, 4),
        member(6, 0),
        member(15, 1),
    ];
    let mut reads = planner.plan(16, &entries)?;
    let first = reads.next().unwrap();
    assert_eq!(first.range, 2..12);
    let slices: Vec<_> = first
        .slices
        .iter()
        .map(|s| (s.request_index, s.range.clone()))
        .collect();
    assert_eq!(slices, [(2, 0..4), (0, 6..10), (3, 6..10)]);
    assert_eq!(reads.next().unwrap().range, 15..16);
    assert!(reads.next().is_none());
    Ok(())
}

#[test]
fn splits_overlaps_near_the_offset_limit() -> indexed_tar::Result<()> {
    let planner = RangePlanner {
        max_gap_bytes: 0,
        max_range_bytes: 4.try_into().unwrap(),
    };
    let end = u64::MAX;
    let entries = [member(end - 6, 6), member(end - 3, 3)];
    let reads: Vec<_> = planner.plan(end, &entries)?.collect();
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[0].range, end - 6..end - 2);
    assert_eq!(reads[1].range, end - 2..end);
    assert_eq!(reads[1].slices[0].member_offset, 4);
    assert_eq!(reads[1].slices[1].member_offset, 1);
    assert!(planner.plan(end, &[member(end, 1)]).is_err());
    Ok(())
}

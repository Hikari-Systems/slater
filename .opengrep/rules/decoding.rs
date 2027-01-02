fn reserves(r: &mut &[u8]) -> Result<()> {
    let count = read_uvarint(r)? as usize;
    // ruleid: reservation-from-a-claimed-count
    let mut docs: Vec<u64> = Vec::with_capacity(count);
    // ok: reservation-from-a-claimed-count
    let mut docs: Vec<u64> = Vec::with_capacity(capacity_for(count, r.len(), 1));
    // ok: reservation-from-a-claimed-count
    let mut docs: Vec<u64> = Vec::with_capacity(count.min(1024));
    Ok(())
}

fn sums(r: &mut &[u8], n: u64) -> Result<()> {
    let mut acc = 0u64;
    for _ in 0..2 {
        let len = read_uvarint(r)?;
        // ruleid: run-length-sum-can-wrap
        acc += len;
    }
    for _ in 0..2 {
        let len = read_uvarint(r)?;
        // ok: run-length-sum-can-wrap
        acc = acc
            .checked_add(len)
            .filter(|s| *s <= n)
            .ok_or_else(|| anyhow!("too long"))?;
    }
    Ok(())
}

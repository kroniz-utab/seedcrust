//! Castagnoli CRC-32C (iSCSI, polynomial `0x82F63B78`) matching `libmseed/crc32c.c`.

const CRC32C_POLY: u32 = 0x82F6_3B78;

const fn build_table() -> [[u32; 256]; 8] {
    let mut table = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            crc = if (crc & 1) != 0 {
                (crc >> 1) ^ CRC32C_POLY
            } else {
                crc >> 1
            };
            j += 1;
        }
        table[0][i] = crc;
        i += 1;
    }

    let mut t = 1;
    while t < 8 {
        let mut idx = 0;
        while idx < 256 {
            let prev = table[t - 1][idx];
            table[t][idx] = (prev >> 8) ^ table[0][(prev & 0xFF) as usize];
            idx += 1;
        }
        t += 1;
    }
    table
}

static CRC32C_TABLE: [[u32; 256]; 8] = build_table();

/// Compute Castagnoli CRC-32C matching `libmseed`'s `ms_crc32c`.
///
/// Returns `0` when `data` is empty (matching `ms_crc32c` behavior).
pub fn crc32c(data: &[u8], previous: u32) -> u32 {
    if data.is_empty() {
        return 0;
    }

    let mut crc = !previous;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        let c1 = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
        let c2 = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        let t1 = CRC32C_TABLE[7][(c1 & 0xFF) as usize]
            ^ CRC32C_TABLE[6][((c1 >> 8) & 0xFF) as usize]
            ^ CRC32C_TABLE[5][((c1 >> 16) & 0xFF) as usize]
            ^ CRC32C_TABLE[4][(c1 >> 24) as usize];
        let t2 = CRC32C_TABLE[3][(c2 & 0xFF) as usize]
            ^ CRC32C_TABLE[2][((c2 >> 8) & 0xFF) as usize]
            ^ CRC32C_TABLE[1][((c2 >> 16) & 0xFF) as usize]
            ^ CRC32C_TABLE[0][(c2 >> 24) as usize];
        crc = t1 ^ t2;
    }

    for &b in remainder {
        crc = (crc >> 8) ^ CRC32C_TABLE[0][((crc ^ u32::from(b)) & 0xFF) as usize];
    }

    !crc
}

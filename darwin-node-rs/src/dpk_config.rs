use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;

use serde::{Deserialize, Serialize};

const FILE_HEADER_BYTES: usize = 4;
const BLOCK_HEADER_BYTES: usize = 14;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AddressOrder {
    Ascending,
    Descending,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StorageAreaLayout {
    pub address_order: AddressOrder,
    pub address_min: u32,
    pub address_max: u32,
    pub item_bits: u8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryWrite {
    pub address: u32,
    pub value: u64,
}

const STORAGE_AREA_LAYOUTS: [StorageAreaLayout; 12] = [
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 0,
        address_max: 31,
        item_bits: 32,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 65_536,
        address_max: 131_071,
        item_bits: 48,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 16_384,
        address_max: 24_575,
        item_bits: 16,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Descending,
        address_min: 65_536,
        address_max: 131_071,
        item_bits: 48,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 8_192,
        address_max: 12_287,
        item_bits: 16,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 32_768,
        address_max: 49_151,
        item_bits: 32,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Descending,
        address_min: 65_536,
        address_max: 131_071,
        item_bits: 48,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 4_096,
        address_max: 4_223,
        item_bits: 16,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 2_048,
        address_max: 2_063,
        item_bits: 16,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 0,
        address_max: 0,
        item_bits: 48,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 0,
        address_max: 0,
        item_bits: 48,
    },
    StorageAreaLayout {
        address_order: AddressOrder::Ascending,
        address_min: 65_536,
        address_max: 131_071,
        item_bits: 48,
    },
];

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConfigBlock {
    pub storage_area: u8,
    pub block_id: i32,
    pub word_equal: u8,
    pub address: i32,
    pub config_length: u32,
    /// Raw bytes stored in the DPK. For `word_equal != 0`, this is one
    /// compressed 2/4/6-byte word rather than `config_length` bytes.
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HardwareConfig {
    pub blocks: Vec<ConfigBlock>,
}

impl HardwareConfig {
    pub fn stored_payload_bytes(&self) -> usize {
        self.blocks.iter().map(|block| block.data.len()).sum()
    }

    pub fn expanded_config_bytes(&self) -> u64 {
        self.blocks
            .iter()
            .map(|block| {
                let units = u64::from(block.config_length);
                if block.word_equal == 0 {
                    units
                } else {
                    storage_area_layout(block.storage_area)
                        .map(|layout| units * u64::from(layout.item_bits / 8))
                        .unwrap_or(0)
                }
            })
            .sum()
    }

    pub fn blocks_by_storage_area(&self) -> BTreeMap<u8, usize> {
        let mut counts = BTreeMap::new();
        for block in &self.blocks {
            *counts.entry(block.storage_area).or_default() += 1;
        }
        counts
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HardwareConfigError {
    TooShort {
        context: &'static str,
        offset: usize,
        need: usize,
        have: usize,
    },
    NegativeConfigLength {
        block: usize,
        value: i32,
    },
    UnsupportedEqualStorageArea {
        block: usize,
        storage_area: u8,
    },
    TrailingBytes(usize),
}

impl fmt::Display for HardwareConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort {
                context,
                offset,
                need,
                have,
            } => write!(
                formatter,
                "{context} at offset {offset} needs {need} bytes, only {have} remain"
            ),
            Self::NegativeConfigLength { block, value } => {
                write!(
                    formatter,
                    "config block {block} has negative length {value}"
                )
            }
            Self::UnsupportedEqualStorageArea {
                block,
                storage_area,
            } => write!(
                formatter,
                "config block {block} uses word_equal in unsupported storage area {storage_area}"
            ),
            Self::TrailingBytes(count) => {
                write!(formatter, "hardware config has {count} trailing bytes")
            }
        }
    }
}

impl Error for HardwareConfigError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigExpandError {
    UnsupportedStorageArea(u8),
    PayloadLengthMismatch {
        storage_area: u8,
        expected: usize,
        actual: usize,
    },
    ConfigLengthNotAligned {
        storage_area: u8,
        config_length: u32,
        item_bytes: u8,
    },
    AddressOutOfRange {
        storage_area: u8,
        address: i64,
        min: u32,
        max: u32,
    },
    RelocationRequired {
        storage_area: u8,
        block_id: i32,
        template_bytes: usize,
        item_bytes: usize,
    },
}

impl fmt::Display for ConfigExpandError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedStorageArea(storage_area) => {
                write!(formatter, "unsupported storage area {storage_area}")
            }
            Self::PayloadLengthMismatch {
                storage_area,
                expected,
                actual,
            } => write!(
                formatter,
                "storage area {storage_area} payload has {actual} bytes, expected {expected}"
            ),
            Self::ConfigLengthNotAligned {
                storage_area,
                config_length,
                item_bytes,
            } => write!(
                formatter,
                "storage area {storage_area} literal length {config_length} is not aligned to {item_bytes}-byte items"
            ),
            Self::AddressOutOfRange {
                storage_area,
                address,
                min,
                max,
            } => write!(
                formatter,
                "storage area {storage_area} address {address} is outside {min}..={max}"
            ),
            Self::RelocationRequired {
                storage_area,
                block_id,
                template_bytes,
                item_bytes,
            } => write!(
                formatter,
                "storage area {storage_area} block {block_id} has a {template_bytes}-byte relocation template for a {item_bytes}-byte item"
            ),
        }
    }
}

impl Error for ConfigExpandError {}

pub fn storage_area_layout(storage_area: u8) -> Option<StorageAreaLayout> {
    STORAGE_AREA_LAYOUTS.get(usize::from(storage_area)).copied()
}

/// Return the byte count read by the official DPK parser for `word_equal`.
/// Area 6 block IDs 0 and 1 are compact relocation records, not complete
/// 48-bit memory values.
pub fn equal_template_bytes(storage_area: u8, block_id: i32) -> Option<usize> {
    match storage_area {
        0 | 5 => Some(4),
        1 | 3 | 11 => Some(6),
        2 | 4 | 7 | 8 => Some(2),
        6 if block_id == 0 => Some(4),
        6 if block_id == 1 => Some(2),
        6 => Some(6),
        _ => None,
    }
}

/// Expand one DPK ConfigBlock into the core-memory writes emitted by Cluster.
///
/// Literal blocks store consecutive items in `data`. Equal-word blocks store
/// one fixed-width DPK template and use `config_length` as the repeat count.
pub fn expand_config_block(block: &ConfigBlock) -> Result<Vec<MemoryWrite>, ConfigExpandError> {
    let layout = storage_area_layout(block.storage_area).ok_or(
        ConfigExpandError::UnsupportedStorageArea(block.storage_area),
    )?;
    let item_bytes = usize::from(layout.item_bits / 8);

    let (item_count, repeated) = if block.word_equal == 0 {
        let expected = block.config_length as usize;
        if block.data.len() != expected {
            return Err(ConfigExpandError::PayloadLengthMismatch {
                storage_area: block.storage_area,
                expected,
                actual: block.data.len(),
            });
        }
        if !expected.is_multiple_of(item_bytes) {
            return Err(ConfigExpandError::ConfigLengthNotAligned {
                storage_area: block.storage_area,
                config_length: block.config_length,
                item_bytes: item_bytes as u8,
            });
        }
        (expected / item_bytes, false)
    } else {
        let expected = if block.config_length == 0 {
            0
        } else {
            equal_template_bytes(block.storage_area, block.block_id).unwrap_or(0)
        };
        if expected == 0 && block.config_length != 0 {
            return Err(ConfigExpandError::UnsupportedStorageArea(
                block.storage_area,
            ));
        }
        if block.data.len() != expected {
            return Err(ConfigExpandError::PayloadLengthMismatch {
                storage_area: block.storage_area,
                expected,
                actual: block.data.len(),
            });
        }
        if expected < item_bytes && block.config_length != 0 {
            return Err(ConfigExpandError::RelocationRequired {
                storage_area: block.storage_area,
                block_id: block.block_id,
                template_bytes: expected,
                item_bytes,
            });
        }
        (block.config_length as usize, true)
    };

    let base = i64::from(layout.address_min) + i64::from(block.address);
    let mut writes = Vec::with_capacity(item_count);
    for index in 0..item_count {
        let index = index as i64;
        let address = match layout.address_order {
            AddressOrder::Ascending => base + index,
            AddressOrder::Descending => base - index,
        };
        if address < i64::from(layout.address_min) || address > i64::from(layout.address_max) {
            return Err(ConfigExpandError::AddressOutOfRange {
                storage_area: block.storage_area,
                address,
                min: layout.address_min,
                max: layout.address_max,
            });
        }

        let data_offset = if repeated {
            0
        } else {
            index as usize * item_bytes
        };
        let value = decode_little_endian(&block.data[data_offset..data_offset + item_bytes]);
        writes.push(MemoryWrite {
            address: address as u32,
            value,
        });
    }
    Ok(writes)
}

pub fn parse_hardware_config(bytes: &[u8]) -> Result<HardwareConfig, HardwareConfigError> {
    require(bytes, 0, FILE_HEADER_BYTES, "hardware config header")?;
    let block_count = read_u32(bytes, 0) as usize;
    let mut offset = FILE_HEADER_BYTES;
    let mut blocks = Vec::new();

    for block_index in 0..block_count {
        require(
            bytes,
            offset,
            BLOCK_HEADER_BYTES,
            "hardware config block header",
        )?;
        let storage_area = bytes[offset];
        let block_id = read_i32(bytes, offset + 1);
        let word_equal = bytes[offset + 5];
        let address = read_i32(bytes, offset + 6);
        let signed_length = read_i32(bytes, offset + 10);
        if signed_length < 0 {
            return Err(HardwareConfigError::NegativeConfigLength {
                block: block_index,
                value: signed_length,
            });
        }
        let config_length = signed_length as u32;
        offset += BLOCK_HEADER_BYTES;

        let payload_length = if config_length == 0 {
            0
        } else if word_equal == 0 {
            config_length as usize
        } else {
            equal_template_bytes(storage_area, block_id).ok_or(
                HardwareConfigError::UnsupportedEqualStorageArea {
                    block: block_index,
                    storage_area,
                },
            )?
        };
        require(
            bytes,
            offset,
            payload_length,
            "hardware config block payload",
        )?;
        let data = bytes[offset..offset + payload_length].to_vec();
        offset += payload_length;

        blocks.push(ConfigBlock {
            storage_area,
            block_id,
            word_equal,
            address,
            config_length,
            data,
        });
    }

    if offset != bytes.len() {
        return Err(HardwareConfigError::TrailingBytes(bytes.len() - offset));
    }
    Ok(HardwareConfig { blocks })
}

fn decode_little_endian(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .enumerate()
        .fold(0_u64, |value, (shift, byte)| {
            value | (u64::from(*byte) << (shift * 8))
        })
}

fn require(
    bytes: &[u8],
    offset: usize,
    length: usize,
    context: &'static str,
) -> Result<(), HardwareConfigError> {
    let have = bytes.len().saturating_sub(offset);
    if have < length {
        return Err(HardwareConfigError::TooShort {
            context,
            offset,
            need: length,
            have,
        });
    }
    Ok(())
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_i32(bytes: &[u8], offset: usize) -> i32 {
    i32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_i32(output: &mut Vec<u8>, value: i32) {
        output.extend_from_slice(&value.to_le_bytes());
    }

    fn push_block(
        output: &mut Vec<u8>,
        storage_area: u8,
        block_id: i32,
        word_equal: u8,
        address: i32,
        config_length: i32,
        data: &[u8],
    ) {
        output.push(storage_area);
        push_i32(output, block_id);
        output.push(word_equal);
        push_i32(output, address);
        push_i32(output, config_length);
        output.extend_from_slice(data);
    }

    #[test]
    fn parses_compact_and_literal_blocks() {
        let mut wire = 2_u32.to_le_bytes().to_vec();
        push_block(&mut wire, 8, 0, 1, 0, 16, &[0x34, 0x12]);
        push_block(&mut wire, 0, 7, 0, 32, 3, &[1, 2, 3]);

        let config = parse_hardware_config(&wire).unwrap();

        assert_eq!(config.blocks.len(), 2);
        assert_eq!(
            config.blocks[0],
            ConfigBlock {
                storage_area: 8,
                block_id: 0,
                word_equal: 1,
                address: 0,
                config_length: 16,
                data: vec![0x34, 0x12],
            }
        );
        assert_eq!(config.blocks[1].data, [1, 2, 3]);
        assert_eq!(config.stored_payload_bytes(), 5);
        assert_eq!(config.expanded_config_bytes(), 35);
        assert_eq!(
            config.blocks_by_storage_area(),
            BTreeMap::from([(0, 1), (8, 1)])
        );
    }

    #[test]
    fn rejects_truncation_and_unknown_equal_word_width() {
        let mut truncated = 1_u32.to_le_bytes().to_vec();
        push_block(&mut truncated, 8, 0, 1, 0, 16, &[0x34]);
        assert!(matches!(
            parse_hardware_config(&truncated),
            Err(HardwareConfigError::TooShort {
                context: "hardware config block payload",
                ..
            })
        ));

        let mut unsupported = 1_u32.to_le_bytes().to_vec();
        push_block(&mut unsupported, 9, 0, 1, 0, 1, &[]);
        assert!(matches!(
            parse_hardware_config(&unsupported),
            Err(HardwareConfigError::UnsupportedEqualStorageArea {
                storage_area: 9,
                ..
            })
        ));
    }

    #[test]
    fn matches_official_area_8_prefix_without_shifting_the_next_block() {
        let mut wire = 2_u32.to_le_bytes().to_vec();
        push_block(&mut wire, 8, 0, 1, 0, 16, &[0; 2]);
        push_block(&mut wire, 0, 0, 0, 0, 4, &[0xf0, 0x01, 0, 0]);

        let config = parse_hardware_config(&wire).unwrap();

        assert_eq!(config.blocks.len(), 2);
        assert_eq!(config.blocks[0].storage_area, 8);
        assert_eq!(config.blocks[0].data.len(), 2);
        assert_eq!(config.blocks[1].storage_area, 0);
        assert_eq!(config.blocks[1].data, [0xf0, 0x01, 0, 0]);
    }

    #[test]
    fn parses_area_6_relocation_template_widths_by_block_id() {
        let mut wire = 3_u32.to_le_bytes().to_vec();
        push_block(&mut wire, 6, 0, 1, 0, 1, &[1, 2, 3, 4]);
        push_block(&mut wire, 6, 1, 1, 0, 1, &[5, 6]);
        push_block(&mut wire, 6, 2, 1, 0, 1, &[7, 8, 9, 10, 11, 12]);

        let config = parse_hardware_config(&wire).unwrap();

        assert_eq!(config.blocks[0].data, [1, 2, 3, 4]);
        assert_eq!(config.blocks[1].data, [5, 6]);
        assert_eq!(config.blocks[2].data, [7, 8, 9, 10, 11, 12]);
    }

    #[test]
    fn expands_literal_equal_and_descending_blocks() {
        let area_0 = ConfigBlock {
            storage_area: 0,
            block_id: 0,
            word_equal: 0,
            address: 0,
            config_length: 8,
            data: vec![0xf0, 0x01, 0, 0, 0, 0, 0x20, 0],
        };
        assert_eq!(
            expand_config_block(&area_0).unwrap(),
            [
                MemoryWrite {
                    address: 0,
                    value: 0x1f0,
                },
                MemoryWrite {
                    address: 1,
                    value: 0x20_0000,
                },
            ]
        );

        let area_8 = ConfigBlock {
            storage_area: 8,
            block_id: 0,
            word_equal: 1,
            address: 0,
            config_length: 2,
            data: vec![0x34, 0x12],
        };
        assert_eq!(
            expand_config_block(&area_8).unwrap(),
            [
                MemoryWrite {
                    address: 2_048,
                    value: 0x1234,
                },
                MemoryWrite {
                    address: 2_049,
                    value: 0x1234,
                },
            ]
        );

        let area_3 = ConfigBlock {
            storage_area: 3,
            block_id: 0,
            word_equal: 0,
            address: 10,
            config_length: 12,
            data: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
        };
        assert_eq!(
            expand_config_block(&area_3).unwrap(),
            [
                MemoryWrite {
                    address: 65_546,
                    value: 0x0605_0403_0201,
                },
                MemoryWrite {
                    address: 65_545,
                    value: 0x0c0b_0a09_0807,
                },
            ]
        );
    }

    #[test]
    fn rejects_misaligned_or_out_of_range_expansion() {
        let misaligned = ConfigBlock {
            storage_area: 0,
            block_id: 0,
            word_equal: 0,
            address: 0,
            config_length: 3,
            data: vec![0; 3],
        };
        assert!(matches!(
            expand_config_block(&misaligned),
            Err(ConfigExpandError::ConfigLengthNotAligned { .. })
        ));

        let out_of_range = ConfigBlock {
            storage_area: 0,
            block_id: 0,
            word_equal: 1,
            address: 31,
            config_length: 2,
            data: vec![0; 4],
        };
        assert!(matches!(
            expand_config_block(&out_of_range),
            Err(ConfigExpandError::AddressOutOfRange { address: 32, .. })
        ));

        let relocation = ConfigBlock {
            storage_area: 6,
            block_id: 1,
            word_equal: 1,
            address: 0,
            config_length: 1,
            data: vec![0; 2],
        };
        assert!(matches!(
            expand_config_block(&relocation),
            Err(ConfigExpandError::RelocationRequired {
                storage_area: 6,
                block_id: 1,
                ..
            })
        ));
    }

    #[test]
    fn rejects_trailing_bytes() {
        let wire = [0_u32.to_le_bytes().as_slice(), &[0xff]].concat();
        assert_eq!(
            parse_hardware_config(&wire),
            Err(HardwareConfigError::TrailingBytes(1))
        );
    }
}

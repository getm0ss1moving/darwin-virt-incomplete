use std::error::Error;
use std::fmt;

const EDGE_LANE_COUNT: i32 = 24;
const ROUTE_DISTANCE_MAX: u32 = 0x0f;
const AXON_INDEX_MAX: u16 = 0x7fff;
const SPIKE_TYPE_MAX: u16 = 0x0fff;
const WRITE_ADDRESS_MAX: u32 = 0x1ffff;
const WRITE_DATA_MAX: u64 = 0xffff_ffff_ffff;
const READ_ADDRESS_MAX: u32 = 0x1ffff;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Coordinate {
    pub x: i32,
    pub y: i32,
}

impl Coordinate {
    pub const fn new(x: i32, y: i32) -> Self {
        Self { x, y }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum InputFlitPackageType {
    Spike = 0,
    Write = 1,
    Read = 2,
    Flow = 3,
    ShortSpike = 4,
    RemoteSpike = 5,
    ShortRemoteSpike = 6,
    FlowAck = 7,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum OutputFlitPackageType {
    Spike = 0,
    Write = 1,
    Read = 2,
    Flow = 3,
    ShortSpike = 4,
    RemoteSpike = 5,
    ShortRemoteSpike = 6,
    FlowAck = 7,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FlitEncodeError {
    InvalidEdgeLane(i32),
    OutputTargetInsideRegion {
        target: Coordinate,
        region_min: Coordinate,
        region_max: Coordinate,
    },
    FieldOutOfRange {
        field: &'static str,
        value: u64,
        max: u64,
    },
}

impl fmt::Display for FlitEncodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEdgeLane(value) => {
                write!(
                    formatter,
                    "edge lane coordinate must be non-negative, got {value}"
                )
            }
            Self::OutputTargetInsideRegion {
                target,
                region_min,
                region_max,
            } => write!(
                formatter,
                "output target ({},{}) is inside allocated region ({},{})..({},{})",
                target.x, target.y, region_min.x, region_min.y, region_max.x, region_max.y,
            ),
            Self::FieldOutOfRange { field, value, max } => {
                write!(formatter, "{field} value {value} exceeds {max}")
            }
        }
    }
}

impl Error for FlitEncodeError {}

fn checked_distance(lhs: i32, rhs: i32, field: &'static str) -> Result<u32, FlitEncodeError> {
    let distance = (i64::from(lhs) - i64::from(rhs)).unsigned_abs();
    if distance > u64::from(ROUTE_DISTANCE_MAX) {
        return Err(FlitEncodeError::FieldOutOfRange {
            field,
            value: distance,
            max: u64::from(ROUTE_DISTANCE_MAX),
        });
    }
    Ok(distance as u32)
}

fn checked_field(field: &'static str, value: u16, max: u16) -> Result<u32, FlitEncodeError> {
    if value > max {
        return Err(FlitEncodeError::FieldOutOfRange {
            field,
            value: u64::from(value),
            max: u64::from(max),
        });
    }
    Ok(u32::from(value))
}

/// Encode the 32-bit header used by Cluster for an input flit.
///
/// The four coordinates correspond to the arguments of the official
/// `GenInFlitHead` routine: source, target, allocated-region minimum, and
/// allocated-region maximum. Route and source-to-target distances are four-bit
/// fields; callers must segment or reject routes that do not fit.
pub fn gen_input_flit_header(
    package_type: InputFlitPackageType,
    source: Coordinate,
    target: Coordinate,
    region_min: Coordinate,
    region_max: Coordinate,
) -> Result<u32, FlitEncodeError> {
    let (start, lane_coordinate) = if source.x < region_min.x {
        (Coordinate::new(region_min.x, source.y), source.y)
    } else if source.y < region_min.y {
        (Coordinate::new(source.x, region_min.y), source.x)
    } else if source.x > region_max.x {
        (Coordinate::new(region_max.x, source.y), source.y)
    } else if source.y > region_max.y {
        (Coordinate::new(source.x, region_max.y), source.x)
    } else if source.x < target.x {
        (Coordinate::new(region_min.x, source.y), source.y)
    } else if source.y < target.y {
        (Coordinate::new(source.x, region_min.y), source.x)
    } else if source.x > target.x {
        (Coordinate::new(region_max.x, source.y), source.y)
    } else if source.y > target.y {
        (Coordinate::new(source.x, region_max.y), source.x)
    } else {
        (source, source.x)
    };

    if lane_coordinate < 0 {
        return Err(FlitEncodeError::InvalidEdgeLane(lane_coordinate));
    }
    let edge_lane = (lane_coordinate % EDGE_LANE_COUNT) as u32;

    let source_direction_x = u32::from(target.x < source.x);
    let source_direction_y = u32::from(target.y < source.y);
    let source_distance_x = checked_distance(target.x, source.x, "source_distance_x")?;
    let source_distance_y = checked_distance(target.y, source.y, "source_distance_y")?;
    let route_distance_x = checked_distance(target.x, start.x, "route_distance_x")?;
    let route_distance_y = checked_distance(target.y, start.y, "route_distance_y")?;

    let first_direction = if target.x > start.x {
        1
    } else if target.x < start.x {
        3
    } else if target.y > start.y {
        4
    } else if target.y < start.y {
        2
    } else {
        0
    };

    let mut header = 2_u32;
    header = (header << 5) | edge_lane;
    header = (header << 3) | package_type as u32;
    header = (header << 3) | first_direction;
    header = (header << 1) | source_direction_x;
    header = (header << 4) | route_distance_x;
    header = (header << 1) | source_direction_y;
    header = (header << 4) | route_distance_y;
    header = (header << 4) | source_distance_x;
    header = (header << 4) | source_distance_y;
    Ok(header << 1)
}

/// Encode one input spike as the two 32-bit flits consumed by Darwin.
pub fn gen_spike_input_flits(
    source: Coordinate,
    target: Coordinate,
    region_min: Coordinate,
    region_max: Coordinate,
    axon_index: u16,
    spike_type: u16,
) -> Result<[u32; 2], FlitEncodeError> {
    let header = gen_input_flit_header(
        InputFlitPackageType::Spike,
        source,
        target,
        region_min,
        region_max,
    )?;
    let axon_index = checked_field("axon_index", axon_index, AXON_INDEX_MAX)?;
    let spike_type = checked_field("spike_type", spike_type, SPIKE_TYPE_MAX)?;

    let body = ((((1_u32 << 15) | axon_index) << 12) | spike_type) << 3;
    Ok([header, body])
}

/// Encode the 32-bit header emitted towards a DMA port.
///
/// This is the output-side counterpart of `gen_input_flit_header` and matches
/// the official `GenOutFlitHead` routine. `source` is the core that emits the
/// packet. `target` is either an edge-router core just outside the allocated
/// model region or an off-chip coordinate just outside the physical array.
pub fn gen_output_flit_header(
    package_type: OutputFlitPackageType,
    source: Coordinate,
    target: Coordinate,
    region_min: Coordinate,
    region_max: Coordinate,
) -> Result<u32, FlitEncodeError> {
    let chip_max = EDGE_LANE_COUNT - 1;
    let (end, lane_coordinate) = if target.x < 0 {
        (Coordinate::new(-1, target.y), target.y)
    } else if target.y < 0 {
        (Coordinate::new(target.x, -1), target.x)
    } else if target.x > chip_max {
        (Coordinate::new(chip_max + 1, target.y), target.y)
    } else if target.y > chip_max {
        (Coordinate::new(target.x, chip_max + 1), target.x)
    } else if target.x < region_min.x {
        (Coordinate::new(region_min.x - 1, target.y), target.y)
    } else if target.y < region_min.y {
        (Coordinate::new(target.x, region_min.y - 1), target.x)
    } else if target.x > region_max.x {
        (Coordinate::new(region_max.x + 1, target.y), target.y)
    } else if target.y > region_max.y {
        (Coordinate::new(target.x, region_max.y + 1), target.x)
    } else {
        return Err(FlitEncodeError::OutputTargetInsideRegion {
            target,
            region_min,
            region_max,
        });
    };

    if lane_coordinate < 0 {
        return Err(FlitEncodeError::InvalidEdgeLane(lane_coordinate));
    }
    let edge_lane = (lane_coordinate % EDGE_LANE_COUNT) as u32;

    let source_direction_x = u32::from(target.x < source.x);
    let source_direction_y = u32::from(target.y < source.y);
    let source_distance_x = checked_distance(target.x, source.x, "source_distance_x")?;
    let source_distance_y = checked_distance(target.y, source.y, "source_distance_y")?;
    let route_distance_x = checked_distance(target.x, end.x, "route_distance_x")?;
    let route_distance_y = checked_distance(target.y, end.y, "route_distance_y")?;

    let first_direction = if target.x > end.x {
        1
    } else if target.x < end.x {
        3
    } else if target.y > end.y {
        4
    } else if target.y < end.y {
        2
    } else {
        0
    };

    let mut header = 2_u32;
    header = (header << 5) | edge_lane;
    header = (header << 3) | package_type as u32;
    header = (header << 3) | first_direction;
    header = (header << 1) | source_direction_x;
    header = (header << 4) | route_distance_x;
    header = (header << 1) | source_direction_y;
    header = (header << 4) | route_distance_y;
    header = (header << 4) | source_distance_x;
    header = (header << 4) | source_distance_y;
    header <<= 1;
    if package_type == OutputFlitPackageType::Write {
        header |= 1;
    }
    Ok(header)
}

/// Encode one output spike as the two 32-bit flits returned by Darwin.
pub fn gen_spike_output_flits(
    source: Coordinate,
    target: Coordinate,
    region_min: Coordinate,
    region_max: Coordinate,
    dendrite_index: u16,
    spike_type: u16,
) -> Result<[u32; 2], FlitEncodeError> {
    let header = gen_output_flit_header(
        OutputFlitPackageType::Spike,
        source,
        target,
        region_min,
        region_max,
    )?;
    let dendrite_index = checked_field("dendrite_index", dendrite_index, AXON_INDEX_MAX)?;
    let spike_type = checked_field("spike_type", spike_type, SPIKE_TYPE_MAX)?;
    let body = ((((1_u32 << 15) | dendrite_index) << 12) | spike_type) << 3;
    Ok([header, body])
}

/// Encode one Cluster-compatible 48-bit core-memory write package.
///
/// `write_input_prefix` is the 64-bit header/body0 value generated for the
/// target core. The returned words match the official `GenWriteInFlitPkg`
/// output before any host/network byte-order conversion.
pub fn gen_write_input_flits(
    write_input_prefix: u64,
    address: u32,
    data: u64,
) -> Result<[u32; 4], FlitEncodeError> {
    if address > WRITE_ADDRESS_MAX {
        return Err(FlitEncodeError::FieldOutOfRange {
            field: "write_address",
            value: u64::from(address),
            max: u64::from(WRITE_ADDRESS_MAX),
        });
    }
    if data > WRITE_DATA_MAX {
        return Err(FlitEncodeError::FieldOutOfRange {
            field: "write_data",
            value: data,
            max: WRITE_DATA_MAX,
        });
    }

    let data_high = ((data >> 24) & 0x00ff_ffff) as u32;
    let data_low = (data & 0x00ff_ffff) as u32;
    Ok([
        write_input_prefix as u32,
        ((write_input_prefix >> 32) as u32) | (address << 3),
        data_high << 3,
        ((1_u32 << 27) | data_low) << 3,
    ])
}

/// Encode one Cluster-compatible core-memory read package.
///
/// `read_input_header` is generated with [`gen_input_flit_header`] and the
/// [`InputFlitPackageType::Read`] package type. Darwin uses the same 17-bit
/// core-memory address field as write packages, but a read consists of only a
/// header and one final body flit.
pub fn gen_read_input_flits(
    read_input_header: u32,
    address: u32,
) -> Result<[u32; 2], FlitEncodeError> {
    if address > READ_ADDRESS_MAX {
        return Err(FlitEncodeError::FieldOutOfRange {
            field: "read_address",
            value: u64::from(address),
            max: u64::from(READ_ADDRESS_MAX),
        });
    }

    Ok([read_input_header, ((1_u32 << 27) | address) << 3])
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGION_MIN: Coordinate = Coordinate::new(4, 1);
    const REGION_MAX: Coordinate = Coordinate::new(16, 9);

    #[test]
    fn matches_official_first_data_spike_fixture() {
        let flits = gen_spike_input_flits(
            Coordinate::new(4, 0),
            Coordinate::new(4, 2),
            REGION_MIN,
            REGION_MAX,
            1,
            0,
        )
        .unwrap();

        assert_eq!(flits, [0x8820_0204, 0x4000_8000]);
    }

    #[test]
    fn matches_official_control_spike_fixture() {
        let flits = gen_spike_input_flits(
            Coordinate::new(16, 0),
            Coordinate::new(16, 1),
            REGION_MIN,
            REGION_MAX,
            1,
            0,
        )
        .unwrap();

        assert_eq!(flits, [0xa000_0002, 0x4000_8000]);
    }

    #[test]
    fn matches_official_bottom_edge_dvs_fixture() {
        let flits = gen_spike_input_flits(
            Coordinate::new(9, 24),
            Coordinate::new(9, 13),
            Coordinate::new(0, 11),
            Coordinate::new(13, 23),
            7,
            0,
        )
        .unwrap();

        assert_eq!(flits, [0x9210_3416, 0x4003_8000]);
    }

    #[test]
    fn matches_official_top_edge_output_spike_fixture() {
        let flits = gen_spike_output_flits(
            Coordinate::new(16, 0),
            Coordinate::new(16, -1),
            REGION_MIN,
            REGION_MAX,
            0,
            0,
        )
        .unwrap();

        assert_eq!(flits, [0xa000_2002, 0x4000_0000]);
    }

    #[test]
    fn matches_official_dvs_bottom_output_spike_fixture() {
        let flits = gen_spike_output_flits(
            Coordinate::new(9, 22),
            Coordinate::new(9, 24),
            Coordinate::new(0, 11),
            Coordinate::new(13, 23),
            16,
            0,
        )
        .unwrap();

        assert_eq!(flits, [0x9200_0004, 0x4008_0000]);
    }

    #[test]
    fn matches_observed_bottom_edge_router_output_fixture() {
        let flits = gen_spike_output_flits(
            Coordinate::new(12, 14),
            Coordinate::new(12, 23),
            Coordinate::new(0, 14),
            Coordinate::new(12, 22),
            0,
            0,
        )
        .unwrap();

        assert_eq!(flits, [0x9800_0012, 0x4000_0000]);
    }

    #[test]
    fn encodes_lane_route_and_axon_fields() {
        let x_neighbor = gen_spike_input_flits(
            Coordinate::new(5, 0),
            Coordinate::new(5, 2),
            REGION_MIN,
            REGION_MAX,
            32,
            0,
        )
        .unwrap();
        let longer_y_route = gen_spike_input_flits(
            Coordinate::new(4, 0),
            Coordinate::new(4, 4),
            REGION_MIN,
            REGION_MAX,
            1,
            0,
        )
        .unwrap();

        assert_eq!(x_neighbor, [0x8a20_0204, 0x4010_0000]);
        assert_eq!(longer_y_route[0], 0x8820_0608);
    }

    #[test]
    fn rejects_values_that_would_overlap_packed_fields() {
        let route_error = gen_spike_input_flits(
            Coordinate::new(0, 0),
            Coordinate::new(16, 0),
            Coordinate::new(0, 0),
            REGION_MAX,
            1,
            0,
        )
        .unwrap_err();
        let axon_error = gen_spike_input_flits(
            Coordinate::new(4, 0),
            Coordinate::new(4, 2),
            REGION_MIN,
            REGION_MAX,
            0x8000,
            0,
        )
        .unwrap_err();

        assert!(matches!(
            route_error,
            FlitEncodeError::FieldOutOfRange {
                field: "source_distance_x",
                ..
            }
        ));
        assert!(matches!(
            axon_error,
            FlitEncodeError::FieldOutOfRange {
                field: "axon_index",
                ..
            }
        ));
    }

    #[test]
    fn matches_official_deploy_write_fixtures() {
        let prefix = 0x0000_0000_8860_0204;

        assert_eq!(
            gen_write_input_flits(prefix, 0, 0x1f0).unwrap(),
            [0x8860_0204, 0, 0, 0x4000_0f80]
        );
        assert_eq!(
            gen_write_input_flits(prefix, 1, 0x20_0000).unwrap(),
            [0x8860_0204, 8, 0, 0x4100_0000]
        );
    }

    #[test]
    fn matches_official_inference_read_fixtures() {
        let header = gen_input_flit_header(
            InputFlitPackageType::Read,
            Coordinate::new(8, 0),
            Coordinate::new(8, 2),
            REGION_MIN,
            REGION_MAX,
        )
        .unwrap();

        assert_eq!(header, 0x90a0_0204);
        assert_eq!(
            gen_read_input_flits(header, 8_192).unwrap(),
            [0x90a0_0204, 0x4001_0000]
        );
        assert_eq!(
            gen_read_input_flits(header, 8_223).unwrap(),
            [0x90a0_0204, 0x4001_00f8]
        );
    }

    #[test]
    fn rejects_write_fields_that_overlap_the_wire_layout() {
        assert!(matches!(
            gen_write_input_flits(0, WRITE_ADDRESS_MAX + 1, 0),
            Err(FlitEncodeError::FieldOutOfRange {
                field: "write_address",
                ..
            })
        ));
        assert!(matches!(
            gen_write_input_flits(0, 0, WRITE_DATA_MAX + 1),
            Err(FlitEncodeError::FieldOutOfRange {
                field: "write_data",
                ..
            })
        ));
        assert!(matches!(
            gen_read_input_flits(0, READ_ADDRESS_MAX + 1),
            Err(FlitEncodeError::FieldOutOfRange {
                field: "read_address",
                ..
            })
        ));
    }
}

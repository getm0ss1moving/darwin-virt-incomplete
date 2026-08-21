use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use serde::Deserialize;

use crate::{invalid_data, invalid_input, Result};

pub const DARWIN3_GRID_WIDTH: u8 = 24;
pub const DARWIN3_GRID_HEIGHT: u8 = 24;
pub const DARWIN3_ALLOCATABLE_CORES: usize = 575;
const MAX_TASK_ID: u32 = 0x1fff;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CoreCoordinate {
    pub x: u8,
    pub y: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelFootprint {
    width: u8,
    height: u8,
    used: BTreeSet<CoreCoordinate>,
}

#[derive(Debug, Deserialize)]
#[allow(non_snake_case)]
struct NeuromorphicGrid {
    DimensionX: usize,
    DimensionY: usize,
    CoreUsageList: Vec<u8>,
}

impl ModelFootprint {
    pub fn load(path: &Path) -> Result<Self> {
        let grid: NeuromorphicGrid = serde_json::from_slice(&fs::read(path)?)?;
        let expected = grid
            .DimensionX
            .checked_mul(grid.DimensionY)
            .ok_or_else(|| invalid_data("neuromorphic grid area overflows usize"))?;
        if grid.CoreUsageList.len() != expected {
            return Err(invalid_data(format!(
                "CoreUsageList has {} entries, expected {expected} for {}x{} grid",
                grid.CoreUsageList.len(),
                grid.DimensionX,
                grid.DimensionY
            )));
        }
        let width = u8::try_from(grid.DimensionX)
            .map_err(|_| invalid_data("neuromorphic grid width exceeds 255"))?;
        let height = u8::try_from(grid.DimensionY)
            .map_err(|_| invalid_data("neuromorphic grid height exceeds 255"))?;
        if width == 0 || height == 0 {
            return Err(invalid_data(
                "neuromorphic grid dimensions must be positive",
            ));
        }
        let mut used = BTreeSet::new();
        for (index, value) in grid.CoreUsageList.into_iter().enumerate() {
            if value > 1 {
                return Err(invalid_data(format!(
                    "CoreUsageList entry {index} is {value}, expected 0 or 1"
                )));
            }
            if value == 1 {
                used.insert(CoreCoordinate {
                    x: u8::try_from(index % usize::from(width))
                        .expect("logical X is bounded by u8 width"),
                    y: u8::try_from(index / usize::from(width))
                        .expect("logical Y is bounded by u8 height"),
                });
            }
        }
        if used.is_empty() {
            return Err(invalid_data("CoreUsageList has no active cores"));
        }
        Ok(Self {
            width,
            height,
            used,
        })
    }

    pub fn full_rectangle(width: u8, height: u8) -> Result<Self> {
        if width == 0 || height == 0 {
            return Err(invalid_input("footprint dimensions must be positive"));
        }
        let used = (0..height)
            .flat_map(|y| (0..width).map(move |x| CoreCoordinate { x, y }))
            .collect();
        Ok(Self {
            width,
            height,
            used,
        })
    }

    pub fn width(&self) -> u8 {
        self.width
    }

    pub fn height(&self) -> u8 {
        self.height
    }

    pub fn used_core_count(&self) -> usize {
        self.used.len()
    }

    pub fn used_cores(&self) -> impl Iterator<Item = CoreCoordinate> + '_ {
        self.used.iter().copied()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlacementPolicy {
    FirstFit,
    BestFit,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PlacementBoundary {
    #[default]
    Any,
    Top,
    Right,
    Bottom,
    Left,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Allocation {
    pub task_id: u32,
    pub offset: [u8; 2],
    pub cores: Vec<CoreCoordinate>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResourceStats {
    pub total_cores: usize,
    pub used_cores: usize,
    pub free_cores: usize,
    pub task_count: usize,
}

pub struct CoreLedger {
    owners: Vec<Option<u32>>,
    allocations: BTreeMap<u32, Allocation>,
}

impl Default for CoreLedger {
    fn default() -> Self {
        Self::darwin3()
    }
}

impl CoreLedger {
    pub fn darwin3() -> Self {
        Self {
            owners: vec![None; usize::from(DARWIN3_GRID_WIDTH) * usize::from(DARWIN3_GRID_HEIGHT)],
            allocations: BTreeMap::new(),
        }
    }

    pub fn allocate(
        &mut self,
        task_id: u32,
        footprint: &ModelFootprint,
        policy: PlacementPolicy,
    ) -> Result<Allocation> {
        self.allocate_at_boundary(task_id, footprint, policy, PlacementBoundary::Any)
    }

    pub fn allocate_at_boundary(
        &mut self,
        task_id: u32,
        footprint: &ModelFootprint,
        policy: PlacementPolicy,
        boundary: PlacementBoundary,
    ) -> Result<Allocation> {
        self.validate_new_task(task_id)?;
        let mut candidates = Vec::new();
        let max_x = DARWIN3_GRID_WIDTH
            .checked_sub(footprint.width)
            .ok_or_else(|| invalid_input("model footprint is wider than the Darwin3 grid"))?;
        let max_y = DARWIN3_GRID_HEIGHT
            .checked_sub(footprint.height)
            .ok_or_else(|| invalid_input("model footprint is taller than the Darwin3 grid"))?;
        for y in 0..=max_y {
            for x in 0..=max_x {
                let offset = [x, y];
                if !placement_matches_boundary(footprint, offset, boundary) {
                    continue;
                }
                if let Ok(cores) = self.placement_cores(footprint, offset) {
                    if policy == PlacementPolicy::FirstFit {
                        return self.commit(task_id, offset, cores);
                    }
                    candidates.push((self.overlap_score(footprint, offset, &cores), offset, cores));
                }
            }
        }
        let (_, offset, cores) = candidates
            .into_iter()
            .max_by(|left, right| {
                left.0
                    .cmp(&right.0)
                    .then_with(|| right.1[1].cmp(&left.1[1]))
                    .then_with(|| right.1[0].cmp(&left.1[0]))
            })
            .ok_or_else(|| {
                invalid_input(format!(
                    "no legal {:?}-boundary placement for {}x{} footprint with {} active cores",
                    boundary,
                    footprint.width,
                    footprint.height,
                    footprint.used.len()
                ))
            })?;
        self.commit(task_id, offset, cores)
    }

    pub fn reserve_explicit(
        &mut self,
        task_id: u32,
        footprint: &ModelFootprint,
        offset: [u8; 2],
    ) -> Result<Allocation> {
        self.reserve_explicit_at_boundary(task_id, footprint, offset, PlacementBoundary::Any)
    }

    pub fn reserve_explicit_at_boundary(
        &mut self,
        task_id: u32,
        footprint: &ModelFootprint,
        offset: [u8; 2],
        boundary: PlacementBoundary,
    ) -> Result<Allocation> {
        self.validate_new_task(task_id)?;
        if !placement_matches_boundary(footprint, offset, boundary) {
            return Err(invalid_input(format!(
                "footprint {}x{} at ({},{}) does not reach the {:?} DMA boundary",
                footprint.width, footprint.height, offset[0], offset[1], boundary
            )));
        }
        let cores = self.placement_cores(footprint, offset)?;
        self.commit(task_id, offset, cores)
    }

    pub fn release(&mut self, task_id: u32) -> Result<Allocation> {
        let allocation = self
            .allocations
            .get(&task_id)
            .cloned()
            .ok_or_else(|| invalid_input(format!("task {task_id} has no core allocation")))?;
        for coordinate in &allocation.cores {
            if self.owners[core_index(*coordinate)] != Some(task_id) {
                return Err(invalid_data(format!(
                    "core ({},{}) ownership ledger is inconsistent for task {task_id}",
                    coordinate.x, coordinate.y
                )));
            }
        }
        self.allocations.remove(&task_id);
        for coordinate in &allocation.cores {
            let slot = &mut self.owners[core_index(*coordinate)];
            *slot = None;
        }
        Ok(allocation)
    }

    pub fn allocation(&self, task_id: u32) -> Option<&Allocation> {
        self.allocations.get(&task_id)
    }

    pub fn owner_at(&self, coordinate: CoreCoordinate) -> Option<u32> {
        if coordinate.x >= DARWIN3_GRID_WIDTH || coordinate.y >= DARWIN3_GRID_HEIGHT {
            return None;
        }
        self.owners[core_index(coordinate)]
    }

    pub fn stats(&self) -> ResourceStats {
        let used_cores = self.owners.iter().filter(|owner| owner.is_some()).count();
        ResourceStats {
            total_cores: DARWIN3_ALLOCATABLE_CORES,
            used_cores,
            free_cores: DARWIN3_ALLOCATABLE_CORES - used_cores,
            task_count: self.allocations.len(),
        }
    }

    fn validate_new_task(&self, task_id: u32) -> Result<()> {
        if task_id == 0 || task_id > MAX_TASK_ID {
            return Err(invalid_input(format!(
                "task ID {task_id} is outside 1..={MAX_TASK_ID}"
            )));
        }
        if self.allocations.contains_key(&task_id) {
            return Err(invalid_input(format!(
                "task {task_id} already has a core allocation"
            )));
        }
        Ok(())
    }

    fn placement_cores(
        &self,
        footprint: &ModelFootprint,
        offset: [u8; 2],
    ) -> Result<Vec<CoreCoordinate>> {
        if usize::from(offset[0]) + usize::from(footprint.width) > usize::from(DARWIN3_GRID_WIDTH)
            || usize::from(offset[1]) + usize::from(footprint.height)
                > usize::from(DARWIN3_GRID_HEIGHT)
        {
            return Err(invalid_input(format!(
                "footprint {}x{} at ({},{}) exceeds the 24x24 grid",
                footprint.width, footprint.height, offset[0], offset[1]
            )));
        }
        let mut cores = Vec::with_capacity(footprint.used.len());
        for logical in &footprint.used {
            let physical = CoreCoordinate {
                x: offset[0] + logical.x,
                y: offset[1] + logical.y,
            };
            if physical == (CoreCoordinate { x: 0, y: 0 }) {
                return Err(invalid_input(format!(
                    "active core ({},{}) is the reserved Darwin3 system core",
                    physical.x, physical.y
                )));
            }
            if is_big_core_x(logical.x) != is_big_core_x(physical.x) {
                return Err(invalid_input(format!(
                    "placement changes logical core ({},{}) between Darwin big/small core types",
                    logical.x, logical.y
                )));
            }
            if let Some(owner) = self.owner_at(physical) {
                return Err(invalid_input(format!(
                    "core ({},{}) is already owned by task {owner}",
                    physical.x, physical.y
                )));
            }
            cores.push(physical);
        }
        Ok(cores)
    }

    fn overlap_score(
        &self,
        footprint: &ModelFootprint,
        offset: [u8; 2],
        cores: &[CoreCoordinate],
    ) -> usize {
        let active = cores.iter().copied().collect::<BTreeSet<_>>();
        (offset[1]..offset[1] + footprint.height)
            .flat_map(|y| {
                (offset[0]..offset[0] + footprint.width).map(move |x| CoreCoordinate { x, y })
            })
            .filter(|coordinate| {
                !active.contains(coordinate) && self.owner_at(*coordinate).is_some()
            })
            .count()
    }

    fn commit(
        &mut self,
        task_id: u32,
        offset: [u8; 2],
        cores: Vec<CoreCoordinate>,
    ) -> Result<Allocation> {
        let allocation = Allocation {
            task_id,
            offset,
            cores,
        };
        for coordinate in &allocation.cores {
            self.owners[core_index(*coordinate)] = Some(task_id);
        }
        self.allocations.insert(task_id, allocation.clone());
        Ok(allocation)
    }
}

fn placement_matches_boundary(
    footprint: &ModelFootprint,
    offset: [u8; 2],
    boundary: PlacementBoundary,
) -> bool {
    match boundary {
        PlacementBoundary::Any => true,
        PlacementBoundary::Top => offset[1] <= 1,
        PlacementBoundary::Left => offset[0] <= 1,
        PlacementBoundary::Bottom => {
            usize::from(offset[1]) + usize::from(footprint.height)
                >= usize::from(DARWIN3_GRID_HEIGHT - 1)
        }
        PlacementBoundary::Right => {
            usize::from(offset[0]) + usize::from(footprint.width)
                >= usize::from(DARWIN3_GRID_WIDTH - 1)
        }
    }
}

fn core_index(coordinate: CoreCoordinate) -> usize {
    usize::from(coordinate.y) * usize::from(DARWIN3_GRID_WIDTH) + usize::from(coordinate.x)
}

fn is_big_core_x(x: u8) -> bool {
    matches!(x % 4, 0 | 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sparse(used: &[(u8, u8)]) -> ModelFootprint {
        ModelFootprint {
            width: 4,
            height: 2,
            used: used
                .iter()
                .map(|(x, y)| CoreCoordinate { x: *x, y: *y })
                .collect(),
        }
    }

    #[test]
    fn darwin3_ledger_reports_all_non_system_cores() {
        let ledger = CoreLedger::darwin3();
        assert_eq!(
            ledger.stats(),
            ResourceStats {
                total_cores: 575,
                used_cores: 0,
                free_cores: 575,
                task_count: 0,
            }
        );
    }

    #[test]
    fn sparse_masks_can_share_overlapping_declared_rectangles() {
        let mut ledger = CoreLedger::darwin3();
        ledger
            .reserve_explicit(1, &sparse(&[(0, 0)]), [4, 4])
            .unwrap();
        ledger
            .reserve_explicit(2, &sparse(&[(1, 0)]), [4, 4])
            .unwrap();

        assert_eq!(ledger.stats().used_cores, 2);
        assert_eq!(ledger.owner_at(CoreCoordinate { x: 4, y: 4 }), Some(1));
        assert_eq!(ledger.owner_at(CoreCoordinate { x: 5, y: 4 }), Some(2));
    }

    #[test]
    fn rejects_reserved_wrong_type_and_colliding_cores_atomically() {
        let mut ledger = CoreLedger::darwin3();
        let footprint = sparse(&[(0, 0), (2, 0)]);
        assert!(ledger.reserve_explicit(1, &footprint, [0, 0]).is_err());
        assert!(ledger.reserve_explicit(1, &footprint, [2, 1]).is_err());
        assert_eq!(ledger.stats().used_cores, 0);

        let right_edge = ledger.reserve_explicit(1, &footprint, [20, 1]).unwrap();
        assert_eq!(right_edge.cores[1], CoreCoordinate { x: 22, y: 1 });
        ledger.release(1).unwrap();

        ledger.reserve_explicit(1, &footprint, [4, 1]).unwrap();
        assert!(ledger.reserve_explicit(2, &footprint, [4, 1]).is_err());
        assert_eq!(ledger.stats().used_cores, 2);
    }

    #[test]
    fn release_returns_every_owned_core() {
        let mut ledger = CoreLedger::darwin3();
        let allocation = ledger
            .allocate(7, &sparse(&[(0, 0), (3, 1)]), PlacementPolicy::FirstFit)
            .unwrap();
        assert_eq!(allocation.offset, [4, 0]);
        assert_eq!(ledger.stats().used_cores, 2);
        assert_eq!(ledger.release(7).unwrap(), allocation);
        assert_eq!(ledger.stats().used_cores, 0);
        assert!(ledger.release(7).is_err());
    }

    #[test]
    fn best_fit_prefers_interlocking_sparse_rectangles() {
        let mut ledger = CoreLedger::darwin3();
        ledger
            .reserve_explicit(1, &sparse(&[(0, 0)]), [4, 4])
            .unwrap();
        let allocation = ledger
            .allocate(2, &sparse(&[(1, 0)]), PlacementPolicy::BestFit)
            .unwrap();

        assert_eq!(allocation.offset, [3, 3]);
        assert_eq!(ledger.stats().used_cores, 2);
    }

    #[test]
    fn dma_boundary_constraints_cover_direct_and_edge_router_paths() {
        let footprint = sparse(&[(0, 0), (1, 0)]);
        let mut ledger = CoreLedger::darwin3();

        let top = ledger
            .allocate_at_boundary(
                1,
                &footprint,
                PlacementPolicy::FirstFit,
                PlacementBoundary::Top,
            )
            .unwrap();
        let bottom = ledger
            .allocate_at_boundary(
                2,
                &footprint,
                PlacementPolicy::FirstFit,
                PlacementBoundary::Bottom,
            )
            .unwrap();
        let right = ledger
            .allocate_at_boundary(
                3,
                &footprint,
                PlacementPolicy::FirstFit,
                PlacementBoundary::Right,
            )
            .unwrap();
        let left = ledger
            .allocate_at_boundary(
                4,
                &footprint,
                PlacementPolicy::FirstFit,
                PlacementBoundary::Left,
            )
            .unwrap();

        assert_eq!(top.offset, [4, 0]);
        assert_eq!(bottom.offset, [0, 21]);
        assert_eq!(right.offset, [20, 0]);
        assert_eq!(left.offset, [0, 1]);
        assert!(ledger
            .reserve_explicit_at_boundary(5, &footprint, [4, 2], PlacementBoundary::Top)
            .is_err());
    }

    #[test]
    fn exact_masks_remain_disjoint_at_two_four_and_eight_task_residency() {
        for resident_count in [2_u32, 4, 8] {
            let mut ledger = CoreLedger::darwin3();
            let footprint = sparse(&[(0, 0), (2, 0)]);
            let mut expected = BTreeMap::new();

            for task_id in 1..=resident_count {
                let allocation = ledger
                    .allocate(task_id, &footprint, PlacementPolicy::BestFit)
                    .unwrap();
                for core in &allocation.cores {
                    assert_eq!(ledger.owner_at(*core), Some(task_id));
                    assert!(expected.insert(*core, task_id).is_none());
                }
            }

            assert_eq!(ledger.stats().task_count, resident_count as usize);
            assert_eq!(ledger.stats().used_cores, resident_count as usize * 2);
            assert_eq!(expected.len(), resident_count as usize * 2);
            for (core, owner) in expected {
                assert_eq!(ledger.owner_at(core), Some(owner));
            }
        }
    }

    #[test]
    fn right_edge_keeps_x22_x23_core_classes_and_rejects_cross_class_offsets() {
        let mut ledger = CoreLedger::darwin3();
        let footprint = sparse(&[(2, 0), (3, 0)]);
        let allocation = ledger
            .reserve_explicit_at_boundary(1, &footprint, [20, 1], PlacementBoundary::Right)
            .unwrap();
        assert_eq!(
            allocation.cores,
            [
                CoreCoordinate { x: 22, y: 1 },
                CoreCoordinate { x: 23, y: 1 },
            ]
        );

        ledger.release(1).unwrap();
        let error = ledger
            .reserve_explicit_at_boundary(2, &footprint, [19, 1], PlacementBoundary::Right)
            .unwrap_err();
        assert!(error.to_string().contains("big/small core types"));
    }

    fn next_random(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state
    }

    #[test]
    fn exact_mask_random_create_release_stress_preserves_ownership_for_10000_steps() {
        let footprints = [
            sparse(&[(0, 0)]),
            sparse(&[(1, 0), (3, 1)]),
            sparse(&[(0, 0), (2, 0), (1, 1)]),
        ];
        let mut ledger = CoreLedger::darwin3();
        let mut active = BTreeMap::<u32, Vec<CoreCoordinate>>::new();
        let mut next_task_id = 1_u32;
        let mut random = 0x5eed_2026_0814_u64;

        for step in 0..10_000 {
            let release =
                !active.is_empty() && (active.len() >= 32 || next_random(&mut random) % 100 < 43);
            if release {
                let index = usize::try_from(next_random(&mut random)).unwrap() % active.len();
                let task_id = *active.keys().nth(index).unwrap();
                assert_eq!(
                    ledger.release(task_id).unwrap().cores,
                    active.remove(&task_id).unwrap()
                );
            } else {
                let footprint = &footprints
                    [usize::try_from(next_random(&mut random)).unwrap() % footprints.len()];
                let policy = if next_random(&mut random) & 1 == 0 {
                    PlacementPolicy::FirstFit
                } else {
                    PlacementPolicy::BestFit
                };
                if let Ok(allocation) = ledger.allocate(next_task_id, footprint, policy) {
                    active.insert(next_task_id, allocation.cores);
                    next_task_id += 1;
                }
            }

            let expected = active.values().flatten().copied().collect::<BTreeSet<_>>();
            assert_eq!(expected.len(), active.values().map(Vec::len).sum::<usize>());
            assert_eq!(ledger.stats().used_cores, expected.len(), "step {step}");
            assert_eq!(ledger.stats().task_count, active.len(), "step {step}");
            for (task_id, cores) in &active {
                for core in cores {
                    assert_eq!(ledger.owner_at(*core), Some(*task_id), "step {step}");
                }
            }
        }
    }

    #[test]
    fn best_fit_never_places_fewer_interlocking_sparse_tasks_than_first_fit() {
        fn fill(policy: PlacementPolicy) -> usize {
            let mut ledger = CoreLedger::darwin3();
            let shapes = [
                sparse(&[(0, 0), (2, 0)]),
                sparse(&[(1, 0), (3, 0)]),
                sparse(&[(0, 1), (2, 1)]),
                sparse(&[(1, 1), (3, 1)]),
            ];
            for task_id in 1..=256 {
                let shape = &shapes[usize::try_from(task_id - 1).unwrap() % shapes.len()];
                if ledger.allocate(task_id, shape, policy).is_err() {
                    break;
                }
            }
            ledger.stats().task_count
        }
        let first_fit = fill(PlacementPolicy::FirstFit);
        let best_fit = fill(PlacementPolicy::BestFit);
        assert!(best_fit >= first_fit, "best={best_fit} first={first_fit}");
    }
}

pub mod core;

mod native_to_benchmark_propagation;
mod hypercore_block;
mod liquidation_backstop;
mod bridge_staking_inventory;
mod identifier_integrity;

use core::Specialist;

pub fn build_specialists() -> Vec<Box<dyn Specialist>> {
    vec![
        Box::new(native_to_benchmark_propagation::build()),
        Box::new(hypercore_block::build()),
        Box::new(liquidation_backstop::build()),
        Box::new(bridge_staking_inventory::build()),
        Box::new(identifier_integrity::build()),
    ]
}

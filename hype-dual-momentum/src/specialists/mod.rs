pub mod core;

mod bridge_staking_inventory;
mod hypercore_block;
mod identifier_integrity;
mod liquidation_backstop;
mod native_to_benchmark_propagation;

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
